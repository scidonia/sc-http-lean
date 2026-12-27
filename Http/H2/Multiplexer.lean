/-
  The pure HTTP/2 connection core for multiplexed streams.

  This module owns the connection's protocol state and every decision over it: client stream
  identifier allocation, the queue admitted under the peer's `SETTINGS_MAX_CONCURRENT_STREAMS`,
  header-block assembly with one connection-wide HPACK dynamic table, both send windows and both
  receive windows, the SETTINGS delta and overflow rule, the 31-bit flow-control cap, request
  DATA framing and flow control, the retired-header frame budget, the per-response frame budget,
  and declared-length accounting. The state is a pure value, and `step` applies one `Event` to it
  deterministically, returning the next state and the ordered `Action`s the driver performs:
  `writeFrame` for each frame the connection must emit and `publish` for each stream's terminal
  outcome. `failAll` is the connection-level refusal transition: every active and queued stream
  fails with the same error and the connection closes.

  Nothing here performs IO, owns a lock, reads or writes a carrier, or spawns a task. The caller's
  `Carrier`, the state mutex, the single condition variable, the reader task, the serialized
  writer, the per-handle completion cells and the source-pulling body tasks live in
  `Http.H2Driver`. The driver feeds validated events (a received frame, a validated submission
  carrying its pre-encoded HPACK block and body bytes or declared length, a source body piece or
  failure, a cancel, a deadline) and maps each returned action to a carrier write or a
  completion-cell delivery. A stream's handle token is its client stream identifier: identifiers
  are unique on one connection, so a terminal outcome is carried as `(streamId, outcome)`.

  The protocol promises this core keeps are the ones the driver exposes. A request may carry its
  whole body bytes or a body source; both arrive as body data the core frames under the peer's
  send windows and `SETTINGS_MAX_FRAME_SIZE`. The connection send window starts at 65,535 octets,
  and a stream's send window starts from the peer's `SETTINGS_INITIAL_WINDOW_SIZE`; a later SETTINGS
  change adjusts every open stream by the difference, and a delta that would take an active
  stream's send window above 2^31 - 1 is a connection-level `ProtocolError.flowControl` error
  before the changed value is committed. A DATA frame carries at most the smallest of the
  connection credit, the stream credit, and the peer's frame-size limit, and its octets debit both
  windows. Buffered body bytes beyond available credit stay in the stream entry and are emitted at
  the first later event that grants credit.

  On receive, the connection and stream receive windows start at 65,535 octets by default, or at
  the configured `ReceiveWindowSettings` windows from `initialStateWith`. Each DATA frame charges
  its full wire payload length against both windows before padding is stripped. A DATA frame
  exceeding either peer-visible receive window is a connection-level
  `ProtocolError.flowControl` refusal. DATA on a retired stream charges and returns connection
  credit only. `State.connectionReceiveWindow` and `StreamReading.receiveWindow` are the
  peer-visible remaining receive credit; `State.pendingConnectionCredit` and
  `StreamReading.pendingReceiveCredit` are debit already consumed and eligible to return. A
  pending batch flushes when it is positive and the batching threshold is 0, the pending amount
  reaches the threshold, or the remaining visible window is at most the threshold.

  A submission chooses one of two response modes. A retaining submission (`.submit`) accumulates
  each DATA frame's application payload into the stream's body until `END_STREAM` and returns both
  the stream and connection credit by the flush rule (immediately with one stream
  `WINDOW_UPDATE` and one connection `WINDOW_UPDATE` at threshold 0); its terminal result carries
  the concatenated body and trailers. A non-retaining submission (`.submitNonRetaining`) stores no
  response body: a nonempty application payload is emitted as `Observation.responseData` with
  `credit` equal to the frame's wire payload length (padding included) for the caller to
  acknowledge, while an empty or padding-only payload emits no observation and returns the stream
  credit immediately. In non-retaining mode the stream receive window stays debited until
  `.ackResponseData` returns the withheld credit by the flush rule; an acknowledgement for an
  absent or retired stream writes no frame and changes no state. Trailing HEADERS retire a
  non-retaining stream with an empty body and its parsed trailers. A cancel, deadline, peer
  `RST_STREAM`, GOAWAY or `failAll` discards the stream's withheld credit with the stream;
  connection pending credit is retained until its flush rule or cleared by `failAll`.

  The per-response frame budget (`maxFramesPerStreamResponse`) bounds a retaining response's
  frames, DATA included. In non-retaining mode DATA frames are exempt from that budget, because a
  long-lived response such as an event stream has no retained body to bound and may exceed 1,024
  DATA frames; the budget there bounds only the HEADERS, TRAILERS and CONTINUATION frames of a
  response's header blocks. The remaining limit is the stream receive window: with no
  acknowledgement a consumer can leave at most one stream window (65,535 octets by default) of
  unacknowledged response data outstanding on that stream, and the peer stops sending on it until
  the caller acknowledges.

  A fragmented header block is budgeted frame by frame against the per-response budget, and a
  complete late HEADERS block on a retired client stream is decoded so its HPACK insertions reach
  the connection-wide table, then discarded. Decoding and discarding for retired streams share
  one connection-wide budget of 1,024 header frames; the frame that would spend one unit beyond it
  ends the connection with `StreamError.protocol (.tooManyFrames 1024)`. GOAWAY, a closed carrier
  and every framing or compression violation are connection-level failures. An unknown, even or
  not-yet-allocated stream identifier remains a connection-level refusal.

  A submission beyond the peer's `MAX_CONCURRENT_STREAMS` capacity receives its identifier in
  submission order and waits in the connection's queue; when a stream ends or SETTINGS raises the
  limit, queued submissions are admitted oldest first in the same transition, so wire order is
  submission order. A queued request's cancel or deadline retires it before any request octet is
  written.
-/
import Http.H2.Connection
import Http.H2.Exchange
import Http.H2.Stream
import Std.Data.TreeMap.Basic
import Std.Data.TreeMap.AdditionalOperations

namespace Http.H2

/-- Why one multiplexed stream did not produce a response. The three peer families stay distinct,
as they do for the one-shot exchange: `protocol` is the peer's HTTP/2 behavior, `hpack` is its
compressed header block, and `transport` is the connection the caller supplied.
`unsupportedRequest` is a local refusal to frame the request. `cancelled` and `deadline` record the
signal a caller delivered to this handle; they are terminal only for it. -/
inductive StreamError where
  /-- The caller's carrier could not carry the connection. -/
  | transport (error : TransportError)
  /-- The peer's HTTP/2 behavior was unacceptable. -/
  | protocol (error : ProtocolError)
  /-- The peer's header block is not readable HPACK. -/
  | hpack (error : Codec.Hpack.HpackError)
  /-- This route could not frame the request, for the stated reason. -/
  | unsupportedRequest (detail : String)
  /-- A caller cancelled this handle. -/
  | cancelled
  /-- A caller delivered the deadline signal to this handle. -/
  | deadline
  deriving Repr, BEq

namespace StreamError

/-- The same failure expressed as a stream outcome. -/
def ofExchangeError : ExchangeError → StreamError
  | .transport error => .transport error
  | .protocol error => .protocol error
  | .hpack error => .hpack error
  | .unsupportedRequest detail => .unsupportedRequest detail

/-- Express this stream-terminal failure as the refusal shape `Multiplexer.submit` reports: the
three peer families keep their identity and a local refusal stays local. The two caller signals
are not submission refusals; they are reported as a local refusal so the mapping is total. -/
def toExchangeError : StreamError → ExchangeError
  | .transport error => .transport error
  | .protocol error => .protocol error
  | .hpack error => .hpack error
  | .unsupportedRequest detail => .unsupportedRequest detail
  | .cancelled => .unsupportedRequest "the stream was cancelled"
  | .deadline => .unsupportedRequest "the stream reached its deadline"

end StreamError

/-- The number of frames one response on one multiplexed stream may occupy. The bound exists so a
peer that only sends frames for a live stream cannot keep the connection core accumulating
without end. Each received frame is read with `Codec.defaultMaxFrameSize`, so the frame count and
that per-frame limit together bound one response's buffered frame payload. A retaining response
counts every received frame, DATA included; a non-retaining response counts only its HEADERS,
TRAILERS and CONTINUATION frames, so this is a header-block bound for that mode. -/
def maxFramesPerStreamResponse : Nat := 1024

/-- The number of header frames the connection may decode and discard for streams it has already
retired. The budget is connection-wide across retired stream identifiers: each complete late
HEADERS frame and each CONTINUATION belonging to a retired fragmented header block spends one
unit, counted before the frame is decoded or its payload retained. The frame that would spend one
unit beyond this budget is not decoded; it ends the connection with
`StreamError.protocol (.tooManyFrames maxRetiredHeaderFrames)` for every handle without a
terminal outcome. -/
def maxRetiredHeaderFrames : Nat := 1024

namespace Multiplexer

/-- One input event the driver feeds the pure connection. -/
inductive Event where
  /-- One frame read in wire order. -/
  | frame (frame : Codec.Frame)
  /-- A validated submission: the pre-encoded HPACK block, whether the HEADERS frame already ends
  the request stream, the whole-body bytes when the request carries them, and a body source's
  declared length when it has one. The response accumulates into the stream's body. -/
  | submit (block : ByteArray) (endStream : Bool) (body : ByteArray) (declared : Option Nat)
  /-- A validated submission identical to `.submit`, except that the response is non-retaining:
  no response body is stored, nonempty DATA application payloads are emitted as
  `Observation.responseData`, and stream receive credit is withheld until `.ackResponseData`. -/
  | submitNonRetaining (block : ByteArray) (endStream : Bool) (body : ByteArray)
      (declared : Option Nat)
  /-- The caller consumed `octets` of response DATA for `streamId`: restore that much stream
  receive credit with one stream `WINDOW_UPDATE`. A zero acknowledgement or a retired or absent
  stream writes no frame. -/
  | ackResponseData (streamId : UInt32) (octets : Nat)
  /-- One non-empty body piece from a source, with whether it is the source's final piece. -/
  | bodyChunk (streamId : UInt32) (piece : ByteArray) (last : Bool)
  /-- The source ended with no pending piece. -/
  | bodyEnd (streamId : UInt32)
  /-- The source or its sender failed with this local refusal detail. -/
  | bodyFailed (streamId : UInt32) (detail : String)
  /-- The caller cancelled this handle. -/
  | cancel (streamId : UInt32)
  /-- The caller delivered the deadline signal to this handle. -/
  | deadline (streamId : UInt32)

/-- One action the driver performs, in array order. -/
inductive Action where
  /-- Encode at the connection's max frame size and write to the carrier. -/
  | writeFrame (frame : Codec.Frame)
  /-- Publish a stream's terminal outcome to the handle that owns its token. -/
  | publish (streamId : UInt32) (outcome : Except StreamError Result)

/-- One observation the driver may report without changing the connection's protocol state. -/
inductive Observation where
  /-- The final, non-informational, non-101 response head is now recorded for `streamId`. -/
  | responseHead (streamId : UInt32) (response : Http.StreamResponse)
  /-- One non-retaining response DATA frame's application payload for `streamId`, with `credit`
  the frame's wire payload length (padding included) to acknowledge through `.ackResponseData`.
  Emitted only for non-retaining streams and only when the application payload is nonempty. -/
  | responseData (streamId : UInt32) (payload : ByteArray) (credit : Nat)

/-- The unsent body bytes of one request, the declared length of a body source, and the octets a
source has produced so far. `pending` holds whole-body bytes or buffered source pieces; `offset`
skips the already-framed prefix; `complete` is set once the final piece (or source end) has
arrived. -/
private structure Upload where
  /-- Buffered body bytes not yet framed, with `offset` already-prefixed bytes consumed. -/
  pending : ByteArray := ByteArray.empty
  /-- The number of leading bytes of `pending` already emitted as DATA. -/
  offset : Nat := 0
  /-- Whether the final piece or source end has arrived. -/
  complete : Bool := false
  /-- A body source's declared length, checked when the source ends. -/
  declared : Option Nat := none
  /-- Octets accepted from a body source so far. -/
  received : Nat := 0

/-- One active response accumulating under one stream identifier. An entry exists only while the
stream is active: when the stream reaches a terminal outcome, that outcome is published to the
stream's handle token and the entry is removed, so the connection keeps no completed response and
no retired identifier. -/
private structure StreamReading where
  /-- The final response head once it has arrived. -/
  head : Option (Http.Status × Array Http.Header) := none
  /-- The DATA payloads of this stream, in frame order. Always empty for a non-retaining
  stream. -/
  body : Array ByteArray := #[]
  /-- The trailing header block's regular fields. -/
  trailers : Array Http.Header := #[]
  /-- The number of frames this stream has consumed against the per-response frame budget: every
  received frame in retaining mode, and only header-block frames (HEADERS, TRAILERS,
  CONTINUATION) in non-retaining mode. -/
  frames : Nat := 0
  /-- This stream's remaining send credit for request DATA. A peer's lower
  `INITIAL_WINDOW_SIZE` can make it negative, and the sender then waits for enough
  `WINDOW_UPDATE` credit to bring it back above zero. -/
  sendWindow : Int := 0
  /-- This stream's peer-visible remaining receive credit for response DATA, seeded from the
  configured `clientInitialWindowSize` when the stream is admitted. A retaining stream returns
  consumed credit by the flush rule; a non-retaining stream debits it for each DATA frame and
  restores it only when `.ackResponseData` acknowledges the withheld octets (immediately for an
  empty or padding-only payload). -/
  receiveWindow : Nat := defaultInitialWindowSize
  /-- Stream receive credit already debited and eligible to return, awaiting the flush rule. -/
  pendingReceiveCredit : Nat := 0
  /-- Whether this stream's response body is accumulated. `true` (`.submit`) keeps the retained
  body; `false` (`.submitNonRetaining`) stores no body and gates stream credit on acknowledgement.
  -/
  retainResponseBody : Bool := true
  /-- The request body bytes still to be framed, if the request carries a body. -/
  upload : Option Upload := none

/-- One fragmented header block the core is assembling. Its fragments are kept in wire order and
joined once when the block ends, so a long block does not copy its accumulated prefix for every
CONTINUATION. `frames` is the number of frames the block has occupied, carried here so the bound
still applies after a local cancel removes the stream's active routing. -/
private structure PendingHeaderBlock where
  /-- The stream whose header block is open. -/
  streamId : UInt32
  /-- Whether the assembled block ends its stream. -/
  endStream : Bool
  /-- The number of frames this block has occupied. -/
  frames : Nat := 0
  /-- The block's fragments in wire order. -/
  fragments : Array ByteArray := #[]

/-- A request whose HEADERS the connection has not yet written because the peer's
`MAX_CONCURRENT_STREAMS` limit is full. Its identifier is already allocated, so submission and
wire order agree, and its body state travels with it until admission installs the stream entry. -/
private structure PendingSubmit where
  /-- The client stream identifier this request will occupy. -/
  streamId : UInt32
  /-- The encoded request HEADERS payload. -/
  block : ByteArray
  /-- Whether the HEADERS frame ends the request stream, which it does when the request carries
  no body. -/
  endStream : Bool
  /-- The request body state installed when this submission is admitted. -/
  upload : Option Upload := none
  /-- Whether the admitted stream retains its response body. -/
  retainResponseBody : Bool := true

/-- The connection's shared protocol state: the next client stream identifier, the server's
frame-size limit, the peer's concurrent-stream limit and the submissions waiting on it, the single
HPACK dynamic table, an open fragmented header block, the per-stream readings, and both window
pairs. `pending` is the frame-order rule: while a header block is fragmented, only a CONTINUATION
for that stream may follow. -/
structure State where
  private mk ::
  /-- The next client-initiated stream identifier: odd and increasing. -/
  private nextStreamId : Nat := 1
  /-- The largest frame payload the server accepts. -/
  private serverMaxFrameSize : Nat := Codec.defaultMaxFrameSize
  /-- The peer's `INITIAL_WINDOW_SIZE` at the time a stream is opened. A later SETTINGS adjusts
  every open stream by the change and seeds the next stream with the new value. -/
  private serverInitialWindowSize : Nat := defaultInitialWindowSize
  /-- The peer's `MAX_CONCURRENT_STREAMS`, or `none` when it has named no limit. A later
  SETTINGS that names the parameter replaces it; one that omits it leaves it in force. -/
  private serverMaxConcurrentStreams : Option Nat := none
  /-- The initial stream receive window each admitted stream starts with. -/
  private clientInitialWindowSize : Nat := defaultInitialWindowSize
  /-- The configured credit-batching threshold: 0 returns credit immediately. -/
  private windowUpdateThreshold : Nat := 0
  /-- Requests whose identifiers are allocated but whose HEADERS wait for the peer's
  concurrent-stream capacity, in submission order. -/
  private queued : Array PendingSubmit := #[]
  /-- The connection-wide remaining send credit for request DATA. It starts at the protocol
  default and only `WINDOW_UPDATE` frames on stream 0 change it. -/
  private connectionSendWindow : Int := Int.ofNat defaultInitialWindowSize
  /-- The connection-wide peer-visible remaining receive credit for response DATA across every
  stream. It starts at the configured connection receive window and is restored by the flush
  rule as the core consumes each DATA frame's wire payload. -/
  private connectionReceiveWindow : Nat := defaultInitialWindowSize
  /-- Connection receive credit already debited and eligible to return, awaiting the flush rule. -/
  private pendingConnectionCredit : Nat := 0
  /-- The one HPACK dynamic table the core threads across every header block. -/
  private table : Codec.Hpack.DynamicTable := .empty
  /-- An open fragmented header block: its stream, whether it ends the stream, and its fragments. -/
  private pending : Option PendingHeaderBlock := none
  /-- The active stream routings, indexed by stream identifier. An entry is removed in the same
  transition that publishes its terminal outcome, so a completed or cancelled stream leaves no
  body, result or identifier behind. -/
  private streams : Std.TreeMap UInt32 StreamReading := Std.TreeMap.empty
  /-- The header frames this connection has spent decoding and discarding for streams it has
  already retired. The count is shared by every retired stream identifier, so rotating late
  header frames across retired identifiers cannot extend the budget. -/
  private retiredHeaderFrames : Nat := 0
  /-- Whether the connection has ended. A closed connection submits nothing. -/
  private closed : Bool := false

/-- The initial pure state after the server's initial SETTINGS with the client's receive-window
configuration: the peer's advertised frame-size, initial-window and concurrent-stream limits, the
configured stream and connection receive windows and batching threshold. -/
def initialStateWith (receive : ReceiveWindowSettings) (server : ServerSettings) : State :=
  { serverMaxFrameSize := server.maxFrameSize
    serverInitialWindowSize := server.initialWindowSize
    serverMaxConcurrentStreams := server.maxConcurrentStreams
    clientInitialWindowSize := receive.initialStreamWindowSize
    connectionReceiveWindow := receive.connectionReceiveWindow
    windowUpdateThreshold := receive.windowUpdateThreshold }

/-- The initial pure state after the server's initial SETTINGS with the default receive-window
configuration: the peer's advertised limits with every other count at its protocol default. -/
def initialState (server : ServerSettings) : State :=
  initialStateWith defaultReceiveWindowSettings server

/-- Whether the connection has ended. -/
def State.isClosed (state : State) : Bool :=
  state.closed

/-- The peer's current `MAX_CONCURRENT_STREAMS`, or `none` when its SETTINGS names no limit. -/
def State.maxConcurrentStreams? (state : State) : Option Nat :=
  state.serverMaxConcurrentStreams

/-- The next client stream identifier this connection would allocate, as a natural number. -/
def State.nextClientStreamId (state : State) : Nat :=
  state.nextStreamId

/-- The largest frame payload the server currently accepts. -/
def State.maxFrameSize (state : State) : Nat :=
  state.serverMaxFrameSize

/-- The active stream reading for `id`, if that stream has not yet reached a terminal outcome. -/
private def findReading? (streams : Std.TreeMap UInt32 StreamReading) (id : UInt32) :
    Option StreamReading :=
  streams.get? id

/-- Replace the stream reading for `id`, leaving every other entry untouched. An absent stream is
left absent. -/
private def updateReading (streams : Std.TreeMap UInt32 StreamReading) (id : UInt32)
    (f : StreamReading → StreamReading) : Std.TreeMap UInt32 StreamReading :=
  match streams.get? id with
  | some reading => streams.insert id (f reading)
  | none => streams

/-- Remove the stream routing for `id`, leaving every other entry untouched. -/
private def removeReading (streams : Std.TreeMap UInt32 StreamReading) (id : UInt32) :
    Std.TreeMap UInt32 StreamReading :=
  streams.erase id

/-- Whether `id` names a currently active stream. -/
def State.streamActive (state : State) (id : UInt32) : Bool :=
  (findReading? state.streams id).isSome

/-- Whether `id` names a submission still waiting in the queue for concurrent-stream capacity. -/
def State.streamQueued (state : State) (id : UInt32) : Bool :=
  state.queued.any fun pending => pending.streamId == id

/-- Why a submission of `block` must be refused before any stream identifier is allocated, or
`none` when the connection accepts it. The two peer-independent local refusals are a closed
connection and an exhausted client identifier space; a header block above the server's frame
limit is the third. -/
def submitRefusal? (state : State) (block : ByteArray) : Option ExchangeError :=
  if state.closed then
    some (.transport .closed)
  else if state.nextStreamId > Codec.maxStreamId.toNat then
    some (.unsupportedRequest
      "the connection has no unused client stream identifiers left")
  else if block.size > state.serverMaxFrameSize then
    let detail :=
      s!"the request header block is {block.size} octets, above the server's "
        ++ s!"{state.serverMaxFrameSize}-octet frame limit"
    some (.unsupportedRequest detail)
  else
    none

/-- The response one reading has accumulated, as the outcome its handle reports. -/
private def StreamReading.outcome (reading : StreamReading) : Except StreamError Result :=
  match reading.head with
  | some (status, headers) =>
    .ok { status, headers, body := concatByteArrays reading.body, trailers := reading.trailers }
  | none => .error (.protocol .missingStatus)

/-- Retire one stream: remove its routing and return its identifier token paired with the outcome
its handle must receive. -/
private def retire (state : State) (id : UInt32) (reading : StreamReading) :
    State × Array (UInt32 × Except StreamError Result) :=
  ({ state with streams := removeReading state.streams id },
   #[(id, reading.outcome)])

/-- End every active and queued stream with the same connection-level failure and mark the
connection closed. No entry holds a completed response, so every active stream receives `error`.
The retired-header count is cleared in the same transition: the connection accepts no further
frame, so no discarded-frame history outlives the failure. -/
def failAll (state : State) (error : StreamError) :
    State × Array (UInt32 × Except StreamError Result) :=
  let active : Array (UInt32 × Except StreamError Result) :=
    state.streams.keys.toArray.map fun id => (id, .error error)
  let waiting := state.queued.map fun pending => (pending.streamId, .error error)
  let failed : State :=
    { state with
        closed := true
        streams := Std.TreeMap.empty
        queued := #[]
        pending := none
        pendingConnectionCredit := 0
        retiredHeaderFrames := 0 }
  (failed, active ++ waiting)

/-- Whether `id` names a client stream this connection opened and has since retired: a nonzero
odd identifier below the next identifier it will allocate. Identifiers are allocated only in
increasing odd order, so this recognizes a retired stream without a set of historical
identifiers. -/
private def retiredStream (state : State) (id : UInt32) : Bool :=
  id != 0 && id % 2 == 1 && id.toNat < state.nextStreamId

/-- Spend one unit of the connection-wide retired-header budget before a late header frame is
decoded or its payload retained. The budget is shared by every retired stream identifier, so the
count is not reset when the peer addresses a different retired stream. The frame that would spend
one unit beyond the budget is refused with the typed frame-limit failure. -/
private def countRetiredHeaderFrame (state : State) :
    Except StreamError State :=
  if state.retiredHeaderFrames >= maxRetiredHeaderFrames then
    throw (.protocol (.tooManyFrames maxRetiredHeaderFrames))
  else
    pure { state with retiredHeaderFrames := state.retiredHeaderFrames + 1 }

/-- Decode a header block that arrives for a stream this connection has already retired. The
block's header compression still updates the one connection-wide dynamic table, because the peer
compressed it against that table and a later stream's block may reference its insertions. The
block produces no outcome: the stream already has one. -/
private def discardHeaderBlock (state : State) (block : ByteArray) :
    Except StreamError State := do
  let decoded ←
    match Codec.Hpack.decodeHeaders (Codec.Bytes.Slice.ofByteArray block)
        maxHeaderListSize state.table maxHeaderTableSize with
    | .error error => throw (.hpack error)
    | .ok decoded => pure decoded
  pure { state with table := decoded.2 }

/-- The four-octet RST_STREAM payload carrying a big-endian error code (RFC 9113 §6.8). -/
private def resetPayload (code : UInt32) : ByteArray :=
  ByteArray.mk #[(code >>> 24).toUInt8, (code >>> 16).toUInt8, (code >>> 8).toUInt8,
    code.toUInt8]

/-- The four-octet RST_STREAM payload carrying the CANCEL error code (RFC 9113 §7). -/
private def cancelPayload : ByteArray := resetPayload 8

/-- The credit a stream may spend on its next request DATA frame: the smaller of the connection
window, that stream's window, and the peer's frame-size limit. A non-positive result leaves the
body bytes buffered until a `WINDOW_UPDATE` or a SETTINGS change grants credit. -/
private def sendCredit (state : State) (reading : StreamReading) : Int :=
  min (min state.connectionSendWindow reading.sendWindow)
    (Int.ofNat state.serverMaxFrameSize)

/-- The largest value a flow-control window may hold: 2^31 - 1 (RFC 9113 §6.9.1). -/
private def maxFlowWindow : Int := Int.ofNat Codec.maxStreamId.toNat

/-- A WINDOW_UPDATE frame carrying `increment` octets of credit for `streamId`. -/
private def windowUpdateFrame (streamId : UInt32) (increment : Nat) : Codec.Frame :=
  { frameType := .windowUpdate
    flags := Codec.Flags.none
    streamId
    payload := ByteArray.mk
      #[(increment >>> 24).toUInt8, (increment >>> 16).toUInt8,
        (increment >>> 8).toUInt8, increment.toUInt8] }

/-- Whether pending credit with peer-visible remaining window `window` and batching threshold
`threshold` returns now: threshold 0 returns immediately, pending at least the threshold returns,
and a remaining window at most the threshold returns so the peer never stalls while credit is
pending. -/
private def shouldFlush (window pending threshold : Nat) : Bool :=
  pending > 0 && (threshold == 0 || pending >= threshold || window <= threshold)

/-- One window's flush decision: the next visible window, remaining pending credit and the
increment to advertise when a `WINDOW_UPDATE` is emitted. -/
private structure FlushWindow where
  window : Nat
  pending : Nat
  increment : Option Nat

/-- Apply the flush rule to one window's visible credit and pending credit. -/
private def flushWindow (window pending threshold : Nat) : FlushWindow :=
  if shouldFlush window pending threshold then
    { window := window + pending, pending := 0, increment := some pending }
  else
    { window, pending, increment := none }

/-- The stream and connection WINDOW_UPDATE frames that return the credit one consumed DATA
frame charged, in stream-then-connection order. A zero increment is a protocol error, so no
update is emitted for it. -/
private def receiveWindowUpdates (streamId : UInt32) (streamIncrement connIncrement : Nat) :
    Array Codec.Frame :=
  let streamFrames :=
    if streamIncrement == 0 then #[] else #[windowUpdateFrame streamId streamIncrement]
  let connectionFrames :=
    if connIncrement == 0 then #[] else #[windowUpdateFrame 0 connIncrement]
  streamFrames ++ connectionFrames

/-- Decode one complete header block as the head or the trailers of active stream `id`, updating
the one connection-level dynamic table. A malformed block, an illegal pseudo-header field, or a
block in a position the stream cannot accept is a connection-level refusal. A block that ends the
stream returns the outcome to publish; the caller removes the routing in the same transition. -/
private def applyHeaderBlock (state : State) (id : UInt32) (block : ByteArray)
    (endStream : Bool) :
    Except StreamError
      (State × Array (UInt32 × Except StreamError Result) × Array Observation) := do
  match findReading? state.streams id with
  | none => throw (.protocol (.unexpectedFrame .headers id))
  | some reading =>
    let decoded ←
      match Codec.Hpack.decodeHeaders (Codec.Bytes.Slice.ofByteArray block)
          maxHeaderListSize state.table maxHeaderTableSize with
      | .error error => throw (.hpack error)
      | .ok decoded => pure decoded
    let (fields, table) := decoded
    let state := { state with table }
    match reading.head with
    | none =>
      match parseHead fields with
      | .error error => throw (.protocol error)
      | .ok (status, headers) =>
        if status.code == 101 then
          -- RFC 9113 §8.1: HTTP/2 has no 101 response.
          throw (.protocol (.invalidStatus "101"))
        else if status.isInformational then
          -- A 1xx block describes the response but is not it; the final head follows.
          if endStream then
            throw (.protocol (.unexpectedFrame .headers id))
          else
            pure (state, #[], #[])
        else
          let reading := { reading with head := some (status, headers) }
          let head : Http.StreamResponse :=
            { version := { major := 2 }, status := status, headers := headers }
          let (next, retired) :=
            if endStream then
              retire state id reading
            else
              ({ state with streams := updateReading state.streams id (fun _ => reading) },
                #[])
          pure (next, retired, #[Observation.responseHead id head])
    | some _ =>
      if !endStream then throw (.protocol .trailersWithoutEndStream)
      match parseTrailers fields with
      | .error error => throw (.protocol error)
      | .ok trailers =>
        let (next, retired) := retire state id { reading with trailers }
        pure (next, retired, #[])

/-- Spend one unit of stream `id`'s per-response frame budget and increment its count. -/
private def countFrame (state : State) (id : UInt32) :
    Except StreamError State := do
  match findReading? state.streams id with
  | none => throw (.protocol (.unexpectedFrame .headers id))
  | some reading =>
    if reading.frames >= maxFramesPerStreamResponse then
      throw (.protocol (.tooManyFrames maxFramesPerStreamResponse))
    else
      pure { state with
              streams := updateReading state.streams id
                fun current => { current with frames := current.frames + 1 } }

/-- Open a fragmented header block, retaining its first fragment only after that frame has spent
the stream's per-response budget. `frames` is the count the stream has already consumed, or one
for a block that starts on a stream whose routing a local cancel already removed. -/
private def beginPending (state : State) (streamId : UInt32) (endStream : Bool)
    (fragment : ByteArray) (frames : Nat) : Except StreamError State := do
  if frames > maxFramesPerStreamResponse then
    throw (.protocol (.tooManyFrames maxFramesPerStreamResponse))
  else
    pure { state with
            pending := some
              { streamId, endStream, frames, fragments := #[fragment] } }

/-- Spend one frame of the open fragmented header block before its payload is retained. An active
stream's reading carries the same count as the block, so `countFrame` applies the shared
per-response budget; once a cancel removes that reading, the count stays in `pending` and still
bounds the block. `pending` exists only for a stream this connection opened, so a missing routing
that is not retired is refused. -/
private def countPendingFrame (state : State) (pending : PendingHeaderBlock) :
    Except StreamError (State × PendingHeaderBlock) := do
  match findReading? state.streams pending.streamId with
  | some _ =>
    let state ← countFrame state pending.streamId
    pure (state, { pending with frames := pending.frames + 1 })
  | none =>
    if !retiredStream state pending.streamId then
      throw (.protocol (.unexpectedContinuation pending.streamId))
    else
      let state ← countRetiredHeaderFrame state
      if pending.frames >= maxFramesPerStreamResponse then
        throw (.protocol (.tooManyFrames maxFramesPerStreamResponse))
      else
        pure (state, { pending with frames := pending.frames + 1 })

/-- The transition one received frame calls for: the next state, the control frames the driver
must emit, and the terminal outcomes to publish before the state is installed. -/
private structure FrameResult where
  /-- The connection state after the frame. -/
  state : State
  /-- The control frames the driver must emit. -/
  outbound : Array Codec.Frame := #[]
  /-- The terminal outcomes to publish before installing `state`. -/
  retired : Array (UInt32 × Except StreamError Result) := #[]
  /-- The observations this frame produced, in order. -/
  observed : Array Observation := #[]

/-- Handle one received frame when no fragmented header block is pending, returning the next state,
the control frames the driver must emit, and any stream outcomes to publish first. A frame this
route can ignore leaves the state unchanged. -/
private def stepFrame (state : State) (frame : Codec.Frame) :
    Except StreamError FrameResult := do
  match frame.frameType with
  | .settings =>
    if Codec.Flags.has frame.flags Codec.Flags.ack then
      pure { state }
    else
      match Codec.Settings.decode frame with
      | .error error => throw (.protocol (.malformedSettings error))
      | .ok settings =>
        match forbiddenSetting? settings with
        | some error => throw (.protocol error)
        | none =>
          -- A later SETTINGS replaces only the parameters it names. RFC 9113 §6.5.3: an omitted
          -- parameter keeps its current value, so MAX_FRAME_SIZE that the peer omits leaves the
          -- limit the initial SETTINGS negotiated in force.
          let frameSize := settings.foldl (fun size setting =>
            match setting.id with
            | .maxFrameSize => setting.value.toNat
            | _ => size) state.serverMaxFrameSize
          let initialWindow := settings.foldl (fun size setting =>
            match setting.id with
            | .initialWindowSize => setting.value.toNat
            | _ => size) state.serverInitialWindowSize
          -- RFC 9113 §6.5.3: an omitted parameter keeps its current value, so a later SETTINGS
          -- that does not name MAX_CONCURRENT_STREAMS leaves the previously negotiated limit in
          -- force.
          let maxConcurrent := settings.foldl (fun limit setting =>
            match setting.id with
            | .maxConcurrentStreams => some setting.value.toNat
            | _ => limit) state.serverMaxConcurrentStreams
          -- RFC 9113 §6.9.2: changing INITIAL_WINDOW_SIZE adjusts every stream's send window by
          -- the difference. A decrease may make a window negative; the sender tracks that and
          -- waits until WINDOW_UPDATE brings it back above zero.
          let delta := Int.ofNat initialWindow - Int.ofNat state.serverInitialWindowSize
          let streams :=
            if delta == 0 then state.streams
            else state.streams.map fun _ reading =>
              { reading with sendWindow := reading.sendWindow + delta }
          -- RFC 9113 §6.9.2 with §6.9.1: the adjustment must not take any active stream's send
          -- window above the 31-bit maximum of 2^31 - 1. A valid stream WINDOW_UPDATE can leave a
          -- window exactly at that maximum, so a later SETTINGS increase whose delta would exceed
          -- it is a connection-level flow-control error. Refusing before the new value is
          -- committed leaves the accepted state unchanged: the changed setting is not applied and
          -- every active handle receives the typed connection-level refusal.
          if delta != 0 && streams.any fun _ reading => reading.sendWindow > maxFlowWindow then
            throw (.protocol (.flowControl
              "a SETTINGS INITIAL_WINDOW_SIZE change overflowed an active stream's send window"))
          else
            pure { state := { state with
                               serverMaxFrameSize := frameSize
                               serverInitialWindowSize := initialWindow
                               serverMaxConcurrentStreams := maxConcurrent
                               streams }
                   outbound := #[Codec.Settings.ackFrame] }
  | .ping =>
    if Codec.Flags.has frame.flags Codec.Flags.ack then
      pure { state }
    else if frame.payload.size != 8 then
      throw (.protocol (.invalidFramePayload .ping frame.payload.size))
    else
      let ack : Codec.Frame := ⟨.ping, Codec.Flags.ack, 0, frame.payload⟩
      pure { state, outbound := #[ack] }
  | .goAway =>
    throw (.protocol (goAwayRefusal frame))
  | .rstStream =>
    if frame.payload.size != 4 then
      throw (.protocol (.invalidFramePayload .rstStream frame.payload.size))
    else
      match findReading? state.streams frame.streamId with
      | none =>
        if retiredStream state frame.streamId then
          -- The peer reset a stream that already ended. Its reset cannot disturb another stream.
          pure { state }
        else
          throw (.protocol (.unexpectedFrame .rstStream frame.streamId))
      | some _ =>
        let error : StreamError := .protocol (.reset (readUInt32 frame.payload 0))
        pure { state := { state with streams := removeReading state.streams frame.streamId }
               retired := #[(frame.streamId, .error error)] }
  | .headers =>
    match findReading? state.streams frame.streamId with
    | some _ =>
      let state ← countFrame state frame.streamId
      match Codec.applicationPayload? frame with
      | .error error => throw (.protocol (.malformedFrame error))
      | .ok block =>
        let endStream := Codec.Flags.has frame.flags Codec.Flags.endStream
        if Codec.Flags.has frame.flags Codec.Flags.endHeaders then
          let (state, retired, observed) ←
            applyHeaderBlock state frame.streamId block endStream
          pure { state, retired, observed }
        else
          let frames :=
            match findReading? state.streams frame.streamId with
            | some reading => reading.frames
            | none => 1
          let state ← beginPending state frame.streamId endStream block frames
          pure { state }
    | none =>
      if retiredStream state frame.streamId then
        -- A header block the peer sent before it observed the stream's end. Its compression
        -- still feeds the one connection-wide table, but the stream keeps the outcome it has.
        match Codec.applicationPayload? frame with
        | .error error => throw (.protocol (.malformedFrame error))
        | .ok block =>
          let endStream := Codec.Flags.has frame.flags Codec.Flags.endStream
          let state ← countRetiredHeaderFrame state
          if Codec.Flags.has frame.flags Codec.Flags.endHeaders then
            let state ← discardHeaderBlock state block
            pure { state }
          else
            let state ← beginPending state frame.streamId endStream block 1
            pure { state }
      else
        throw (.protocol (.unexpectedFrame .headers frame.streamId))
  | .continuation =>
    match state.pending with
    | none => throw (.protocol (.unexpectedContinuation frame.streamId))
    | some pending =>
      if pending.streamId != frame.streamId then
        throw (.protocol (.unexpectedContinuation frame.streamId))
      else
        -- Count this frame before retaining its payload, then keep the fragments separate until
        -- the block ends so the accumulated prefix is not copied once per CONTINUATION.
        let (state, pending) ← countPendingFrame state pending
        let pending := { pending with fragments := pending.fragments.push frame.payload }
        if !Codec.Flags.has frame.flags Codec.Flags.endHeaders then
          pure { state := { state with pending := some pending } }
        else
          let state := { state with pending := none }
          let block := concatByteArrays pending.fragments
          match findReading? state.streams frame.streamId with
          | some _ =>
            let (state, retired, observed) ←
              applyHeaderBlock state frame.streamId block pending.endStream
            pure { state, retired, observed }
          | none =>
            if retiredStream state frame.streamId then
              -- The stream was cancelled while its header block was still fragmented. The rest
              -- of the block is still decoded so the connection-wide table stays consistent.
              let state ← discardHeaderBlock state block
              pure { state }
            else
              throw (.protocol (.unexpectedContinuation frame.streamId))
  | .data =>
    let wire := frame.payload.size
    match findReading? state.streams frame.streamId with
    | none =>
      if retiredStream state frame.streamId then
        -- A DATA frame the peer sent before it observed the stream's end. The stream already has
        -- its outcome, but the frame still spent connection receive credit the peer is waiting
        -- on; the core charges the frame and flushes that credit by the connection flush rule,
        -- so a late frame cannot strand the connection window.
        if wire > state.connectionReceiveWindow then
          throw (.protocol (.flowControl
            "a DATA frame exceeded the connection receive window"))
        else
          let flush := flushWindow (state.connectionReceiveWindow - wire)
            (state.pendingConnectionCredit + wire) state.windowUpdateThreshold
          let state :=
            { state with
                connectionReceiveWindow := flush.window
                pendingConnectionCredit := flush.pending }
          let outbound :=
            match flush.increment with
            | some increment => #[windowUpdateFrame 0 increment]
            | none => #[]
          pure { state, outbound }
      else
        throw (.protocol (.unexpectedFrame .data frame.streamId))
    | some reading =>
      if reading.head.isNone then
        throw (.protocol (.unexpectedFrame .data frame.streamId))
      else
        -- A retaining stream charges every DATA frame against its per-response budget; a
        -- non-retaining stream leaves the budget to its header blocks, so a long-lived response
        -- may carry more than `maxFramesPerStreamResponse` DATA frames.
        let state ←
          if reading.retainResponseBody then countFrame state frame.streamId
          else pure state
        match Codec.applicationPayload? frame with
        | .error error => throw (.protocol (.malformedFrame error))
        | .ok bytes =>
          if wire > state.connectionReceiveWindow then
            throw (.protocol (.flowControl
              "a DATA frame exceeded the connection receive window"))
          else if wire > reading.receiveWindow then
            throw (.protocol (.flowControl
              "a DATA frame exceeded the stream receive window"))
          else if reading.retainResponseBody then
            -- The core consumes this frame's application octets into the stream's buffered
            -- body in this same step, so the receive credit the frame charged becomes pending
            -- and is returned by the flush rule in stream-then-connection order.
            let streamFlush := flushWindow (reading.receiveWindow - wire)
              (reading.pendingReceiveCredit + wire) state.windowUpdateThreshold
            let connectionFlush := flushWindow (state.connectionReceiveWindow - wire)
              (state.pendingConnectionCredit + wire) state.windowUpdateThreshold
            let reading :=
              { reading with
                  body := reading.body.push bytes
                  frames := reading.frames + 1
                  receiveWindow := streamFlush.window
                  pendingReceiveCredit := streamFlush.pending }
            let state :=
              { state with
                  connectionReceiveWindow := connectionFlush.window
                  pendingConnectionCredit := connectionFlush.pending }
            let outbound := receiveWindowUpdates frame.streamId
              (streamFlush.increment.getD 0) (connectionFlush.increment.getD 0)
            if Codec.Flags.has frame.flags Codec.Flags.endStream then
              let (state, retired) := retire state frame.streamId reading
              pure { state, outbound, retired }
            else
              pure { state := { state with
                                  streams := updateReading state.streams frame.streamId
                                    (fun _ => reading) }, outbound }
          else
            -- Non-retaining: connection credit becomes pending and is returned by the
            -- connection flush rule, while the stream window is withheld until an
            -- acknowledgement. No payload is stored in `reading.body`.
            let connectionFlush := flushWindow (state.connectionReceiveWindow - wire)
              (state.pendingConnectionCredit + wire) state.windowUpdateThreshold
            let state :=
              { state with
                  connectionReceiveWindow := connectionFlush.window
                  pendingConnectionCredit := connectionFlush.pending }
            let connectionOutbound :=
              match connectionFlush.increment with
              | some increment => #[windowUpdateFrame 0 increment]
              | none => #[]
            if bytes.isEmpty then
              -- An empty or padding-only DATA frame carries no application payload for a
              -- consumer to acknowledge; restore its stream credit immediately regardless of
              -- the batch threshold so the stream cannot stall.
              let streamFlush := flushWindow (reading.receiveWindow - wire)
                (reading.pendingReceiveCredit + wire) 1
              let streamOutbound :=
                if wire == 0 then #[]
                else
                  match streamFlush.increment with
                  | some increment => #[windowUpdateFrame frame.streamId increment]
                  | none => #[]
              let outbound := streamOutbound ++ connectionOutbound
              let reading :=
                { reading with
                    receiveWindow :=
                      if wire == 0 then reading.receiveWindow - wire
                      else streamFlush.window
                    pendingReceiveCredit :=
                      if wire == 0 then reading.pendingReceiveCredit
                      else streamFlush.pending }
              if Codec.Flags.has frame.flags Codec.Flags.endStream then
                let (state, retired) := retire state frame.streamId reading
                pure { state, outbound, retired }
              else
                pure { state := { state with
                                    streams := updateReading state.streams frame.streamId
                                      (fun _ => reading) }, outbound }
            else
              let reading :=
                { reading with receiveWindow := reading.receiveWindow - wire }
              let observed :=
                #[Observation.responseData frame.streamId bytes wire]
              if Codec.Flags.has frame.flags Codec.Flags.endStream then
                let (state, retired) := retire state frame.streamId reading
                pure { state, outbound := connectionOutbound, retired, observed }
              else
                pure { state := { state with
                                    streams := updateReading state.streams frame.streamId
                                      (fun _ => reading) },
                       outbound := connectionOutbound,
                       observed := observed }
  | .windowUpdate =>
    if frame.payload.size != 4 then
      throw (.protocol (.invalidFramePayload .windowUpdate frame.payload.size))
    else
      let increment := readUInt32 frame.payload 0 &&& Codec.maxStreamId
      if frame.streamId == 0 then
        if increment == 0 then
          throw (.protocol (.flowControl
            "a connection WINDOW_UPDATE carried a zero increment"))
        else
          let window := state.connectionSendWindow + Int.ofNat increment.toNat
          if window > maxFlowWindow then
            throw (.protocol (.flowControl
              "a connection WINDOW_UPDATE overflowed the connection send window"))
          else
            pure { state := { state with connectionSendWindow := window } }
      else
        match findReading? state.streams frame.streamId with
        | none =>
          if retiredStream state frame.streamId then pure { state }
          else throw (.protocol (.unexpectedFrame .windowUpdate frame.streamId))
        | some reading =>
          if increment == 0 then
            -- RFC 9113 §6.9: a stream WINDOW_UPDATE with a zero increment is a stream error.
            pure { state := { state with
                              streams := removeReading state.streams frame.streamId }
                   outbound := #[⟨.rstStream, Codec.Flags.none, frame.streamId,
                                   resetPayload 1⟩]
                   retired := #[(frame.streamId, .error (.protocol (.flowControl
                                    "a stream WINDOW_UPDATE carried a zero increment")))] }
          else
            let window := reading.sendWindow + Int.ofNat increment.toNat
            if window > maxFlowWindow then
              pure { state := { state with
                                streams := removeReading state.streams frame.streamId }
                     outbound := #[⟨.rstStream, Codec.Flags.none, frame.streamId,
                                     resetPayload 3⟩]
                     retired := #[(frame.streamId, .error (.protocol (.flowControl
                                      "a stream WINDOW_UPDATE overflowed the stream send window")))] }
            else
              pure { state := { state with
                                streams := updateReading state.streams frame.streamId
                                  fun current => { current with sendWindow := window } } }
  | .priority =>
    if frame.payload.size != 5 then
      throw (.protocol (.invalidFramePayload .priority frame.payload.size))
    else
      pure { state }
  | .pushPromise =>
    throw (.protocol (.unexpectedFrame .pushPromise frame.streamId))
  | .unknown _ =>
    pure { state }

/-- Admit queued submissions while the peer's concurrent-stream capacity allows, oldest first.
Returns the admitted identifiers in ascending order together with the HEADERS frames in the same
order. -/
private def admitQueuedAux (state : State) (fuel : Nat)
    (admittedRev : List UInt32) (actionsRev : List Action) :
    State × Array Action × List UInt32 :=
  match fuel with
  | 0 => (state, actionsRev.reverse.toArray, admittedRev.reverse)
  | fuel + 1 =>
    match state.queued[0]? with
    | none => (state, actionsRev.reverse.toArray, admittedRev.reverse)
    | some pending =>
      let atCapacity : Bool :=
        match state.serverMaxConcurrentStreams with
        | some limit => decide (state.streams.size >= limit)
        | none => false
      if atCapacity then
        (state, actionsRev.reverse.toArray, admittedRev.reverse)
      else
        let frame : Codec.Frame :=
          { frameType := .headers
            flags :=
              if pending.endStream then
                Codec.Flags.union Codec.Flags.endStream Codec.Flags.endHeaders
              else Codec.Flags.endHeaders
            streamId := pending.streamId
            payload := pending.block }
        let stream : StreamReading :=
          { sendWindow := Int.ofNat state.serverInitialWindowSize
            receiveWindow := state.clientInitialWindowSize
            retainResponseBody := pending.retainResponseBody
            upload := pending.upload }
        let next : State :=
          { state with
              queued := state.queued.extract 1 state.queued.size
              streams := state.streams.insert pending.streamId stream }
        admitQueuedAux next fuel (pending.streamId :: admittedRev)
          (Action.writeFrame frame :: actionsRev)

/-- Admit every queued submission the peer's current concurrent-stream limit allows, returning the
admitted identifiers in ascending order. -/
private def admitQueuedPure (state : State) :
    State × Array Action × List UInt32 :=
  admitQueuedAux state state.queued.size [] []

/-- Frame as much of one stream's buffered request body as the current credit allows. `fuel` is
one more than the stream's unsent byte count, so each iteration consumes at least one byte and
terminates; a completed empty body emits one empty DATA frame carrying `END_STREAM`. -/
private def drainUploadStep (state : State) (id : UInt32) (fuel : Nat) :
    State × Array Action :=
  match fuel with
  | 0 => (state, #[])
  | fuel + 1 =>
    match findReading? state.streams id with
    | none => (state, #[])
    | some reading =>
      match reading.upload with
      | none => (state, #[])
      | some upload =>
        let remaining := upload.pending.size - upload.offset
        if remaining == 0 then
          if upload.complete then
            let frame : Codec.Frame :=
              { frameType := .data
                flags := Codec.Flags.endStream
                streamId := id
                payload := ByteArray.empty }
            let reading := { reading with upload := none }
            ({ state with streams := updateReading state.streams id (fun _ => reading) },
             #[Action.writeFrame frame])
          else
            (state, #[])
        else
          let available := sendCredit state reading
          if available <= 0 then
            (state, #[])
          else
            let chunk := min remaining (Int.toNat available)
            let last := upload.complete && chunk == remaining
            let payload := upload.pending.extract upload.offset (upload.offset + chunk)
            let frame : Codec.Frame :=
              { frameType := .data
                flags := if last then Codec.Flags.endStream else Codec.Flags.none
                streamId := id
                payload }
            let reading' : StreamReading :=
              { reading with
                  sendWindow := reading.sendWindow - Int.ofNat chunk
                  upload :=
                    if last then
                      none
                    else
                      some { upload with offset := upload.offset + chunk } }
            let state' : State :=
              { state with
                  connectionSendWindow := state.connectionSendWindow - Int.ofNat chunk
                  streams := updateReading state.streams id (fun _ => reading') }
            let (final, rest) := drainUploadStep state' id fuel
            (final, #[Action.writeFrame frame] ++ rest)

/-- Drain the buffered request bodies of the named streams in identifier order, using the
connection send credit the current state allows and accumulating the actions in one reversal. -/
private def drainUploadsList (state : State) (ids : List UInt32)
    (reversed : List Action) : State × List Action :=
  match ids with
  | [] => (state, reversed)
  | id :: rest =>
    let fuel :=
      match findReading? state.streams id with
      | some reading =>
        match reading.upload with
        | some upload => (upload.pending.size - upload.offset) + 1
        | none => 0
      | none => 0
    let (state', more) := drainUploadStep state id fuel
    drainUploadsList state' rest
      (more.foldl (fun acc action => action :: acc) reversed)

/-- Drain the named streams' buffered request bodies, which must be in ascending identifier order. -/
private def drainUploads (state : State) (ids : List UInt32) : State × Array Action :=
  let (final, reversed) := drainUploadsList state ids []
  (final, reversed.reverse.toArray)

/-- The identifiers of every active stream, in ascending order. -/
private def activeStreamIds (state : State) : List UInt32 :=
  state.streams.keys

/-- Append a body piece to a stream's upload state, compacting the already-framed prefix when
needed. -/
private def appendUpload (upload : Upload) (piece : ByteArray) (last : Bool) : Upload :=
  let pending :=
    if upload.offset == 0 then upload.pending
    else upload.pending.extract upload.offset upload.pending.size
  { upload with
      pending := pending ++ piece
      offset := 0
      complete := upload.complete || last
      received := upload.received + piece.size }

/-- End one stream locally with `outcome`: emit one RST_STREAM with the CANCEL code for an active
stream and publish the outcome, or retire a queued submission without any wire write. Either
removal can free capacity, so queued submissions are admitted in the same transition. A stream
that already reached an outcome is unchanged. -/
private def terminateStreamState (state : State) (id : UInt32) (outcome : StreamError) :
    State × Array Action :=
  match findReading? state.streams id with
  | some _ =>
    let frame : Codec.Frame := ⟨.rstStream, Codec.Flags.none, id, cancelPayload⟩
    let state := { state with streams := removeReading state.streams id }
    let (admitted, admitActions, newlyAdmitted) := admitQueuedPure state
    let (final, drainActions) := drainUploads admitted newlyAdmitted
    (final,
     #[Action.writeFrame frame, Action.publish id (.error outcome)] ++ admitActions
       ++ drainActions)
  | none =>
    if state.queued.any fun pending => pending.streamId == id then
      -- The request is still waiting for capacity: retire it before any wire write.
      let state := { state with
                      queued := state.queued.filter fun pending =>
                        pending.streamId != id }
      (state, #[Action.publish id (.error outcome)])
    else
      (state, #[])

/-- Handle one received frame: apply its state transition, publish retired stream outcomes, emit
the control frames it calls for, admit queued submissions the transition frees capacity for, and
drain buffered request bodies. While a fragmented header block is pending, only its CONTINUATION
may arrive (RFC 9113 §6.2); every other frame type or stream is a connection-level refusal. -/
private def handleFrame (state : State) (frame : Codec.Frame) :
    Except StreamError (State × Array Action × Array Observation) := do
  match state.pending with
  | some pending =>
    if frame.frameType != .continuation || frame.streamId != pending.streamId then
      throw (.protocol (.unexpectedFrame frame.frameType frame.streamId))
  | none => pure ()
  let result ← stepFrame state frame
  let publishActions :=
    result.retired.map fun entry => Action.publish entry.1 entry.2
  let outboundActions :=
    result.outbound.map fun control => Action.writeFrame control
  let (admitted, admitActions, newlyAdmitted) := admitQueuedPure result.state
  let affected : List UInt32 :=
    match frame.frameType with
    | .settings =>
      if result.state.serverMaxFrameSize != state.serverMaxFrameSize
          || result.state.serverInitialWindowSize != state.serverInitialWindowSize then
        activeStreamIds admitted
      else newlyAdmitted
    | .windowUpdate =>
      if frame.streamId == 0 then
        activeStreamIds admitted
      else
        let updated : List UInt32 :=
          match findReading? admitted.streams frame.streamId with
          | some _ => [frame.streamId]
          | none => []
        updated ++ newlyAdmitted
    | _ => newlyAdmitted
  let (final, drainActions) := drainUploads admitted affected
  pure (final, publishActions ++ outboundActions ++ admitActions ++ drainActions,
    result.observed)

/-- Handle a validated submission: allocate the next odd client identifier, enqueue the request,
admit it when capacity exists, and frame any body bytes the current credit allows. -/
private def handleSubmit (state : State) (block : ByteArray) (endStream : Bool)
    (body : ByteArray) (declared : Option Nat) (retainResponseBody : Bool) :
    Except StreamError (State × Array Action) := do
  match submitRefusal? state block with
  | some error => throw (StreamError.ofExchangeError error)
  | none =>
    let id := UInt32.ofNat state.nextStreamId
    let upload : Option Upload :=
      if endStream then
        none
      else if body.isEmpty then
        some { pending := ByteArray.empty
               offset := 0
               complete := false
               declared := declared
               received := 0 }
      else
        some { pending := body
               offset := 0
               complete := true
               declared := declared
               received := body.size }
    let pending : PendingSubmit :=
      { streamId := id, block, endStream, upload, retainResponseBody }
    let state :=
      { state with
          nextStreamId := state.nextStreamId + 2
          queued := state.queued.push pending }
    let (admitted, admitActions, newlyAdmitted) := admitQueuedPure state
    let (final, drainActions) := drainUploads admitted newlyAdmitted
    pure (final, admitActions ++ drainActions)

/-- Handle one body piece from a source: check the declared length when this is the final piece,
append it to the upload buffer, and frame what the current credit allows. -/
private def handleBodyChunk (state : State) (id : UInt32) (piece : ByteArray) (last : Bool) :
    Except StreamError (State × Array Action) := do
  match findReading? state.streams id with
  | none => pure (state, #[])
  | some reading =>
    match reading.upload with
    | none => pure (state, #[])
    | some upload =>
      if upload.complete then
        pure (state, #[])
      else
        let produced := upload.received + piece.size
        let mismatch? : Option String :=
          match upload.declared with
          | some length =>
            if last && produced != length then
              some s!"the request body source produced {produced} octets, not its declared {length}"
            else
              none
          | none => none
        match mismatch? with
        | some detail =>
          pure (terminateStreamState state id (.unsupportedRequest detail))
        | none =>
          let upload := appendUpload upload piece last
          let reading := { reading with upload := some upload }
          let state :=
            { state with streams := updateReading state.streams id (fun _ => reading) }
          let (final, drainActions) := drainUploads state [id]
          pure (final, drainActions)

/-- Handle the end of a body source with no pending piece: check the declared length, mark the
upload complete, and frame the remaining bytes or the empty `END_STREAM` DATA frame. -/
private def handleBodyEnd (state : State) (id : UInt32) :
    Except StreamError (State × Array Action) := do
  match findReading? state.streams id with
  | none => pure (state, #[])
  | some reading =>
    match reading.upload with
    | none => pure (state, #[])
    | some upload =>
      if upload.complete then
        pure (state, #[])
      else
        let mismatch? : Option String :=
          match upload.declared with
          | some length =>
            if upload.received != length then
              some s!"the request body source produced {upload.received} octets, not its declared {length}"
            else
              none
          | none => none
        match mismatch? with
        | some detail =>
          pure (terminateStreamState state id (.unsupportedRequest detail))
        | none =>
          let upload := { upload with complete := true }
          let reading := { reading with upload := some upload }
          let state :=
            { state with streams := updateReading state.streams id (fun _ => reading) }
          let (final, drainActions) := drainUploads state [id]
          pure (final, drainActions)

/-- Return `octets` of stream receive credit withheld for `streamId`. An active stream with a
positive acknowledgement adds the octets to its pending receive credit and flushes it by the
stream's flush rule, emitting one stream `WINDOW_UPDATE` for the flushed amount; a zero
acknowledgement or a retired, queued or absent stream leaves the state unchanged and writes no
frame. An acknowledgement that would take the stream's receive window plus pending credit past
the 31-bit flow-control maximum ends only that stream with a flow-control error, emits its
`RST_STREAM`, publishes the error, and admits queued submissions the removal frees capacity for.
-/
private def handleAckResponseData (state : State) (id : UInt32) (octets : Nat) :
    Except StreamError (State × Array Action) := do
  if octets == 0 then
    pure (state, #[])
  else
    match findReading? state.streams id with
    | none => pure (state, #[])
    | some reading =>
      if octets > maxFlowWindow.toNat - (reading.receiveWindow + reading.pendingReceiveCredit)
      then
        let frame : Codec.Frame := ⟨.rstStream, Codec.Flags.none, id, resetPayload 3⟩
        let state := { state with streams := removeReading state.streams id }
        let (admitted, admitActions, newlyAdmitted) := admitQueuedPure state
        let (final, drainActions) := drainUploads admitted newlyAdmitted
        let error : StreamError :=
          .protocol (.flowControl
            "a response data acknowledgement overflowed the stream receive window")
        pure (final,
          #[Action.writeFrame frame, Action.publish id (.error error)] ++ admitActions
            ++ drainActions)
      else
        let flush := flushWindow reading.receiveWindow
          (reading.pendingReceiveCredit + octets) state.windowUpdateThreshold
        let reading :=
          { reading with
              receiveWindow := flush.window
              pendingReceiveCredit := flush.pending }
        let state :=
          { state with streams := updateReading state.streams id (fun _ => reading) }
        let actions :=
          match flush.increment with
          | some increment => #[Action.writeFrame (windowUpdateFrame id increment)]
          | none => #[]
        pure (state, actions)

/-- One deterministic step: same state and event give the same next state, ordered actions and
observations. The observations carry the final response head at the transition that first records
it, and one `responseData` for each nonempty DATA application payload of a non-retaining stream;
a step that refuses at the connection level returns the typed error, and the driver then applies
`failAll`. -/
def stepObserved (state : State) (event : Event) :
    Except StreamError (State × Array Action × Array Observation) := do
  match event with
  | .frame frame => handleFrame state frame
  | .submit block endStream body declared => do
      let (next, actions) ← handleSubmit state block endStream body declared true
      pure (next, actions, #[])
  | .submitNonRetaining block endStream body declared => do
      let (next, actions) ← handleSubmit state block endStream body declared false
      pure (next, actions, #[])
  | .ackResponseData id octets => do
      let (next, actions) ← handleAckResponseData state id octets
      pure (next, actions, #[])
  | .bodyChunk id piece last => do
      let (next, actions) ← handleBodyChunk state id piece last
      pure (next, actions, #[])
  | .bodyEnd id => do
      let (next, actions) ← handleBodyEnd state id
      pure (next, actions, #[])
  | .bodyFailed id detail =>
      let (next, actions) := terminateStreamState state id (.unsupportedRequest detail)
      pure (next, actions, #[])
  | .cancel id =>
      let (next, actions) := terminateStreamState state id .cancelled
      pure (next, actions, #[])
  | .deadline id =>
      let (next, actions) := terminateStreamState state id .deadline
      pure (next, actions, #[])

/-- One deterministic step: the same next state and ordered actions as `stepObserved`, discarding
its observations. -/
def step (state : State) (event : Event) :
    Except StreamError (State × Array Action) := do
  let (next, actions, _) ← stepObserved state event
  pure (next, actions)

end Multiplexer

end Http.H2

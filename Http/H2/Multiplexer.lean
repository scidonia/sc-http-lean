/-
  Connection-owned coordination for multiple HTTP/2 streams over a caller-provided `Carrier`.

  This module defines a `Multiplexer` over one already-established connection and a
  `StreamHandle` per request submitted on it. The multiplexer owns one reader and one writer.
  The reader is a single task that reads frames in wire order, keeps one HPACK dynamic table for
  the whole connection, and routes each frame to the stream its identifier names. The writer is
  the set of operations that emit frames; each such operation holds the multiplexer's state lock
  while it writes, so HEADERS, RST_STREAM and control frames are serialized and never interleave
  on the wire. A carrier write that throws is converted to the typed write failure rather than
  escaping the operation. Client-initiated stream identifiers are allocated in increasing odd
  order, and the identifier is allocated in the same critical section that writes the request
  HEADERS, so wire order and allocation order agree.

  Each handle has one terminal outcome: a completed `Result`, or a typed `StreamError`. A handle
  completes when its stream receives `END_STREAM`, with the head, body and trailers that arrived
  on that identifier only. `cancel` and `deadline` record a terminal outcome for the signalling
  handle and serialize one RST_STREAM carrying that identifier; neither closes the connection nor
  changes another handle's outcome. A signal delivered after the handle already reached a
  terminal outcome is a no-op. The outcome lives in a cell the handle owns, so `await` reads that
  cell directly and keeps working after the connection removes the stream's routing. The
  connection keeps a routing only while its stream is active, and it publishes the outcome before
  removing the routing, so a completed response or a cancelled stream leaves no body, result or
  identifier behind, and the connection's lookups stay proportional to the streams still in
  flight.

  The deadline signal is a value the caller delivers to one handle. It is not a timer, it uses no
  clock, and it does not interrupt an already-blocked `Carrier.read`: the reader remains blocked
  until the caller's carrier returns, and only then records a later frame. Nothing in this module
  preempts the reader or another stream, so no elapsed-time or prompt-interruption behavior is
  promised. Timer semantics are outside this module; `StreamHandle.deadline` takes the signal as
  a value the caller delivers.

  A request on this route may carry either of the request's existing body forms: the whole-body
  `Request.body`, or the incremental `Request.bodySource` with its reader. Carrying both is
  refused with `ExchangeError.unsupportedRequest` before any stream identifier is allocated or
  any request octet is written. The request HEADERS frame ends the stream when the request carries
  neither body bytes nor a body source; otherwise it is sent without `END_STREAM`, and a separate
  task emits the body as request DATA. The route applies send-side flow control. Its connection
  send window starts at the protocol default of 65,535 octets, and a new stream's send window
  starts from the peer's `SETTINGS_INITIAL_WINDOW_SIZE` (the protocol default until the peer names
  another value). A later SETTINGS that changes `INITIAL_WINDOW_SIZE` adjusts every open stream's
  send window by the difference, and a lower value can leave a window negative. A change whose
  delta would take any active stream's send window above the 31-bit maximum of 2^31 - 1 is a
  connection-level flow-control error: the changed setting is not committed, and every active
  handle receives the typed `ProtocolError.flowControl` failure. `WINDOW_UPDATE` on stream 0
  adds connection credit; on a nonzero stream identifier it adds that stream's credit.
  Each request DATA frame carries at most the smallest of the remaining connection credit, that
  stream's credit, and the peer's `SETTINGS_MAX_FRAME_SIZE`, and the octets it carries debit both
  windows. When the available credit is not positive, the sending task waits on the connection's
  condition variable, which releases the state lock, so the single reader remains free to
  process SETTINGS and `WINDOW_UPDATE` and wake the sender. Credit increases are applied under
  the state lock, and the reader notifies the condition after each dispatched frame. A local
  carrier write failure that closes the connection publishes the typed failure to every open
  handle and then notifies the condition, so a sender parked on zero credit rechecks the closed
  connection and returns instead of remaining asleep.

  The route applies receive-side flow control. Its connection and per-stream receive windows
  start at the protocol default of 65,535 octets. The reader charges each DATA frame's full wire
  payload length, including any pad length and padding, against both windows before stripping the
  padding to keep the application-body octets, and for a frame with a nonzero payload it returns
  the consumed credit with one `WINDOW_UPDATE` on the stream and one on stream 0, written in the
  same serialized critical section as the other control frames. A DATA frame whose wire payload
  exceeds the remaining connection or stream receive window ends the connection with
  `ProtocolError.flowControl`. DATA on a stream this connection has already retired still spends
  and immediately returns connection credit, so a late frame never strands the connection
  window; it returns no stream credit because that stream has no receive window left to
  replenish. The client sends no `SETTINGS_INITIAL_WINDOW_SIZE`, so both receive windows keep the
  protocol default; the peer's value configures only this connection's send windows. A
  response's DATA is accumulated until its stream ends. The route adds no priority scheduling,
  no server push, and no congestion-control tuning, and it promises no fairness, DATA
  segmentation, stream arrival order, or completion order. The reader is bounded by
  `Codec.defaultMaxFrameSize` per received frame and by `maxFramesPerStreamResponse` frames for
  one response, so one stream's buffered response is finite. A fragmented header block is counted
  frame by frame against that same per-stream budget while its stream is active, and against the
  count the open block retains after a local cancel removes the stream's routing; its fragments
  are retained as a bounded array joined once when the block ends. The reader treats a frame that
  violates the connection's framing or header compression as a connection-level failure: every
  stream without a terminal outcome receives that failure and the reader stops. GOAWAY and a
  closed carrier end the connection the same way, and a later submission is refused. A frame on a
  stream this connection has already retired is not by itself a failure of the connection while
  the retired-header frame budget below admits it: the peer may have sent it before it observed
  the stream's end, and one stream's late octets must not disturb another stream that is still in
  flight. Spending past that budget is the stated exception and ends the connection. A complete
  late HEADERS block on a retired client stream is decoded so that its insertions still reach the
  one connection-wide HPACK dynamic table, and its fields are then discarded; late DATA,
  RST_STREAM and WINDOW_UPDATE frames are discarded. Decoding and discarding for retired streams
  is bounded by one connection-wide budget of 1,024 header frames: each complete late HEADERS
  frame and each CONTINUATION processed on a retired fragmented block spends one unit before the
  frame is decoded or its payload retained, and the units are shared by every retired stream
  identifier. Every frame within the budget is still decoded, so its insertions reach the shared
  table; the frame that would spend the 1,025th unit is not decoded and instead ends the
  connection with `StreamError.protocol (.tooManyFrames 1024)`, published to every handle without
  a terminal outcome, while a handle that already has one keeps it. The one-shot
  `Http.H2.exchange` instead returns as soon as its response ends: it reads exactly one response,
  stops at the frame carrying `END_STREAM`, and reads no later frame, so a header block the peer
  sends afterwards is never inspected or decoded there; it has no other stream whose
  dynamic-table state could depend on that block. The multiplexer keeps reading after one
  stream's end and continues decoding late HEADERS, so the compression state other live streams
  share stays consistent. An unknown, even or not-yet-allocated stream identifier remains a
  connection-level refusal.

  The peer's `SETTINGS_MAX_CONCURRENT_STREAMS` bounds how many streams this connection writes
  request HEADERS for at once. The limit is retained from the initial SETTINGS, replaced by a
  later SETTINGS that names it, and left unchanged by one that omits it; `none` means the peer
  named none. A submission beyond the current capacity still receives its `StreamHandle` with its
  identifier allocated in submission order, but its HEADERS wait in the connection's queue. When
  a stream ends or a SETTINGS raises the limit, queued submissions are admitted oldest first in
  the same critical section that frees capacity, so wire order is submission order.
  `StreamHandle.cancel` and `StreamHandle.deadline` retire a queued handle before any request
  octet is written, and a queued request's body task does not pull its source or send DATA until
  its HEADERS are admitted. `Multiplexer.maxConcurrentStreams?` reports the current limit so a
  pool can combine it with its own per-origin stream capacity.

  The caller owns the carrier and its lifetime. This module sends no GOAWAY and closes nothing;
  when the carrier closes, the reader observes the closed connection, records the failure on the
  streams that are still open, and stops. TLS, ALPN, session and pool integration, and any
  transport runtime remain outside this module: it exposes the per-connection values and handles
  those layers combine, but imports `Std.Sync.Mutex` for its state lock and the per-handle
  completion cells, and no runtime adapter, so the library's closure stays free of LeanIn and
  `Std.Async`.
-/
import Std.Sync.Mutex
import Http.H2.Connection
import Http.H2.Exchange
import Http.H2.Stream
import Http.H2Driver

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
peer that only sends frames for a live stream cannot keep the reader accumulating without end.
Each received frame is read with `Codec.defaultMaxFrameSize`, so the frame count and that
per-frame limit together bound one response's buffered frame payload. -/
def maxFramesPerStreamResponse : Nat := 1024

/-- The number of header frames the connection may decode and discard for streams it has already
retired. The budget is connection-wide across retired stream identifiers: each complete late
HEADERS frame and each CONTINUATION belonging to a retired fragmented header block spends one
unit, counted before the frame is decoded or its payload retained. The frame that would spend one
unit beyond this budget is not decoded; it ends the connection with
`StreamError.protocol (.tooManyFrames maxRetiredHeaderFrames)` for every handle without a
terminal outcome. -/
def maxRetiredHeaderFrames : Nat := 1024

/-- One handle's completion cell: the terminal outcome the handle reports, and the condition
variable a waiting handle uses. The cell belongs to the handle, so `StreamHandle.await` reads the
outcome directly and keeps working after the connection retires the stream's routing. -/
private structure Completion where
  /-- The handle's single terminal outcome, once published. -/
  outcome : Std.Mutex (Option (Except StreamError Result))
  /-- Woken whenever an outcome is published. -/
  ready : Std.Condvar

namespace Completion

/-- A fresh, empty completion cell. -/
private def new : IO Completion := do
  let outcome ← Std.Mutex.new (none : Option (Except StreamError Result))
  let ready ← Std.Condvar.new
  pure { outcome, ready }

/-- Publish `outcome` as the terminal outcome unless one already exists, then wake every waiter.
Publishing at most once makes the first terminal path win and every later signal a no-op. -/
private def deliver (completion : Completion) (outcome : Except StreamError Result) : IO Unit := do
  completion.outcome.atomically do
    let current ← get
    if current.isNone then
      set (some outcome)
  completion.ready.notifyAll

end Completion

/-- A terminal outcome to publish to the handle that owns it, paired with nothing else: the
publishing critical section removes the stream's routing immediately afterwards. -/
private structure Retired where
  /-- The handle's completion cell. -/
  completion : Completion
  /-- The outcome the handle reports. -/
  outcome : Except StreamError Result

/-- One active response accumulating under one stream identifier, together with the completion
cell its handle owns. An entry exists only while the stream is active: when the stream reaches a
terminal outcome, that outcome is published to `completion` and the entry is removed, so the
connection keeps no completed response and no retired identifier. -/
private structure StreamReading where
  /-- The final response head once it has arrived. -/
  head : Option (Http.Status × Array Http.Header) := none
  /-- The DATA payloads of this stream, in frame order. -/
  body : Array ByteArray := #[]
  /-- The trailing header block's regular fields. -/
  trailers : Array Http.Header := #[]
  /-- The handle's completion cell, where this stream's terminal outcome is published. -/
  completion : Completion
  /-- The number of frames this stream has consumed. -/
  frames : Nat := 0
  /-- This stream's remaining send credit for request DATA. A peer's lower
  `INITIAL_WINDOW_SIZE` can make it negative, and the sender then waits for enough
  `WINDOW_UPDATE` credit to bring it back above zero. -/
  sendWindow : Int := 0
  /-- This stream's remaining receive credit for response DATA. It starts at the protocol
  default, because this client advertises no `INITIAL_WINDOW_SIZE`, and is restored as the
  reader consumes each DATA frame's wire payload. -/
  receiveWindow : Nat := defaultInitialWindowSize

/-- The response one reading has accumulated, as the outcome its handle reports. -/
private def StreamReading.outcome (reading : StreamReading) : Except StreamError Result :=
  match reading.head with
  | some (status, headers) =>
    .ok { status, headers, body := concatByteArrays reading.body, trailers := reading.trailers }
  | none => .error (.protocol .missingStatus)

/-- One fragmented header block the reader is assembling. Its fragments are kept in wire order and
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
wire order agree, and its completion cell lets `cancel` or `deadline` retire it before any
request octet is written. -/
private structure PendingSubmit where
  /-- The client stream identifier this request will occupy. -/
  streamId : UInt32
  /-- The encoded request HEADERS payload. -/
  block : ByteArray
  /-- Whether the HEADERS frame ends the request stream, which it does when the request carries
  no body. -/
  endStream : Bool
  /-- The handle's completion cell, where its terminal outcome is published. -/
  completion : Completion

/-- The connection's shared state: the next client stream identifier, the server's frame-size
limit, the peer's concurrent-stream limit and the submissions waiting on it, the single HPACK
dynamic table, an open fragmented header block, and the per-stream readings. `pending` is the
frame-order rule: while a header block is fragmented, only a CONTINUATION for that stream may
follow. -/
private structure MultiplexerState where
  /-- The next client-initiated stream identifier: odd and increasing. -/
  nextStreamId : Nat := 1
  /-- The largest frame payload the server accepts. -/
  serverMaxFrameSize : Nat := Codec.defaultMaxFrameSize
  /-- The peer's `INITIAL_WINDOW_SIZE` at the time a stream is opened. A later SETTINGS adjusts
  every open stream by the change and seeds the next stream with the new value. -/
  serverInitialWindowSize : Nat := defaultInitialWindowSize
  /-- The peer's `MAX_CONCURRENT_STREAMS`, or `none` when it has named no limit. A later
  SETTINGS that names the parameter replaces it; one that omits it leaves it in force. -/
  serverMaxConcurrentStreams : Option Nat := none
  /-- Requests whose identifiers are allocated but whose HEADERS wait for the peer's
  concurrent-stream capacity, in submission order. -/
  queued : Array PendingSubmit := #[]
  /-- The connection-wide remaining send credit for request DATA. It starts at the protocol
  default and only `WINDOW_UPDATE` frames on stream 0 change it. -/
  connectionSendWindow : Int := Int.ofNat defaultInitialWindowSize
  /-- The connection-wide remaining receive credit for response DATA across every stream. It
  starts at the protocol default and is restored as the reader consumes each DATA frame's wire
  payload. -/
  connectionReceiveWindow : Nat := defaultInitialWindowSize
  /-- The one HPACK dynamic table the reader threads across every header block. -/
  table : Codec.Hpack.DynamicTable := .empty
  /-- An open fragmented header block: its stream, whether it ends the stream, and its fragments. -/
  pending : Option PendingHeaderBlock := none
  /-- The active stream routings, in identifier order. An entry is removed in the same critical
  section that publishes its terminal outcome, so a completed or cancelled stream leaves no body,
  result or identifier behind. -/
  streams : Array (UInt32 × StreamReading) := #[]
  /-- The header frames this connection has spent decoding and discarding for streams it has
  already retired. The count is shared by every retired stream identifier, so rotating late
  header frames across retired identifiers cannot extend the budget. -/
  retiredHeaderFrames : Nat := 0
  /-- Whether the connection has ended. A closed connection submits nothing. -/
  closed : Bool := false

/-- Connection-owned coordination for HTTP/2 streams over one caller-provided `Carrier`. Its
fields are private: the reader and the serialized writer are the only ways the connection's state
changes, and a caller observes it through `StreamHandle` outcomes. -/
structure Multiplexer where
  private mk ::
  /-- The caller's already-established connection. -/
  private carrier : Carrier
  /-- The connection state, guarded by one mutex. -/
  private state : Std.Mutex MultiplexerState
  /-- Woken when send credit, a stream's routing, or the connection's open state changes, so a
  parked body sender rechecks the state it waits on. -/
  private sendReady : Std.Condvar

/-- One submitted request on a multiplexer: its client stream identifier, its completion cell and
the connection it belongs to. The handle's outcomes are produced by `await`, `cancel` and
`deadline`; the structure is constructed only by `Multiplexer.submit`. -/
structure StreamHandle where
  private mk ::
  /-- The client-initiated stream identifier this request occupies. -/
  streamId : UInt32
  /-- This handle's completion cell, owned here so the outcome outlives the routing. -/
  private completion : Completion
  /-- The connection the stream belongs to. -/
  private mux : Multiplexer

namespace Multiplexer

/-- The active stream reading for `id`, if that stream has not yet reached a terminal outcome. -/
private def findReading? (streams : Array (UInt32 × StreamReading)) (id : UInt32) :
    Option StreamReading :=
  streams.findSome? fun entry => if entry.1 == id then some entry.2 else none

/-- Replace the stream reading for `id`, leaving every other entry untouched. -/
private def updateReading (streams : Array (UInt32 × StreamReading)) (id : UInt32)
    (f : StreamReading → StreamReading) : Array (UInt32 × StreamReading) :=
  streams.map fun entry =>
    if entry.1 == id then (entry.1, f entry.2) else entry

/-- Remove the stream routing for `id`, leaving every other entry untouched. -/
private def removeReading (streams : Array (UInt32 × StreamReading)) (id : UInt32) :
    Array (UInt32 × StreamReading) :=
  streams.filter fun entry => entry.1 != id

/-- Retire one stream: remove its routing and return the outcome its handle must receive. The
caller publishes the outcome before installing the state that no longer contains the entry. -/
private def retire (state : MultiplexerState) (id : UInt32) (reading : StreamReading) :
    MultiplexerState × Array Retired :=
  ({ state with streams := removeReading state.streams id },
   #[{ completion := reading.completion, outcome := reading.outcome }])

/-- End every active stream with the same connection-level failure and mark the connection
closed. No entry holds a completed response, so every active stream receives `error`. The
retired-header count is cleared in the same transition: the connection accepts no further frame,
so no discarded-frame history outlives the failure. -/
private def failAll (state : MultiplexerState) (error : StreamError) :
    MultiplexerState × Array Retired :=
  let active := state.streams.map fun entry =>
    { completion := entry.2.completion, outcome := .error error }
  let waiting := state.queued.map fun pending =>
    { completion := pending.completion, outcome := .error error }
  let failed : MultiplexerState :=
    { state with
        closed := true
        streams := #[]
        queued := #[]
        pending := none
        retiredHeaderFrames := 0 }
  (failed, active ++ waiting)

/-- Publish each terminal outcome to the handle that owns it. -/
private def publish (retired : Array Retired) : IO Unit := do
  for entry in retired do
    entry.completion.deliver entry.outcome

/-- Write `bytes` on the connection's carrier. A carrier that throws is reported as the typed
write failure carrying the thrown exception's text, so every caller maps it to
`StreamError.transport (.writeFailed detail)`; a returned typed failure is preserved unchanged. -/
private def writeCarrier (mux : Multiplexer) (bytes : ByteArray) :
    IO (Except TransportError Unit) := do
  try
    mux.carrier.write bytes
  catch error =>
    pure (.error (.writeFailed (toString error)))

/-- Write the request HEADERS of every queued submission the peer's current
`MAX_CONCURRENT_STREAMS` admits, oldest first. The caller holds the state lock, so admission is
serialized against every other frame the connection emits. Each admitted stream enters the
routing table in the same transition that writes its HEADERS, so the reader may route its
response as soon as the write returns. A queued request that `cancel` or `deadline` retired has
already left the queue and is never written here.

A request whose body is sent from a separate task starts that task at submission and parks it
outside this critical section until its stream is admitted or retired, so no request DATA or
body-source pull precedes the HEADERS write. `none` as the peer's limit means it named no limit,
so every queued request is admitted. A framing or carrier write failure is returned as the typed
failure; the caller fails the connection for every handle. -/
private partial def admitQueued (mux : Multiplexer) (state : MultiplexerState) :
    IO (Except StreamError MultiplexerState) := do
  match state.queued[0]? with
  | none => pure (.ok state)
  | some pending =>
    let atCapacity : Bool :=
      match state.serverMaxConcurrentStreams with
      | some limit => decide (state.streams.size >= limit)
      | none => false
    if atCapacity then
      pure (.ok state)
    else
      let frame : Codec.Frame :=
        { frameType := .headers
          flags :=
            if pending.endStream then
              Codec.Flags.union Codec.Flags.endStream Codec.Flags.endHeaders
            else Codec.Flags.endHeaders
          streamId := pending.streamId
          payload := pending.block }
      match Codec.encode frame state.serverMaxFrameSize with
      | .error error =>
        pure (.error (.unsupportedRequest
          s!"the multiplexer could not frame its own header block: {reprStr error}"))
      | .ok bytes =>
        match ← writeCarrier mux bytes with
        | .error error => pure (.error (.transport error))
        | .ok () =>
          let state :=
            { state with
                queued := state.queued.extract 1 state.queued.size
                streams := state.streams.push (pending.streamId,
                  { completion := pending.completion
                    sendWindow := Int.ofNat state.serverInitialWindowSize }) }
          admitQueued mux state

/-- Whether `id` names a client stream this connection opened and has since retired: a nonzero
odd identifier below the next identifier it will allocate. Identifiers are allocated only in
increasing odd order, so this recognizes a retired stream without a set of historical
identifiers. -/
private def retiredStream (state : MultiplexerState) (id : UInt32) : Bool :=
  id != 0 && id % 2 == 1 && id.toNat < state.nextStreamId

/-- Spend one unit of the connection-wide retired-header budget before a late header frame is
decoded or its payload retained. The budget is shared by every retired stream identifier, so the
count is not reset when the peer addresses a different retired stream. The frame that would spend
one unit beyond the budget is refused with the typed frame-limit failure. -/
private def countRetiredHeaderFrame (state : MultiplexerState) :
    Except StreamError MultiplexerState :=
  if state.retiredHeaderFrames >= maxRetiredHeaderFrames then
    throw (.protocol (.tooManyFrames maxRetiredHeaderFrames))
  else
    pure { state with retiredHeaderFrames := state.retiredHeaderFrames + 1 }

/-- Decode a header block that arrives for a stream this connection has already retired. The
block's header compression still updates the one connection-wide dynamic table, because the peer
compressed it against that table and a later stream's block may reference its insertions. The
block produces no outcome: the stream already has one. -/
private def discardHeaderBlock (state : MultiplexerState) (block : ByteArray) :
    Except StreamError MultiplexerState := do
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
window, that stream's window, and the peer's frame-size limit. A non-positive result parks the
sender until a `WINDOW_UPDATE` or a SETTINGS change wakes it. -/
private def sendCredit (state : MultiplexerState) (reading : StreamReading) : Int :=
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

/-- The stream and connection WINDOW_UPDATE frames that return the credit one consumed DATA
frame charged. A zero-length frame charges nothing, and a zero increment is a protocol error, so
no update is emitted for it. -/
private def receiveWindowUpdates (streamId : UInt32) (increment : Nat) :
    Array Codec.Frame :=
  if increment == 0 then #[]
  else #[windowUpdateFrame streamId increment, windowUpdateFrame 0 increment]

/-- Decode one complete header block as the head or the trailers of active stream `id`, updating
the one connection-level dynamic table. A malformed block, an illegal pseudo-header field, or a
block in a position the stream cannot accept is a connection-level refusal. A block that ends the
stream returns the outcome to publish; the caller removes the routing in the same critical
section. -/
private def applyHeaderBlock (state : MultiplexerState) (id : UInt32) (block : ByteArray)
    (endStream : Bool) : Except StreamError (MultiplexerState × Array Retired) := do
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
            pure (state, #[])
        else
          let reading := { reading with head := some (status, headers) }
          if endStream then
            pure (retire state id reading)
          else
            pure ({ state with streams := updateReading state.streams id (fun _ => reading) },
              #[])
    | some _ =>
      if !endStream then throw (.protocol .trailersWithoutEndStream)
      match parseTrailers fields with
      | .error error => throw (.protocol error)
      | .ok trailers => pure (retire state id { reading with trailers })

/-- Spend one unit of stream `id`'s per-response frame budget and increment its count. -/
private def countFrame (state : MultiplexerState) (id : UInt32) :
    Except StreamError MultiplexerState := do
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
private def beginPending (state : MultiplexerState) (streamId : UInt32) (endStream : Bool)
    (fragment : ByteArray) (frames : Nat) : Except StreamError MultiplexerState := do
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
private def countPendingFrame (state : MultiplexerState) (pending : PendingHeaderBlock) :
    Except StreamError (MultiplexerState × PendingHeaderBlock) := do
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

/-- The transition one received frame calls for: the next state, the control frames the writer
must emit, and the terminal outcomes to publish before the state is installed. -/
private structure FrameResult where
  /-- The connection state after the frame. -/
  state : MultiplexerState
  /-- The control frames the writer must emit. -/
  outbound : Array Codec.Frame := #[]
  /-- The terminal outcomes to publish before installing `state`. -/
  retired : Array Retired := #[]

/-- Handle one received frame when no fragmented header block is pending, returning the next state,
the control frames the writer must emit, and any stream outcomes to publish first. A frame this
route can ignore leaves the state unchanged. -/
private def stepFrame (state : MultiplexerState) (frame : Codec.Frame) :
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
            else state.streams.map fun entry =>
              (entry.1, { entry.2 with sendWindow := entry.2.sendWindow + delta })
          -- RFC 9113 §6.9.2 with §6.9.1: the adjustment must not take any active stream's send
          -- window above the 31-bit maximum of 2^31 - 1. A valid stream WINDOW_UPDATE can leave a
          -- window exactly at that maximum, so a later SETTINGS increase whose delta would exceed
          -- it is a connection-level flow-control error. Refusing before the new value is
          -- committed leaves the accepted state unchanged: the changed setting is not applied and
          -- every active handle receives the typed connection-level refusal.
          if delta != 0 && streams.any fun entry => entry.2.sendWindow > maxFlowWindow then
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
      | some reading =>
        let error : StreamError := .protocol (.reset (readUInt32 frame.payload 0))
        pure { state := { state with streams := removeReading state.streams frame.streamId }
               retired := #[{ completion := reading.completion, outcome := .error error }] }
  | .headers =>
    match findReading? state.streams frame.streamId with
    | some _ =>
      let state ← countFrame state frame.streamId
      match Codec.applicationPayload? frame with
      | .error error => throw (.protocol (.malformedFrame error))
      | .ok block =>
        let endStream := Codec.Flags.has frame.flags Codec.Flags.endStream
        if Codec.Flags.has frame.flags Codec.Flags.endHeaders then
          let (state, retired) ← applyHeaderBlock state frame.streamId block endStream
          pure { state, retired }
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
            let (state, retired) ← applyHeaderBlock state frame.streamId block pending.endStream
            pure { state, retired }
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
        -- on; the reader consumes it and returns that credit with a connection WINDOW_UPDATE,
        -- so a late frame cannot strand the connection window.
        if wire > state.connectionReceiveWindow then
          throw (.protocol (.flowControl
            "a DATA frame exceeded the connection receive window"))
        else
          let state :=
            { state with
                connectionReceiveWindow :=
                  (state.connectionReceiveWindow - wire) + wire }
          let outbound :=
            if wire == 0 then #[] else #[windowUpdateFrame 0 wire]
          pure { state, outbound }
      else
        throw (.protocol (.unexpectedFrame .data frame.streamId))
    | some reading =>
      if reading.head.isNone then
        throw (.protocol (.unexpectedFrame .data frame.streamId))
      else
        let state ← countFrame state frame.streamId
        match Codec.applicationPayload? frame with
        | .error error => throw (.protocol (.malformedFrame error))
        | .ok bytes =>
          if wire > state.connectionReceiveWindow then
            throw (.protocol (.flowControl
              "a DATA frame exceeded the connection receive window"))
          else if wire > reading.receiveWindow then
            throw (.protocol (.flowControl
              "a DATA frame exceeded the stream receive window"))
          else
            -- The reader consumes this frame's application octets into the stream's buffered
            -- body in this same step, so the receive credit the frame charged is returned at
            -- once by the WINDOW_UPDATE frames emitted below.
            let connectionWindow :=
              (state.connectionReceiveWindow - wire) + wire
            let streamWindow := (reading.receiveWindow - wire) + wire
            let reading :=
              { reading with
                  body := reading.body.push bytes
                  frames := reading.frames + 1
                  receiveWindow := streamWindow }
            let state :=
              { state with connectionReceiveWindow := connectionWindow }
            let outbound := receiveWindowUpdates frame.streamId wire
            if Codec.Flags.has frame.flags Codec.Flags.endStream then
              let (state, retired) := retire state frame.streamId reading
              pure { state, outbound, retired }
            else
              pure { state := { state with
                                  streams := updateReading state.streams frame.streamId
                                    (fun _ => reading) }, outbound }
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
                   retired := #[{ completion := reading.completion
                                  outcome := .error (.protocol (.flowControl
                                    "a stream WINDOW_UPDATE carried a zero increment")) }] }
          else
            let window := reading.sendWindow + Int.ofNat increment.toNat
            if window > maxFlowWindow then
              pure { state := { state with
                                streams := removeReading state.streams frame.streamId }
                     outbound := #[⟨.rstStream, Codec.Flags.none, frame.streamId,
                                     resetPayload 3⟩]
                     retired := #[{ completion := reading.completion
                                    outcome := .error (.protocol (.flowControl
                                      "a stream WINDOW_UPDATE overflowed the stream send window")) }] }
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

/-- Handle one received frame: apply its state transition and emit the control frames it calls
for, all in one critical section, so the writer serializes them against request HEADERS and
RST_STREAM. A stream's terminal outcome is published before the state that removes its routing is
installed. A refusal gives every still-open handle the typed connection-level failure and closes
the connection. A control frame whose carrier write throws is mapped to the typed transport write
failure before the connection is failed. -/
private def dispatch (mux : Multiplexer) (frame : Codec.Frame) : IO (Except StreamError Unit) := do
  let outcome ← mux.state.atomically do
    let state ← get
    -- While a fragmented header block is pending, only its CONTINUATION may arrive (RFC 9113
    -- §6.2); every other frame type or stream is a connection-level refusal.
    match state.pending with
    | some pending =>
      if frame.frameType != .continuation || frame.streamId != pending.streamId then
        let error : StreamError :=
          .protocol (.unexpectedFrame frame.frameType frame.streamId)
        let (state, retired) := failAll state error
        publish retired
        set state
        return .error error
    | none => pure ()
    match stepFrame state frame with
    | .error error =>
      let (state, retired) := failAll (← get) error
      publish retired
      set state
      return .error error
    | .ok result =>
      publish result.retired
      set result.state
      let mut failure : Option StreamError := none
      for control in result.outbound do
        match Codec.encode control Codec.defaultMaxFrameSize with
        | .error error =>
          failure := some (.protocol (.malformedFrame error))
        | .ok bytes =>
          match ← writeCarrier mux bytes with
          | .error error => failure := some (.transport error)
          | .ok () => pure ()
      match failure with
      | some error =>
        let (state, retired) := failAll (← get) error
        publish retired
        set state
        return .error error
      | none =>
        -- A stream may have ended above, and a SETTINGS may have named a new limit. Both free
        -- capacity the queue can use; admission writes each HEADERS in this same critical
        -- section, so the queue's wire order is its submission order.
        match ← admitQueued mux (← get) with
        | .error error =>
          let (state, retired) := failAll (← get) error
          publish retired
          set state
          return .error error
        | .ok state =>
          set state
          return .ok ()
  mux.sendReady.notifyAll
  pure outcome

/-- Read frames until the connection ends. A read or protocol failure ends the connection for
every active stream and wakes its handle; the reader then stops. -/
private partial def readLoop (mux : Multiplexer) : IO Unit := do
  match ← readFrame mux.carrier Codec.defaultMaxFrameSize with
  | .error error => do
    let failure := StreamError.ofExchangeError error
    mux.state.atomically do
      let (state, retired) := failAll (← get) failure
      publish retired
      set state
    mux.sendReady.notifyAll
  | .ok frame =>
    match ← dispatch mux frame with
    | .error _ => pure ()
    | .ok () => readLoop mux

/-- The peer's current `MAX_CONCURRENT_STREAMS`, or `none` when its SETTINGS has named no limit.
A later SETTINGS that names the parameter replaces it and one that omits it leaves it in force,
so a caller that pools streams reads the value each time it decides whether to submit. -/
def maxConcurrentStreams? (mux : Multiplexer) : IO (Option Nat) :=
  mux.state.atomically do
    let state ← get
    pure state.serverMaxConcurrentStreams

/-- The reader task's boundary: a carrier read that throws rather than returning its typed failure
still ends the connection, so every waiting handle receives a terminal outcome instead of waiting
forever. Write exceptions are converted at their call sites; this conversion is the reader task's
top-level handler for the remaining carrier operation, and the typed read failure keeps its exact
cause. -/
private def readLoopGuarded (mux : Multiplexer) : IO Unit := do
  try
    readLoop mux
  catch error => do
    let detail := toString error
    let failure : StreamError := .transport (.readFailed detail)
    mux.state.atomically do
      let (state, retired) := failAll (← get) failure
      publish retired
      set state
    mux.sendReady.notifyAll

/-- Deliver a terminal signal to one stream. An active stream publishes `outcome` to
`completion` and serializes one RST_STREAM carrying its identifier while the state lock is held;
a queued stream is removed from the queue and publishes `outcome` without writing any frame,
because no request octet reached the wire. Either removal can free capacity, so queued
submissions are admitted in the same critical section. A stream that already reached an outcome
is unchanged. A returned or thrown write failure ends the connection for every stream without an
outcome, including this one, and is reported as this stream's typed transport write failure.
Every waiting sender is woken so it observes the connection, queue, or routing change. -/
private def terminateStream (mux : Multiplexer) (streamId : UInt32)
    (completion : Completion) (outcome : StreamError) :
    IO (Except StreamError Unit) := do
  let result ← mux.state.atomically do
    let state ← get
    match findReading? state.streams streamId with
    | none =>
      if state.queued.any fun pending => pending.streamId == streamId then
        -- The request is still waiting for capacity: retire it before any wire write.
        completion.deliver (.error outcome)
        let current ← get
        set { current with
                queued := current.queued.filter fun pending =>
                  pending.streamId != streamId }
        return .ok ()
      else
        -- A routing exists only while its stream is active, and it is removed in the same
        -- critical section that publishes its outcome, so no routing and no queue entry means
        -- this signal is a no-op.
        return .ok ()
    | some _ =>
      let frame : Codec.Frame := ⟨.rstStream, Codec.Flags.none, streamId, cancelPayload⟩
      match Codec.encode frame Codec.defaultMaxFrameSize with
      | .error error =>
        let detail :=
          s!"the multiplexer could not frame its own reset: {reprStr error}"
        let (state, retired) := failAll (← get) (.unsupportedRequest detail)
        publish retired
        set state
        return .error (.unsupportedRequest detail)
      | .ok bytes =>
        match ← writeCarrier mux bytes with
        | .error error =>
          let (state, retired) := failAll (← get) (.transport error)
          publish retired
          set state
          return .error (.transport error)
        | .ok () =>
          -- Publish this stream's outcome, then remove its routing, in one critical section.
          completion.deliver (.error outcome)
          let current ← get
          let reduced :=
            { current with streams := removeReading current.streams streamId }
          match ← admitQueued mux reduced with
          | .error error =>
            let (state, retired) := failAll (← get) error
            publish retired
            set state
            return .error error
          | .ok state =>
            set state
            return .ok ()
  mux.sendReady.notifyAll
  pure result

/-- Cancel one handle: terminate its stream with the caller's terminal outcome. -/
private def signal (handle : StreamHandle) (outcome : StreamError) :
    IO (Except StreamError Unit) :=
  terminateStream handle.mux handle.streamId handle.completion outcome

/-- Open a multiplexer over an already-established connection: send the client connection preface
and SETTINGS, read and acknowledge the server's initial SETTINGS, then start the single reader.
No request can be submitted before the handshake completes, so the reader starts on a connection
whose server SETTINGS is already known. -/
def new (carrier : Carrier) : IO (Except ExchangeError Multiplexer) := do
  match ← sendPreface carrier with
  | .error error => pure (.error error)
  | .ok () =>
    match ← readInitialSettings carrier with
    | .error error => pure (.error error)
    | .ok server =>
      let state ← Std.Mutex.new
        ({ serverMaxFrameSize := server.maxFrameSize
           serverInitialWindowSize := server.initialWindowSize
           serverMaxConcurrentStreams := server.maxConcurrentStreams } : MultiplexerState)
      let sendReady ← Std.Condvar.new
      let mux : Multiplexer := { carrier, state, sendReady }
      let _ ← IO.asTask (readLoopGuarded mux)
      pure (.ok mux)

/-- Frame one request DATA payload. The caller holds the state lock, so this write is serialized
against every other frame the connection emits. -/
private def writeDataFrame (mux : Multiplexer) (streamId : UInt32) (payload : ByteArray)
    (endStream : Bool) (maxFrameSize : Nat) : IO (Except StreamError Unit) := do
  let frame : Codec.Frame :=
    { frameType := .data
      flags := if endStream then Codec.Flags.endStream else Codec.Flags.none
      streamId
      payload }
  match Codec.encode frame maxFrameSize with
  | .error error =>
    pure (.error (.unsupportedRequest
      s!"the multiplexer could not frame its own DATA: {reprStr error}"))
  | .ok bytes =>
    match ← writeCarrier mux bytes with
    | .error error => pure (.error (.transport error))
    | .ok () => pure (.ok ())

/-- End this stream locally with `outcome`: publish the outcome and serialize one RST_STREAM with
the CANCEL code unless the stream already reached a terminal outcome. -/
private def abortUpload (mux : Multiplexer) (handle : StreamHandle)
    (outcome : StreamError) : IO Unit := do
  let _ ← terminateStream mux handle.streamId handle.completion outcome
  pure ()

/-- Send `body` on `handle`'s stream as DATA frames, one frame per critical section, never more
than the connection window, the stream window, and the peer's frame-size limit allow. A sender
that finds no credit waits on the connection's `sendReady` condition, which releases the state
lock, so the reader keeps dispatching `WINDOW_UPDATE` and SETTINGS. Returns `true` while the
stream is still active and `false` once the connection ended, the stream was retired, or a write
failed (in which case the failure is already published). -/
private def sendBodyFrom (mux : Multiplexer) (handle : StreamHandle)
    (body : ByteArray) (endStream : Bool) (offset : Nat) : IO Bool := do
  let mut offset := offset
  let mut active : Bool := decide (offset < body.size)
  while active do
    let (next?, failed) ← mux.state.atomically do
      let state ← get
      if state.closed then
        return ((none : Option Nat), false)
      else
        match findReading? state.streams handle.streamId with
        | none => return ((none : Option Nat), false)
        | some reading =>
          let available := sendCredit state reading
          if available <= 0 then
            -- The condition releases the state lock while this sender waits; the reader can
            -- then record the update that supplies the credit.
            Std.Condvar.wait mux.sendReady mux.state.mutex
            return (some offset, false)
          else
            let chunk := min (body.size - offset) (Int.toNat available)
            let last := offset + chunk == body.size
            let payload := body.extract offset (offset + chunk)
            match ← writeDataFrame mux handle.streamId payload (endStream && last)
                state.serverMaxFrameSize with
            | .error error =>
              let (state, retired) := failAll (← get) error
              publish retired
              set state
              return ((none : Option Nat), true)
            | .ok () =>
              set { state with
                      connectionSendWindow :=
                        state.connectionSendWindow - Int.ofNat chunk
                      streams := updateReading state.streams handle.streamId
                        fun current =>
                          { current with
                              sendWindow := current.sendWindow - Int.ofNat chunk } }
              return (some (offset + chunk), false)
    -- The failure transition above closed the connection and published every handle's outcome.
    -- Wake senders parked on zero credit after the transition is installed so each one rechecks
    -- the closed connection and returns instead of waiting for credit that will never arrive.
    if failed then
      mux.sendReady.notifyAll
    else
      pure ()
    match next? with
    | some next =>
      offset := next
      active := offset < body.size
    | none => active := false
  pure (offset >= body.size)

/-- Send a whole body piece, ending the stream with it when `endStream` is set. An empty body
with `endStream` set still emits the empty DATA frame that ends the request. -/
private def sendBody (mux : Multiplexer) (handle : StreamHandle) (body : ByteArray)
    (endStream : Bool) : IO Bool := do
  if body.isEmpty then
    if endStream then do
      let (sent, failed) ← mux.state.atomically do
        let state ← get
        if state.closed then
          return (false, false)
        else
          match findReading? state.streams handle.streamId with
          | none => return (false, false)
          | some _ =>
            match ← writeDataFrame mux handle.streamId ByteArray.empty true
                state.serverMaxFrameSize with
            | .error error =>
              let (state, retired) := failAll (← get) error
              publish retired
              set state
              return (false, true)
            | .ok () => return (true, false)
      -- The failure transition closed the connection and published every handle's outcome. Wake
      -- senders parked on zero credit after it is installed so each rechecks the closed
      -- connection and returns instead of waiting for credit that will never arrive.
      if failed then
        mux.sendReady.notifyAll
      else
        pure ()
      pure sent
    else
      pure true
  else
    sendBodyFrom mux handle body endStream 0

/-- The mismatch between a body source's declared length and the octets actually pulled, if any. -/
private def declaredLengthFailure? (declared : Option Nat) (sent : Nat) :
    Option String :=
  match declared with
  | some length =>
    if sent == length then none
    else some s!"the request body source produced {sent} octets, not its declared {length}"
  | none => none

/-- Pull a body source outside the state lock and send each non-empty piece. A lookahead piece
lets the last non-empty DATA frame carry `END_STREAM`, so no trailing empty frame is emitted for
a non-empty source. A source failure or a declared-length mismatch ends this stream with a typed
outcome and a reset. -/
private partial def sendSource (mux : Multiplexer) (handle : StreamHandle)
    (reader : Http.BodyReader) (declared : Option Nat) (sent : Nat)
    (observation : Http.BodyRead) : IO Unit := do
  match observation with
  | .error detail =>
    abortUpload mux handle
      (.unsupportedRequest s!"the request body source failed: {detail}")
  | .end =>
    match declaredLengthFailure? declared sent with
    | some detail => abortUpload mux handle (.unsupportedRequest detail)
    | none => do
      let _ ← sendBody mux handle ByteArray.empty true
      pure ()
  | .piece bytes =>
    if bytes.isEmpty then
      sendSource mux handle reader declared sent (← reader.next)
    else
      match ← reader.next with
      | .error detail =>
        abortUpload mux handle
          (.unsupportedRequest s!"the request body source failed: {detail}")
      | .end =>
        match declaredLengthFailure? declared (sent + bytes.size) with
        | some detail => abortUpload mux handle (.unsupportedRequest detail)
        | none => do
          let _ ← sendBody mux handle bytes true
          pure ()
      | .piece next =>
        if ← sendBody mux handle bytes false then
          sendSource mux handle reader declared (sent + bytes.size) (.piece next)
        else
          pure ()

/-- Wait until `handle`'s request is admitted, or report that it will never be admitted.
A submission whose HEADERS wait for the peer's concurrent-stream capacity is still in the
connection's queue; its body task parks on the connection's condition variable there, so no
body octet and no body-source pull precedes the HEADERS write. A stream retired before admission,
and a closed connection, both answer `false`. -/
private partial def waitForAdmission (mux : Multiplexer) (handle : StreamHandle) : IO Bool := do
  let step ← mux.state.atomically do
    let state ← get
    if state.closed then
      return (some false)
    else
      match findReading? state.streams handle.streamId with
      | some _ => return (some true)
      | none =>
        if state.queued.any fun pending => pending.streamId == handle.streamId then
          Std.Condvar.wait mux.sendReady mux.state.mutex
          return (none : Option Bool)
        else
          return (some false)
  match step with
  | some active => pure active
  | none => waitForAdmission mux handle

/-- Send a request's body, opening a fresh cursor when the request carries a source. The task
waits for the stream's HEADERS admission first, so a queued request starts no body work before
its stream reaches the wire. -/
private def bodySender (mux : Multiplexer) (handle : StreamHandle)
    (request : Http.Request) : IO Unit := do
  if ← waitForAdmission mux handle then
    match request.bodySource with
    | some source =>
      let reader ← source.openReader
      sendSource mux handle reader source.length 0 (← reader.next)
    | none =>
      let _ ← sendBody mux handle request.body true
      pure ()
  else
    pure ()

/-- The body sender task's boundary: an exception from the caller's source still ends this stream
with a typed outcome instead of leaving its handle waiting forever. -/
private def bodySenderGuarded (mux : Multiplexer) (handle : StreamHandle)
    (request : Http.Request) : IO Unit := do
  try
    bodySender mux handle request
  catch error =>
    abortUpload mux handle
      (.unsupportedRequest s!"the request body sender failed: {toString error}")

/-- Submit one request on `mux` and return its `StreamHandle`. The request HEADERS frame is
written in the same critical section that allocates the next odd stream identifier, so the
identifiers appear on the wire in increasing order. A request with no body ends its stream in the
HEADERS frame; a request carrying whole-body bytes or a body source opens its stream and then
sends the body as flow-controlled DATA from a separate task. A request that carries both body
forms is refused with `ExchangeError.unsupportedRequest` before anything is allocated or written.
A closed connection refuses the request with `ExchangeError.transport .closed`, and an exhausted
identifier space or an oversized header block is refused with
`ExchangeError.unsupportedRequest`. A carrier write that throws is reported as
`ExchangeError.transport (.writeFailed detail)`, and the connection is closed for every handle
already open. -/
def submit (mux : Multiplexer) (request : Http.Request) :
    IO (Except ExchangeError StreamHandle) := do
  match request.bodyConflict? with
  | some detail => pure (.error (.unsupportedRequest detail))
  | none =>
    match validateRequestTarget request with
    | .error error => pure (.error error)
    | .ok () =>
      let hasBody := request.bodySource.isSome || !request.body.isEmpty
      let block :=
        (Codec.Hpack.encodeHeaderList (requestFields request)
          Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
      let completion ← Completion.new
      let submitted : Except ExchangeError StreamHandle × Bool ← mux.state.atomically do
        let state ← get
        if state.closed then
          return (.error (.transport .closed), false)
        else if state.nextStreamId > Codec.maxStreamId.toNat then
          return (.error (.unsupportedRequest
            "the connection has no unused client stream identifiers left"), false)
        else if block.size > state.serverMaxFrameSize then
          let detail :=
            s!"the request header block is {block.size} octets, above the server's "
              ++ s!"{state.serverMaxFrameSize}-octet frame limit"
          return (.error (.unsupportedRequest detail), false)
        else
          -- Allocate the identifier in submission order and enqueue the request. Admission
          -- writes the HEADERS immediately when capacity exists and otherwise waits for a
          -- stream to end or a SETTINGS to raise the peer's limit, so the queue's wire order is
          -- its submission order.
          let id := UInt32.ofNat state.nextStreamId
          let pending : PendingSubmit :=
            { streamId := id, block, endStream := !hasBody, completion }
          let queued :=
            { state with
                nextStreamId := state.nextStreamId + 2
                queued := state.queued.push pending }
          match ← admitQueued mux queued with
          | .error error =>
            let (state, retired) := failAll queued error
            publish retired
            set state
            return (.error error.toExchangeError, true)
          | .ok state =>
            set state
            return (.ok { streamId := id, completion, mux }, false)
      -- The failure transition closed the connection and published every handle's outcome. Wake
      -- senders parked on zero credit after it is installed so each rechecks the closed
      -- connection and returns instead of waiting for credit that will never arrive.
      if submitted.2 then
        mux.sendReady.notifyAll
      else
        pure ()
      match submitted.1 with
      | .error error => pure (.error error)
      | .ok handle =>
        if hasBody then
          let _ ← IO.asTask (bodySenderGuarded mux handle request)
        pure (.ok handle)

end Multiplexer

namespace StreamHandle

/-- Wait for this handle's single terminal outcome. The handle waits on its own completion cell
and is woken when its stream completes, is reset by the peer, is cancelled or reaches its
deadline, or the connection fails. Another stream's outcome never satisfies this wait; a completed
response carries that stream's own status, headers, body and trailers. The cell belongs to the
handle, so the outcome stays readable after the connection removes the stream's routing. -/
def await (handle : StreamHandle) : IO (Except StreamError Result) :=
  handle.completion.outcome.atomicallyOnce handle.completion.ready
    (do
      let cell ← get
      pure cell.isSome)
    (do
      let cell ← get
      match cell with
      | some outcome => pure outcome
      | none => pure (.error (.transport .closed)))

/-- Cancel this handle: publish `StreamError.cancelled` as its outcome and serialize one
RST_STREAM carrying its stream identifier. The connection and every other handle are unaffected.
Frames the peer sent before it observed the reset are discarded, and a late header block still
updates the connection-wide HPACK table so another stream's block can reference it. A handle that
already has a terminal outcome is left unchanged and no frame is written. -/
def cancel (handle : StreamHandle) : IO (Except StreamError Unit) :=
  Multiplexer.signal handle .cancelled

/-- Deliver the caller's deadline signal to this handle: record `StreamError.deadline` as its
outcome and serialize one RST_STREAM carrying its stream identifier, exactly as `cancel` does.
The signal is terminal only for this handle and changes no other outcome. It is not a timer and
does not interrupt a `Carrier.read` that is already blocked: that read returns when the caller's
carrier returns. -/
def deadline (handle : StreamHandle) : IO (Except StreamError Unit) :=
  Multiplexer.signal handle .deadline

end StreamHandle

end Http.H2

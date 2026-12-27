/-
  The HTTP/2 driver: reading, writing and the task topology for the HTTP/2 routes.

  The caller's `Carrier`, declared here with its two byte-level effects, is the boundary the
  caller supplies: two effects over a connection it already owns and has already established —
  write these octets, and read at most this many octets. Nothing here opens a socket, negotiates
  TLS or ALPN, or owns a runtime, so the same driver carries an h2c connection and an `https`
  connection whose `h2` protocol the caller negotiated. The request's `:scheme` is the request
  URL's scheme, unchanged; this module never infers a transport choice from it.

  `Carrier.read` returns at most the requested count. Returning fewer octets is ordinary, and a
  carrier that has received more from its transport keeps the remainder for the next call. An
  empty array before the exchange has reached its end is a closed connection, which the exchange
  reports as `TransportError.closed`; the carrier owns the connection's lifetime, so a caller
  closes it after the driver returns either outcome.

  The client sends the 24-octet connection preface followed by its SETTINGS, and nothing else,
  before it reads the server's SETTINGS. Its default SETTINGS carries only `ENABLE_PUSH: 0`,
  because this client cannot accept a pushed stream and because RFC 9113 §6.5.2 lets a client
  forbid push. `Multiplexer.newWithConfig` accepts `ReceiveWindowSettings`: when configured it
  appends `SETTINGS_INITIAL_WINDOW_SIZE` and writes a stream-0 `WINDOW_UPDATE` raising the
  connection receive window, in that order after the preface; `Multiplexer.new` and the one-shot
  route keep the default preface and SETTINGS byte-identical. Every server SETTINGS
  acknowledgement is written; a later SETTINGS frame is acknowledged too. The server's initial
  `SETTINGS_MAX_FRAME_SIZE` bounds what the client may send and governs request HEADERS and DATA
  framing; a received frame is checked against the client's own advertised limit, the protocol
  default of 16,384 octets, because that is the value the client's SETTINGS leaves in force.

  `exchange` drives the pure one-shot machine in `Http.H2.Stream`: it reads a frame, applies
  `step`, writes any control frames the step returns, and stops at `END_STREAM` or the frame
  bound.

  The multiplexer driver owns one reader task and one serialized writer over the pure connection
  core in `Http.H2.Multiplexer`. The reader is a single task that reads frames in wire order,
  feeds them to `step`, performs the returned actions, and routes each stream's outcome to the
  completion cell keyed by its stream identifier. A step's published outcomes are delivered to
  their completion cells before the next state is installed, and each completion cell receives at
  most one terminal outcome. Writes happen under the state lock, so request HEADERS, RST_STREAM
  and control frames are serialized and never interleave on the wire. Each handle owns one
  completion cell: `await` reads that cell directly and keeps working after the connection
  removes the stream's routing. A source-backed body task parks on the connection's condition
  variable until its stream is admitted, pulls the source outside the state lock with one
  lookahead piece to label the last piece, and feeds each piece as an event; the pure core owns
  all flow control, framing, credit choice, END_STREAM placement and declared-length accounting.
  After every processed event the driver notifies the condition variable. On a step or action
  failure it applies `failAll`, publishes every failed token's outcome before installing the
  closed state, writes nothing further, and stops the reader. The deadline signal is a value the
  caller delivers to one handle; it is not a timer and does not interrupt an already-blocked
  `Carrier.read`.
-/
import Std.Sync.Mutex
import Http.H2.Connection
import Http.H2.Exchange
import Http.H2.Stream
import Http.H2.Multiplexer

namespace Http.H2

/-- The caller's byte carrier: an already-established connection this driver may use, and
nothing else. `write` must write every octet of its argument or report `writeFailed`. `read n`
returns at most `n` octets; fewer is ordinary, and the next call continues where it stopped. An
empty result means the connection closed. -/
structure Carrier where
  /-- Write every octet of `bytes`, or report why not. -/
  write : ByteArray → IO (Except TransportError Unit)
  /-- Read at most `count` octets, or report why not. -/
  read : Nat → IO (Except TransportError ByteArray)

/-- Write every octet, mapping the carrier's typed failure. -/
def sendBytes (carrier : Carrier) (bytes : ByteArray) :
    IO (Except ExchangeError Unit) := do
  match ← carrier.write bytes with
  | .error error => pure (.error (.transport error))
  | .ok () => pure (.ok ())

/-- Read exactly `count` octets. A short read is ordinary and is continued; an empty read before
the count is reached is a closed connection. A carrier that returns more than it was asked for
is refused rather than silently truncated, because its contract is then not the one this
exchange relies on. -/
def readExact (carrier : Carrier) (count : Nat) :
    IO (Except ExchangeError ByteArray) := do
  let rec go (chunks : Array ByteArray) (remaining : Nat) :
      IO (Except ExchangeError ByteArray) :=
    if remaining == 0 then
      pure (.ok (concatByteArrays chunks))
    else do
      match ← carrier.read remaining with
      | .error error => pure (.error (.transport error))
      | .ok chunk =>
        if _hzero : chunk.size = 0 then
          pure (.error (.transport .closed))
        else if _hover : chunk.size > remaining then
          pure (.error (.transport (.readFailed
            s!"the carrier returned {chunk.size} octets for a {remaining}-octet read")))
        else
          go (chunks.push chunk) (remaining - chunk.size)
  termination_by remaining
  decreasing_by omega
  go #[] count

/-- Read the nine header octets, then the payload the header announces, and validate the frame
against `maxFrameSize` before its payload is consumed. -/
def readFrame (carrier : Carrier) (maxFrameSize : Nat) :
    IO (Except ExchangeError Codec.Frame) := do
  match ← readExact carrier 9 with
  | .error error => pure (.error error)
  | .ok headerBytes =>
    match Codec.decodeHeader headerBytes with
    | .error error => pure (.error (.protocol (.malformedFrame error)))
    | .ok header =>
      if header.length > maxFrameSize then
        pure (.error (.protocol
          (.malformedFrame (.frameTooLarge header.length maxFrameSize))))
      else
        match ← readExact carrier header.length with
        | .error error => pure (.error error)
        | .ok payload =>
          let frame : Codec.Frame :=
            ⟨header.frameType, header.flags, header.streamId, payload⟩
          match validateFrame frame with
          | .error error => pure (.error (.protocol error))
          | .ok () => pure (.ok frame)

/-- Encode one frame at the given maximum payload size and write it. A frame this exchange
cannot construct is reported as an unsupported request: every such frame is built from the
caller's request header block, whose size is checked before this call. -/
def sendFrame (carrier : Carrier) (frame : Codec.Frame) (maxFrameSize : Nat) :
    IO (Except ExchangeError Unit) := do
  match Codec.encode frame maxFrameSize with
  | .error error => pure (.error (.unsupportedRequest
      s!"the exchange could not frame its own bytes: {reprStr error}"))
  | .ok bytes => sendBytes carrier bytes

/-- Write the connection preface and the client SETTINGS frame. -/
def sendPreface (carrier : Carrier) : IO (Except ExchangeError Unit) := do
  match Codec.Settings.frame clientSettings with
  | .error error => pure (.error (.protocol (.malformedSettings error)))
  | .ok settingsFrame =>
    match Codec.encode settingsFrame with
    | .error error => pure (.error (.protocol (.malformedFrame error)))
    | .ok settingsBytes =>
      sendBytes carrier (connectionPreface ++ settingsBytes)

/-- Read the server's connection preface, which must be a SETTINGS frame that is not an
acknowledgement, and acknowledge it. A SETTINGS acknowledgement in that position is refused:
the server's own SETTINGS must be its first frame. -/
def readInitialSettings (carrier : Carrier) :
    IO (Except ExchangeError ServerSettings) := do
  match ← readFrame carrier Codec.defaultMaxFrameSize with
  | .error error => pure (.error error)
  | .ok frame =>
    if frame.frameType == .goAway then
      pure (.error (.protocol (goAwayRefusal frame)))
    else if frame.frameType != .settings then
      pure (.error (.protocol (.unexpectedFrame frame.frameType frame.streamId)))
    else if Codec.Flags.has frame.flags Codec.Flags.ack then
      pure (.error (.protocol .unexpectedSettingsAck))
    else
      match Codec.Settings.decode frame with
      | .error error => pure (.error (.protocol (.malformedSettings error)))
      | .ok settings =>
        match forbiddenSetting? settings with
        | some error => pure (.error (.protocol error))
        | none =>
          match ← sendFrame carrier Codec.Settings.ackFrame Codec.defaultMaxFrameSize with
          | .error error => pure (.error error)
          | .ok () =>
            pure (.ok
              { maxFrameSize := maxFrameSizeOf settings
                initialWindowSize := initialWindowSizeOf settings
                maxConcurrentStreams := maxConcurrentStreamsOf settings })

/-- Read frames until stream 1 ends, then assemble the result. The bound is structural: every
ignorable frame spends one unit, so a peer that sends only ignorable frames is refused instead
of being read forever. -/
private def readResponse (carrier : Carrier) :
    IO (Except ExchangeError Result) := do
  let rec go (state : Reading) (fuel : Nat) : IO (Except ExchangeError Result) := do
    if state.complete then
      match state.head with
      | some (status, headers) =>
        pure (.ok {
          status
          headers
          body := concatByteArrays state.body
          trailers := state.trailers })
      | none => pure (.error (.protocol .missingStatus))
    else if _hfuel : fuel = 0 then
      pure (.error (.protocol (.tooManyFrames maxFramesPerExchange)))
    else
      match ← readFrame carrier Codec.defaultMaxFrameSize with
      | .error error => pure (.error error)
      | .ok frame =>
        match step state frame with
        | .error error => pure (.error error)
        | .ok (next, outbound) =>
          let rec writeOutbound (frames : List Codec.Frame) :
              IO (Except ExchangeError Unit) := do
            match frames with
            | [] => pure (.ok ())
            | control :: rest =>
              match ← sendFrame carrier control Codec.defaultMaxFrameSize with
              | .error error => pure (.error error)
              | .ok () => writeOutbound rest
          match ← writeOutbound outbound.toList with
          | .error error => pure (.error error)
          | .ok () => go next (fuel - 1)
  termination_by fuel
  decreasing_by omega
  go {} maxFramesPerExchange

/-- Send one request over stream 1 of the caller's connection and read its response.

The wire sequence is: the client preface and client SETTINGS; the server's SETTINGS, which is
acknowledged; the request HEADERS with `END_HEADERS` and `END_STREAM`; then the response frames.
A local preflight validation refusal happens before any setup write. A request header block
larger than the server's advertised frame limit is refused after the preface and client SETTINGS
have been sent and the server's initial SETTINGS has been acknowledged; no further bytes are
written after that refusal. The carrier stays the caller's: this function neither closes it nor
sends a GOAWAY or RST_STREAM; a peer's GOAWAY or RST_STREAM is reported as a typed error. -/
def exchange (carrier : Carrier) (request : Http.Request) :
    IO (Except ExchangeError Result) := do
  match validateRequest request with
  | .error error => pure (.error error)
  | .ok () =>
    let block :=
      (Codec.Hpack.encodeHeaderList (requestFields request)
        Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
    match ← sendPreface carrier with
    | .error error => pure (.error error)
    | .ok () =>
      match ← readInitialSettings carrier with
      | .error error => pure (.error error)
      | .ok server =>
        if block.size > server.maxFrameSize then
          let detail :=
            s!"the request header block is {block.size} octets, above the server's "
              ++ s!"{server.maxFrameSize}-octet frame limit"
          pure (.error (.unsupportedRequest detail))
        else
          let headers : Codec.Frame :=
            ⟨.headers,
              Codec.Flags.union Codec.Flags.endStream Codec.Flags.endHeaders,
              streamId, block⟩
          match ← sendFrame carrier headers server.maxFrameSize with
          | .error error => pure (.error error)
          | .ok () => readResponse carrier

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

/-- Connection-owned coordination for HTTP/2 streams over one caller-provided `Carrier`. Its
fields are private: the reader, the serialized writer and the body tasks are the only ways the
connection's state changes, and a caller observes it through `StreamHandle` outcomes. -/
structure Multiplexer where
  private mk ::
  /-- The caller's already-established connection. -/
  private carrier : Carrier
  /-- The pure connection state, guarded by one mutex. -/
  private state : Std.Mutex Multiplexer.State
  /-- Woken when send credit, a stream's routing, or the connection's open state changes, so a
  parked body sender or admission waiter rechecks the state it waits on. -/
  private sendReady : Std.Condvar
  /-- The completion cell of every stream that has not yet had its outcome published, keyed by
  its client stream identifier token. Accessed only while holding the state mutex. -/
  private completions : IO.Ref (Array (UInt32 × Completion))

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

/-- Write `bytes` on the connection's carrier. A carrier that throws is reported as the typed
write failure carrying the thrown exception's text; a returned typed failure is preserved. -/
private def writeCarrier (mux : Multiplexer) (bytes : ByteArray) :
    IO (Except TransportError Unit) := do
  try
    mux.carrier.write bytes
  catch error =>
    pure (.error (.writeFailed (toString error)))

/-- Encode one frame at the connection's server-advertised frame-size limit and write it. -/
private def encodeWriteFrame (mux : Multiplexer) (maxFrameSize : Nat)
    (frame : Codec.Frame) : IO (Except StreamError Unit) := do
  match Codec.encode frame maxFrameSize with
  | .error error =>
    let failure : StreamError :=
      match frame.frameType with
      | .headers =>
        .unsupportedRequest
          s!"the multiplexer could not frame its own header block: {reprStr error}"
      | .data =>
        .unsupportedRequest
          s!"the multiplexer could not frame its own DATA: {reprStr error}"
      | .rstStream =>
        .unsupportedRequest
          s!"the multiplexer could not frame its own reset: {reprStr error}"
      | _ => .protocol (.malformedFrame error)
    pure (.error failure)
  | .ok bytes =>
    match ← writeCarrier mux bytes with
    | .error error => pure (.error (.transport error))
    | .ok () => pure (.ok ())

/-- Register `completion` as the handle cell for stream identifier `id`. The caller holds the
state mutex. -/
private def addCompletion (mux : Multiplexer) (id : UInt32)
    (completion : Completion) : IO Unit := do
  mux.completions.modify fun table => table.push (id, completion)

/-- Take and remove the completion cell for `id`, so a token's outcome is delivered at most once.
The caller holds the state mutex. -/
private def takeCompletion (mux : Multiplexer) (id : UInt32) :
    IO (Option Completion) := do
  let table ← mux.completions.get
  match table.findSome? fun entry => if entry.1 == id then some entry.2 else none with
  | none => pure none
  | some completion =>
    mux.completions.modify fun table => table.filter fun entry => entry.1 != id
    pure (some completion)

/-- Deliver one published terminal outcome to the completion cell keyed by its stream token.
The caller holds the state mutex. -/
private def deliverToken (mux : Multiplexer) (id : UInt32)
    (outcome : Except StreamError Result) : IO Unit := do
  match ← takeCompletion mux id with
  | some completion => completion.deliver outcome
  | none => pure ()

/-- Deliver every published outcome for a connection-level failure. The caller holds the state
mutex. -/
private def publishTokens (mux : Multiplexer)
    (tokens : Array (UInt32 × Except StreamError Result)) : IO Unit := do
  for entry in tokens do
    deliverToken mux entry.1 entry.2

/-- Perform the actions of one step in order: deliver each published outcome and write each
frame. On the first write failure, no further action is performed. -/
private def runActions (mux : Multiplexer) (maxFrameSize : Nat)
    (actions : Array Action) : IO (Except StreamError Unit) := do
  let mut failure : Option StreamError := none
  for action in actions do
    if failure.isNone then
      match action with
      | .publish streamId outcome => deliverToken mux streamId outcome
      | .writeFrame frame =>
        match ← encodeWriteFrame mux maxFrameSize frame with
        | .error error => failure := some error
        | .ok () => pure ()
  match failure with
  | some error => pure (.error error)
  | none => pure (.ok ())

/-- Feed one event to the pure core under the state mutex, perform its actions in order, and
install the next state. Outcomes published by the step are delivered before the state is
installed. A step error or an action write failure applies `failAll`, publishes every failed
token's outcome before installing the closed state, and returns the typed failure. The
condition variable is notified after every processed event. -/
private def applyEvent (mux : Multiplexer) (event : Event) :
    IO (Except StreamError Unit) := do
  let outcome ← mux.state.atomically do
    let old ← get
    match step old event with
    | .error error =>
      let (failed, tokens) := failAll old error
      publishTokens mux tokens
      set failed
      return .error error
    | .ok (next, actions) =>
      match ← runActions mux (State.maxFrameSize next) actions with
      | .error error =>
        let (failed, tokens) := failAll old error
        publishTokens mux tokens
        set failed
        return .error error
      | .ok () =>
        set next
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
      let state ← get
      let (failed, tokens) := failAll state failure
      publishTokens mux tokens
      set failed
    mux.sendReady.notifyAll
  | .ok frame =>
    match ← applyEvent mux (Event.frame frame) with
    | .error _ => pure ()
    | .ok () => readLoop mux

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
      let state ← get
      let (failed, tokens) := failAll state failure
      publishTokens mux tokens
      set failed
    mux.sendReady.notifyAll

/-- The peer's current `MAX_CONCURRENT_STREAMS`, or `none` when its SETTINGS has named no limit.
A later SETTINGS that names the parameter replaces it and one that omits it leaves it in force,
so a caller that pools streams reads the value each time it decides whether to submit. -/
def maxConcurrentStreams? (mux : Multiplexer) : IO (Option Nat) :=
  mux.state.atomically do
    let state ← get
    pure (State.maxConcurrentStreams? state)

/-- Wait until `handle`'s request is admitted, or report that it will never be admitted.
A submission whose HEADERS wait for the peer's concurrent-stream capacity is still in the
connection's queue; its body task parks on the connection's condition variable there, so no
body octet and no body-source pull precedes the HEADERS write. A stream retired before admission,
and a closed connection, both answer `false`. -/
private partial def waitForAdmission (mux : Multiplexer) (handle : StreamHandle) : IO Bool := do
  let result ← mux.state.atomically do
    let state ← get
    if State.isClosed state then
      return (some false)
    else if State.streamActive state handle.streamId then
      return (some true)
    else if State.streamQueued state handle.streamId then
      Std.Condvar.wait mux.sendReady mux.state.mutex
      return (none : Option Bool)
    else
      return (some false)
  match result with
  | some active => pure active
  | none => waitForAdmission mux handle

/-- Feed one body event and report whether the stream is still active and the connection still
open afterwards, so the body task stops as soon as the stream or connection ends. -/
private def feedBodyEvent (mux : Multiplexer) (id : UInt32) (event : Event) : IO Bool := do
  match ← applyEvent mux event with
  | .error _ => pure false
  | .ok () =>
    mux.state.atomically do
      let state ← get
      pure (!State.isClosed state && State.streamActive state id)

/-- Pull a body source outside the state lock and feed each non-empty piece as one event. A
lookahead piece labels the source's last piece; a source failure, an exhausted source and a
declared-length mismatch all end the stream through the core's event transition. -/
private partial def sendSource (mux : Multiplexer) (handle : StreamHandle)
    (reader : Http.BodyReader) (observation : Http.BodyRead) : IO Unit := do
  match observation with
  | .error detail =>
    let _ ← applyEvent mux (Event.bodyFailed handle.streamId
      s!"the request body source failed: {detail}")
    pure ()
  | .end =>
    let _ ← applyEvent mux (Event.bodyEnd handle.streamId)
    pure ()
  | .piece bytes =>
    if bytes.isEmpty then
      sendSource mux handle reader (← reader.next)
    else
      match ← reader.next with
      | .error detail =>
        let _ ← applyEvent mux (Event.bodyFailed handle.streamId
          s!"the request body source failed: {detail}")
        pure ()
      | .end =>
        let _ ← applyEvent mux (Event.bodyChunk handle.streamId bytes true)
        pure ()
      | .piece next =>
        let active ← feedBodyEvent mux handle.streamId
          (Event.bodyChunk handle.streamId bytes false)
        if active then
          sendSource mux handle reader (.piece next)
        else
          pure ()

/-- Send a request's body source, opening a fresh cursor. The task waits for the stream's
HEADERS admission first, so a queued request starts no body work before its stream reaches the
wire. -/
private def bodySender (mux : Multiplexer) (handle : StreamHandle)
    (source : Http.BodySource) : IO Unit := do
  if ← waitForAdmission mux handle then
    let reader ← source.openReader
    sendSource mux handle reader (← reader.next)
  else
    pure ()

/-- The body sender task's boundary: an exception from the caller's source still ends this stream
with a typed outcome instead of leaving its handle waiting forever. -/
private def bodySenderGuarded (mux : Multiplexer) (handle : StreamHandle)
    (source : Http.BodySource) : IO Unit := do
  try
    bodySender mux handle source
  catch error =>
    let _ ← applyEvent mux (Event.bodyFailed handle.streamId
      s!"the request body sender failed: {toString error}")
    pure ()

/-- Encode the connection preface, the client SETTINGS for `receive`, and the optional stream-0
`WINDOW_UPDATE` that raises the connection receive window, in that order. -/
private def initialClientBytes (receive : ReceiveWindowSettings) :
    Except ExchangeError ByteArray := do
  let settingsFrame ←
    match Codec.Settings.frame (clientSettingsFor receive) with
    | .error error => throw (.protocol (.malformedSettings error))
    | .ok frame => pure frame
  let settingsBytes ←
    match Codec.encode settingsFrame with
    | .error error => throw (.protocol (.malformedFrame error))
    | .ok bytes => pure bytes
  match initialConnectionWindowUpdate? receive with
  | none => pure (connectionPreface ++ settingsBytes)
  | some frame =>
      match Codec.encode frame with
      | .error error => throw (.protocol (.malformedFrame error))
      | .ok bytes => pure (connectionPreface ++ settingsBytes ++ bytes)

/-- Open a multiplexer over an already-established connection with the client's receive-window
configuration: validate `receive` before any carrier write or read, send the client connection
preface, the SETTINGS for `clientSettingsFor receive`, and the optional stream-0 `WINDOW_UPDATE`
for `initialConnectionWindowUpdate? receive` in that order, read and acknowledge the server's
initial SETTINGS, then start the single reader seeded with `initialStateWith receive server`. An
invalid configuration is refused as `ExchangeError.unsupportedRequest` before any carrier
operation. No request can be submitted before the handshake completes, so the reader starts on a
connection whose server SETTINGS is already known. -/
def newWithConfig (receive : ReceiveWindowSettings) (carrier : Carrier) :
    IO (Except ExchangeError Multiplexer) := do
  match receive.validate with
  | .error detail =>
      pure (.error (.unsupportedRequest
        s!"invalid HTTP/2 receive window settings: {detail}"))
  | .ok () =>
    match initialClientBytes receive with
    | .error error => pure (.error error)
    | .ok bytes =>
      match ← sendBytes carrier bytes with
      | .error error => pure (.error error)
      | .ok () =>
        match ← readInitialSettings carrier with
        | .error error => pure (.error error)
        | .ok server =>
          let state ← Std.Mutex.new (initialStateWith receive server)
          let sendReady ← Std.Condvar.new
          let completions ← IO.mkRef (#[] : Array (UInt32 × Completion))
          let mux : Multiplexer := { carrier, state, sendReady, completions }
          let _ ← IO.asTask (readLoopGuarded mux)
          pure (.ok mux)

/-- Open a multiplexer over an already-established connection with the default receive-window
configuration: send the client connection preface and default SETTINGS, read and acknowledge the
server's initial SETTINGS, then start the single reader. The wire bytes and initial state are
identical to `newWithConfig defaultReceiveWindowSettings carrier`. -/
def new (carrier : Carrier) : IO (Except ExchangeError Multiplexer) :=
  newWithConfig defaultReceiveWindowSettings carrier

/-- Submit one request on `mux` and return its `StreamHandle`. The request HEADERS frame is
written in the same critical section that allocates the next odd stream identifier, so the
identifiers appear on the wire in increasing order. A request with no body ends its stream in the
HEADERS frame; a request carrying whole-body bytes or a body source opens its stream and then
sends the body as flow-controlled DATA. A request that carries both body forms is refused with
`ExchangeError.unsupportedRequest` before anything is allocated or written. A closed connection
refuses the request with `ExchangeError.transport .closed`, and an exhausted identifier space or
an oversized header block is refused with `ExchangeError.unsupportedRequest`. A carrier write
that throws is reported as `ExchangeError.transport (.writeFailed detail)`, and the connection is
closed for every handle already open. -/
def submit (mux : Multiplexer) (request : Http.Request) :
    IO (Except ExchangeError StreamHandle) := do
  match request.bodyConflict? with
  | some detail => pure (.error (.unsupportedRequest detail))
  | none =>
    match validateRequestTarget request with
    | .error error => pure (.error error)
    | .ok () =>
      let hasSource := request.bodySource.isSome
      let hasBody := hasSource || !request.body.isEmpty
      let block :=
        (Codec.Hpack.encodeHeaderList (requestFields request)
          Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
      let endStream := !hasBody
      let body := if hasSource then ByteArray.empty else request.body
      let declared :=
        match request.bodySource with
        | some source => source.length
        | none => none
      let completion ← Completion.new
      let submitted : Except ExchangeError StreamHandle × Bool ←
        mux.state.atomically do
          let old ← get
          match submitRefusal? old block with
          | some error => return (.error error, false)
          | none =>
            let id := UInt32.ofNat (State.nextClientStreamId old)
            addCompletion mux id completion
            let event := Event.submit block endStream body declared
            match step old event with
            | .error error =>
              let (failed, tokens) := failAll old error
              publishTokens mux tokens
              deliverToken mux id (.error error)
              set failed
              return (.error (error.toExchangeError), true)
            | .ok (next, actions) =>
              match ← runActions mux (State.maxFrameSize next) actions with
              | .error error =>
                let (failed, tokens) := failAll next error
                publishTokens mux tokens
                set failed
                return (.error (error.toExchangeError), true)
              | .ok () =>
                set next
                return (.ok { streamId := id, completion := completion, mux := mux }, false)
      if submitted.2 then
        mux.sendReady.notifyAll
      else
        pure ()
      match submitted.1 with
      | .error error => pure (.error error)
      | .ok handle =>
        match request.bodySource with
        | some source =>
          let _ ← IO.asTask (bodySenderGuarded mux handle source)
          pure (.ok handle)
        | none => pure (.ok handle)

/-- Deliver a terminal signal to one stream: emit one RST_STREAM carrying its identifier and
publish the signal's outcome for an active stream, or retire a queued stream before any wire
write. A stream that already reached an outcome is unchanged. A write failure ends the connection
for every stream without an outcome and is reported as this operation's typed failure. -/
private def signal (handle : StreamHandle) (outcome : StreamError) :
    IO (Except StreamError Unit) := do
  let event :=
    match outcome with
    | .deadline => Event.deadline handle.streamId
    | _ => Event.cancel handle.streamId
  applyEvent handle.mux event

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

/-
  The pure HTTP/3 client connection engine (RFC 9114 and RFC 9204 integration).

  `State` is the whole protocol state of one client connection as a value. `Event` is one input
  the adapter feeds it; `step` applies one event deterministically and returns the next state
  together with the ordered `Action`s the adapter performs; `failAll` is the connection-failure
  transition that ends every active request with one typed outcome. Nothing here opens a socket,
  reads a clock, allocates a lock, or imports a runtime or driver module.

  ## Stream identifiers

  The engine allocates client stream identifiers deterministically, matching the QUIC stream
  identifier order an adapter's driver opens streams in:

  * client-initiated bidirectional request streams are 0, 4, 8, ... (`nextBidi`, increased by
    four for each accepted submission);
  * client-initiated unidirectional streams are 2, 6, 10, ...; `start` opens the control stream
    on 2, the QPACK encoder stream on 6, and the QPACK decoder stream on 10 (`nextUni` then 14).

  The adapter opens the QUIC stream named by each `openUniStream`/`openBidiStream` action and
  writes the action's bytes on it; `openBidiStream` names the client bidirectional stream
  allocated to the submitted request. `Action.writeStream` carries `fin` so a HEADERS or final
  DATA frame ends the sender's side of the stream in the same write where the QUIC layer supports
  it. Flow control and write backpressure stay in the adapter: the core bounds each DATA frame
  payload by `Config.maxFrameSize`, and an adapter that cannot accept a whole write yet buffers it
  or defers the turn without changing the core state.

  ## Events and actions

  `Event.start` emits the three unidirectional stream opens and their stream-type bytes, with the
  client SETTINGS frame (QPACK_MAX_TABLE_CAPACITY, QPACK_BLOCKED_STREAMS, and
  MAX_FIELD_SECTION_SIZE when configured) on the control stream, and initializes the QPACK
  decoder with the local QPACK limits and field-section bound.

  Inbound data arrives as `Event.streamData` (and `streamFin`/`streamClosed` for an end with no
  bytes) keyed by stream identifier. A stream's identifier class (modulo four) decides its role:
  server-initiated unidirectional streams (3, 7, 11, ...) begin with a stream type varint
  buffered across chunks: 0x00 control, 0x02 QPACK encoder and 0x03 QPACK decoder are critical
  and each may appear once; 0x01 server push is refused with `H3_ID_ERROR` because this client
  never sends MAX_PUSH_ID; any other type is ignored for its whole life. Closing, resetting or
  STOP_SENDING a critical stream (local or peer control/QPACK) is `H3_CLOSED_CRITICAL_STREAM`,
  and a second stream of the same critical type is `H3_STREAM_CREATION_ERROR`. Frames are
  parsed incrementally per stream with incomplete headers and payloads retained across chunks and
  every frame checked against `Config.maxFrameSize` and `Frame.validateOnStream`.

  The peer control stream's first frame must be SETTINGS (`H3_MISSING_SETTINGS` otherwise).
  SETTINGS values are applied when present; QPACK settings only inform the (static/literal)
  client encoder and are recorded on the state. GOAWAY identifiers must not increase
  (`H3_ID_ERROR`); active requests with an identifier above the GOAWAY identifier become
  terminal `goAwayUnprocessed` immediately while lower requests continue. A submission whose
  allocated identifier is above the GOAWAY identifier is refused locally as `H3_REQUEST_REJECTED`.
  CANCEL_PUSH and MAX_PUSH_ID from the server are `H3_FRAME_UNEXPECTED`; PUSH_PROMISE on a
  request stream and server push streams are `H3_ID_ERROR`.

  `Event.submit` validates the request with `Field.validateRequestHead` (using the peer's
  MAX_FIELD_SECTION_SIZE when one arrived), encodes its field section with the static/literal
  QPACK encoder, writes HEADERS on the allocated request stream, and frames any whole body as
  DATA chunks. A request with `incrementalBody = true` leaves the request stream open and
  `Event.sendBody` frames later DATA chunks, refusing a send after the final chunk. Response
  HEADERS decode through `Qpack.Decoder`: a blocked field section is remembered and subsequent
  frames on that stream are deferred; when the peer QPACK encoder stream resolves it, the
  response head is validated and emitted and the deferred frames are processed in order.
  Informational 1xx responses are validated and skipped (101 is `H3_MESSAGE_ERROR`); the final
  response head, nonempty DATA chunks, trailing HEADERS and completion become
  `Request.ResponseEvent`s. A response with no final head when the stream ends, DATA before the
  final head or after trailers, and nonempty DATA on a HEAD/204/304 response are
  `H3_MESSAGE_ERROR`. Decoder-stream instructions produced by QPACK are flushed as one
  `writeStream` action on the client QPACK decoder stream; the peer QPACK decoder stream is
  parsed and validated incrementally (`QPACK_DECODER_STREAM_ERROR` on malformed instructions).

  `Event.cancel` and `Event.deadline` end only the named request with
  `resetStream`/`stopSending` carrying `H3_REQUEST_CANCELLED`, cancel its QPACK decoding state
  (emitting Stream Cancellation when known), and deliver its outcome. Peer RESET_STREAM and
  STOP_SENDING on a request stream end that request with `streamReset`/`stopSending` carrying the
  mapped code. `Event.close` closes gracefully with `H3_NO_ERROR`; `Event.connectionError` fails
  all active requests and emits `closeConnection`; `Event.transportClosed` fails them with the
  supplied typed error without emitting a close action. Every request receives exactly one
  `requestComplete` action and its state entry is removed at that point.

  ## Result shape

  `step` returns `Except Error.ProtocolError (State × Array Action)`:

  * a local caller-contract refusal (an invalid request, `sendBody` on an unknown or ended
    request stream, an event before `start`, an invalid configuration) returns `.error` with the
    typed `Error.ProtocolError` and leaves the state unchanged;
  * a peer protocol violation, `Event.connectionError`, `Event.transportClosed` or `Event.close`
    is a connection transition: the returned state is closed (`closed = true`,
    `connectionError` set) and the actions include the typed `closeConnection` where applicable
    followed by one `requestComplete` per active request with a `connectionClosed` (or graceful
    close) outcome.
-/
import Http.H3.VarInt
import Http.H3.Error
import Http.H3.Settings
import Http.H3.Frame
import Http.H3.Field
import Http.H3.Qpack
import Http.H3.Request

namespace Http.H3

namespace Connection

/-! ## Configuration -/

/-- The local HTTP/3 and QPACK limits this client advertises and enforces. -/
structure LocalSettings where
  /-- `QPACK_MAX_TABLE_CAPACITY` advertised to the peer; default 4096. -/
  qpackMaxTableCapacity : Nat := 4096
  /-- `QPACK_BLOCKED_STREAMS` advertised to the peer; default 16. -/
  qpackBlockedStreams : Nat := 16
  /-- `MAX_FIELD_SECTION_SIZE` advertised to the peer and enforced on decoded response field
  sections when present. -/
  maxFieldSectionSize : Option Nat := none
  deriving Repr, BEq, DecidableEq

/-- Connection configuration. `maxFrameSize` bounds received frames and each outgoing DATA
frame payload; the default is the codec's 16384-octet bound. -/
structure Config where
  /-- Local QPACK and field-section limits. -/
  localSettings : LocalSettings := {}
  /-- Local maximum frame payload size; default 16384. -/
  maxFrameSize : Nat := Frame.defaultMaxFrameSize
  deriving Repr, BEq, DecidableEq

/-- Validate a configuration before opening the connection: QPACK values must fit the protocol
bounds, a field-section size must fit a variable-length integer, and `maxFrameSize` must be
positive. -/
def validateConfig (config : Config) : Except Error.ProtocolError Unit := do
  if config.localSettings.qpackMaxTableCapacity > Settings.qpackMaxTableCapacityLimit then
    throw
      { code := .h3SettingsError
        detail := s!"QPACK_MAX_TABLE_CAPACITY {config.localSettings.qpackMaxTableCapacity} exceeds the limit {Settings.qpackMaxTableCapacityLimit}" }
  if config.localSettings.qpackBlockedStreams > Settings.qpackBlockedStreamsLimit then
    throw
      { code := .h3SettingsError
        detail := s!"QPACK_BLOCKED_STREAMS {config.localSettings.qpackBlockedStreams} exceeds the limit {Settings.qpackBlockedStreamsLimit}" }
  match config.localSettings.maxFieldSectionSize with
  | some size =>
    if size > VarInt.maxValue then
      throw
        { code := .h3SettingsError
          detail := s!"MAX_FIELD_SECTION_SIZE {size} exceeds the variable-length integer range" }
  | none => pure ()
  if config.maxFrameSize == 0 then
    throw
      { code := .h3InternalError
        detail := "maxFrameSize must be at least one octet" }

/-- The SETTINGS parameters this client advertises: QPACK_MAX_TABLE_CAPACITY and
QPACK_BLOCKED_STREAMS, plus MAX_FIELD_SECTION_SIZE when configured. -/
def advertisedSettings (config : Config) : Array Settings.Setting :=
  let base : Array Settings.Setting := #[
    { id := .qpackMaxTableCapacity, value := config.localSettings.qpackMaxTableCapacity },
    { id := .qpackBlockedStreams, value := config.localSettings.qpackBlockedStreams }]
  match config.localSettings.maxFieldSectionSize with
  | some size => base.push { id := .maxFieldSectionSize, value := size }
  | none => base

/-! ## Stream and request state -/

/-- The role of a locally opened unidirectional stream. -/
inductive UniRole where
  /-- The client control stream (type 0x00). -/
  | control
  /-- The client QPACK encoder stream (type 0x02). -/
  | qpackEncoder
  /-- The client QPACK decoder stream (type 0x03). -/
  | qpackDecoder
  deriving Repr, BEq, DecidableEq

/-- The role of a peer-initiated unidirectional stream once its type has been read. -/
inductive InboundRole where
  /-- The stream type has not been decoded yet. -/
  | pending
  /-- The peer control stream (type 0x00). -/
  | control
  /-- The peer QPACK encoder stream (type 0x02). -/
  | qpackEncoder
  /-- The peer QPACK decoder stream (type 0x03). -/
  | qpackDecoder
  /-- A server push stream (type 0x01); refused before it is stored. -/
  | push
  /-- An unknown unidirectional stream type, ignored for its life. -/
  | ignored
  deriving Repr, BEq, DecidableEq

/-- Which field section a response HEADERS frame carries at the time it arrived. -/
inductive SectionKind where
  /-- A response head section (informational or final). -/
  | head
  /-- A trailing field section after the final response head. -/
  | trailers
  deriving Repr, BEq, DecidableEq

/-- How far a response on one request stream has progressed. -/
inductive ResponsePhase where
  /-- No final response head has been delivered yet. -/
  | awaitingHead
  /-- The final response head has been delivered; DATA or trailers may follow. -/
  | headReceived
  /-- Trailing fields have been delivered; only the stream end may follow. -/
  | trailersReceived
  deriving Repr, BEq, DecidableEq

/-- The per-request protocol state. An entry exists only while the request is active; a terminal
outcome removes it, so a completed or cancelled request keeps no state. -/
structure RequestStream where
  /-- The client-initiated bidirectional stream identifier. -/
  streamId : Nat
  /-- The request method, needed for the response-to-HEAD no-body rule. -/
  method : String := "GET"
  /-- Whether the client has ended its sending side of the request stream. -/
  requestFinSent : Bool := false
  /-- Response progress. -/
  phase : ResponsePhase := .awaitingHead
  /-- Whether the peer has ended its response side (QUIC FIN). -/
  remoteFin : Bool := false
  /-- Unparsed partial frame octets buffered for the next chunk. -/
  inboundBuffer : ByteArray := ByteArray.empty
  /-- When set, a HEADERS field section for this stream is blocked on QPACK inserts. -/
  blockedKind : Option SectionKind := none
  /-- Frames that arrived after a blocked HEADERS frame, held until it resolves. -/
  deferredFrames : Array Frame.Frame := #[]
  /-- Whether the final response head forbids a body (HEAD, 204 or 304). -/
  noBody : Bool := false
  deriving BEq

instance : Repr RequestStream where
  reprPrec request _ :=
    reprStr s!"RequestStream(streamId={request.streamId}, method={request.method}, requestFinSent={request.requestFinSent}, phase={reprStr request.phase}, remoteFin={request.remoteFin}, blocked={reprStr request.blockedKind}, deferred={request.deferredFrames.size})"

/-- One peer-initiated unidirectional stream tracked by the connection. -/
structure InboundStream where
  /-- The server-initiated unidirectional stream identifier. -/
  streamId : Nat
  /-- The stream's role; `pending` until the type varint is complete. -/
  role : InboundRole := .pending
  /-- Whether the stream type varint has been decoded. -/
  typeDecoded : Bool := false
  /-- Partial stream-type varint octets buffered across chunks. -/
  typeBytes : ByteArray := ByteArray.empty
  /-- Partial control frame octets buffered across chunks. -/
  frameBuffer : ByteArray := ByteArray.empty
  /-- Partial peer QPACK decoder-stream instruction octets buffered across chunks. -/
  decoderBuffer : ByteArray := ByteArray.empty
  /-- Whether the stream has ended or been reset. -/
  closed : Bool := false
  deriving BEq

instance : Repr InboundStream where
  reprPrec stream _ :=
    reprStr s!"InboundStream(streamId={stream.streamId}, role={reprStr stream.role}, typeDecoded={stream.typeDecoded}, closed={stream.closed})"

/-! ## Actions, events, and state -/

/-- One action the adapter performs, in array order. -/
inductive Action where
  /-- Open a locally initiated unidirectional stream and assign it `role`. -/
  | openUniStream (role : UniRole) (streamId : Nat)
  /-- Open a client-initiated bidirectional request stream. -/
  | openBidiStream (streamId : Nat)
  /-- Write `bytes` on `streamId`; `fin` ends the sender's side of the stream. -/
  | writeStream (streamId : Nat) (bytes : ByteArray) (fin : Bool)
  /-- Reset `streamId` with the typed HTTP/3 application error code. -/
  | resetStream (streamId : Nat) (code : Error.Code)
  /-- Send STOP_SENDING for `streamId` with the typed HTTP/3 application error code. -/
  | stopSending (streamId : Nat) (code : Error.Code)
  /-- Close the connection with the typed code and one-line reason. -/
  | closeConnection (code : Error.Code) (reason : String)
  /-- Deliver one response event to the request stream's consumer. -/
  | responseEvent (streamId : Nat) (event : Request.ResponseEvent)
  /-- Deliver the single terminal outcome of a request stream. -/
  | requestComplete (streamId : Nat) (outcome : Request.RequestOutcome)
  deriving BEq

private def bytesLabel (bytes : ByteArray) : String :=
  s!"<{bytes.size} octets>"

instance : Repr Action where
  reprPrec action _ :=
    match action with
    | .openUniStream role streamId =>
      reprStr s!"openUniStream {reprStr role} {streamId}"
    | .openBidiStream streamId => reprStr s!"openBidiStream {streamId}"
    | .writeStream streamId bytes fin =>
      reprStr s!"writeStream {streamId} {bytesLabel bytes} fin={fin}"
    | .resetStream streamId code => reprStr s!"resetStream {streamId} {code.name}"
    | .stopSending streamId code => reprStr s!"stopSending {streamId} {code.name}"
    | .closeConnection code reason =>
      reprStr s!"closeConnection {code.name} {reason}"
    | .responseEvent streamId event =>
      reprStr s!"responseEvent {streamId} {reprStr event}"
    | .requestComplete streamId outcome =>
      reprStr s!"requestComplete {streamId} {reprStr outcome}"

/-- One input event the adapter feeds the connection engine. -/
inductive Event where
  /-- Open the client control and QPACK unidirectional streams and emit SETTINGS. -/
  | start
  /-- Submit a request; the engine allocates the next client bidirectional stream identifier. -/
  | submit (request : Request.Request)
  /-- Send an incremental request body chunk on an open request stream; `fin` ends the request
  stream after this chunk (a final empty chunk writes an empty final DATA frame). -/
  | sendBody (streamId : Nat) (bytes : ByteArray) (fin : Bool)
  /-- The adapter observed a QUIC stream open; peer unidirectional streams start tracking here
  (data on an unseen peer stream also starts tracking). -/
  | streamOpened (streamId : Nat)
  /-- Received bytes on a stream; `fin` reports the peer's end of stream after these bytes. -/
  | streamData (streamId : Nat) (chunk : ByteArray) (fin : Bool)
  /-- The peer ended a stream with no further bytes. -/
  | streamFin (streamId : Nat)
  /-- Alias for `streamFin`: the peer closed a stream with no further bytes. -/
  | streamClosed (streamId : Nat)
  /-- The peer reset a stream with the named QUIC application error code. -/
  | streamReset (streamId : Nat) (code : Nat)
  /-- The peer sent STOP_SENDING for a stream with the named application error code. -/
  | stopSending (streamId : Nat) (code : Nat)
  /-- The application cancelled one request stream. -/
  | cancel (streamId : Nat)
  /-- The application's deadline fired for one request stream. -/
  | deadline (streamId : Nat)
  /-- The transport or caller detected a connection failure; close the connection and fail all
  active requests with this code and detail. -/
  | connectionError (code : Error.Code) (detail : String)
  /-- The underlying transport closed or went idle; fail all active requests with this code and
  detail without emitting a close action. -/
  | transportClosed (code : Error.Code) (detail : String)
  /-- Graceful application close with `H3_NO_ERROR`. -/
  | close
  deriving BEq

instance : Repr Event where
  reprPrec event _ :=
    match event with
    | .start => reprStr "start"
    | .submit request =>
      reprStr s!"submit {request.method} {request.scheme}://{request.authority}{request.path}"
    | .sendBody streamId bytes fin =>
      reprStr s!"sendBody {streamId} {bytesLabel bytes} fin={fin}"
    | .streamOpened streamId => reprStr s!"streamOpened {streamId}"
    | .streamData streamId chunk fin =>
      reprStr s!"streamData {streamId} {bytesLabel chunk} fin={fin}"
    | .streamFin streamId => reprStr s!"streamFin {streamId}"
    | .streamClosed streamId => reprStr s!"streamClosed {streamId}"
    | .streamReset streamId code => reprStr s!"streamReset {streamId} code={code}"
    | .stopSending streamId code => reprStr s!"stopSending {streamId} code={code}"
    | .cancel streamId => reprStr s!"cancel {streamId}"
    | .deadline streamId => reprStr s!"deadline {streamId}"
    | .connectionError code detail =>
      reprStr s!"connectionError {code.name} {detail}"
    | .transportClosed code detail =>
      reprStr s!"transportClosed {code.name} {detail}"
    | .close => reprStr "close"

/-- The client connection's complete protocol state. -/
structure State where
  /-- The connection configuration and local limits. -/
  config : Config := {}
  /-- Whether `Event.start` has opened the local critical streams. -/
  started : Bool := false
  /-- Whether the connection has closed (gracefully or after an error). -/
  closed : Bool := false
  /-- The connection-level failure, once closed by an error or graceful close. -/
  connectionError : Option Error.ProtocolError := none
  /-- The next client-initiated bidirectional request stream identifier. -/
  nextBidi : Nat := 0
  /-- The next client-initiated unidirectional stream identifier. -/
  nextUni : Nat := 2
  /-- The local control stream identifier after `start`. -/
  localControlId : Option Nat := none
  /-- The local QPACK encoder stream identifier after `start`. -/
  localQpackEncoderId : Option Nat := none
  /-- The local QPACK decoder stream identifier after `start`. -/
  localQpackDecoderId : Option Nat := none
  /-- The peer control stream identifier once its type is read. -/
  peerControlId : Option Nat := none
  /-- The peer QPACK encoder stream identifier once its type is read. -/
  peerQpackEncoderId : Option Nat := none
  /-- The peer QPACK decoder stream identifier once its type is read. -/
  peerQpackDecoderId : Option Nat := none
  /-- The most recent SETTINGS parameters received from the peer. -/
  peerSettings : Array Settings.Setting := #[]
  /-- Whether the peer control stream's required initial SETTINGS frame has arrived. -/
  peerSettingsReceived : Bool := false
  /-- The peer's MAX_FIELD_SECTION_SIZE, when it sent one. -/
  peerMaxFieldSectionSize : Option Nat := none
  /-- The peer's QPACK_MAX_TABLE_CAPACITY (recorded for the encoder; the static/literal encoder
  does not use a dynamic table). -/
  peerQpackMaxTableCapacity : Nat := 0
  /-- The peer's QPACK_BLOCKED_STREAMS (recorded; unused by the static/literal encoder). -/
  peerQpackBlockedStreams : Nat := 0
  /-- The peer's ENABLE_CONNECT_PROTOCOL value, recorded for the adapter. -/
  peerEnableConnectProtocol : Bool := false
  /-- The peer's H3_DATAGRAM value, recorded for the adapter. -/
  peerH3Datagram : Bool := false
  /-- The last GOAWAY stream identifier received from the peer. -/
  peerGoAwayId : Option Nat := none
  /-- The connection's QPACK decoder state (dynamic table, blocked sections, pending decoder
  stream instructions). -/
  qpackDecoder : Qpack.Decoder.State := Qpack.Decoder.new 0 0 none
  /-- Active request streams, in allocation order. -/
  requests : Array RequestStream := #[]
  /-- Tracked peer-initiated unidirectional streams. -/
  inboundUni : Array InboundStream := #[]
  deriving BEq

instance : Repr State where
  reprPrec state _ :=
    reprStr s!"State(started={state.started}, closed={state.closed}, nextBidi={state.nextBidi}, nextUni={state.nextUni}, local=({reprStr state.localControlId},{reprStr state.localQpackEncoderId},{reprStr state.localQpackDecoderId}), peer=({reprStr state.peerControlId},{reprStr state.peerQpackEncoderId},{reprStr state.peerQpackDecoderId}), peerSettingsReceived={state.peerSettingsReceived}, peerGoAwayId={reprStr state.peerGoAwayId}, activeRequests={reprStr (state.requests.map (fun request => request.streamId))}, connectionError={reprStr state.connectionError})"

namespace State

/-- A fresh unstarted connection state for `config`. -/
def new (config : Config := {}) : State :=
  { config := config }

/-- Look up an active request stream by identifier. -/
def request? (state : State) (streamId : Nat) : Option RequestStream :=
  state.requests.toList.find? (fun request => request.streamId == streamId)

/-- The identifiers of the active request streams, in allocation order. -/
def activeStreamIds (state : State) : Array Nat :=
  state.requests.map (fun request => request.streamId)

end State

/-- A fresh unstarted connection state for `config`. -/
def initial (config : Config := {}) : State :=
  State.new config

/-! ## Internal helpers -/

private inductive StepError where
  /-- A peer protocol violation or connection transition that closes the connection. -/
  | connection (error : Error.ProtocolError)
  /-- A local caller-contract refusal that leaves the connection state unchanged. -/
  | local (error : Error.ProtocolError)

private def connectionFailure (code : Error.Code) (detail : String) : StepError :=
  StepError.connection { code := code, detail := detail }

private def localFailure (code : Error.Code) (detail : String) : StepError :=
  StepError.local { code := code, detail := detail }

private def fieldError (error : Field.Error) : Error.ProtocolError :=
  { code := Field.Error.h3Code error, detail := Field.Error.describe error }

private def frameError (error : Frame.Error) : Error.ProtocolError :=
  { code := Frame.Error.h3Code error, detail := Frame.Error.describe error }

private def decoderError (error : Qpack.Decoder.Error) : Error.ProtocolError :=
  { code := Qpack.Decoder.Error.h3Code error, detail := Qpack.Decoder.Error.describe error }

private def encoderError (error : Qpack.Encoder.Error) : Error.ProtocolError :=
  { code := Qpack.Encoder.Error.h3Code error, detail := Qpack.Encoder.Error.describe error }

private def updateRequest (state : State) (streamId : Nat)
    (update : RequestStream → RequestStream) : State :=
  { state with
    requests := state.requests.map
      (fun request => if request.streamId == streamId then update request else request) }

private def removeRequest (state : State) (streamId : Nat) : State :=
  { state with requests := state.requests.filter (fun request => request.streamId != streamId) }

private def putUni (state : State) (stream : InboundStream) : State :=
  if state.inboundUni.any (fun existing => existing.streamId == stream.streamId) then
    { state with
      inboundUni := state.inboundUni.map
        (fun existing => if existing.streamId == stream.streamId then stream else existing) }
  else
    { state with inboundUni := state.inboundUni.push stream }

private def isCriticalLocalId (state : State) (streamId : Nat) : Bool :=
  state.localControlId == some streamId
    || state.localQpackEncoderId == some streamId
    || state.localQpackDecoderId == some streamId

private def isCriticalPeerId (state : State) (streamId : Nat) : Bool :=
  state.peerControlId == some streamId
    || state.peerQpackEncoderId == some streamId
    || state.peerQpackDecoderId == some streamId

/-- Parse every complete frame in `buffer`, leaving an incomplete header or payload as `rest`.
A reserved HTTP/2 type, a frame above `maxFrameSize` or a malformed known-frame payload is a
connection-level typed error. -/
private def parseFramesLoop (fuel : Nat) (buffer : ByteArray) (maxFrameSize : Nat) :
    Except StepError (Array Frame.Frame × ByteArray) := do
  match fuel with
  | 0 => pure (#[], buffer)
  | fuel + 1 =>
    if buffer.size == 0 then
      pure (#[], buffer)
    else
      match Frame.decode buffer 0 maxFrameSize with
      | .ok (frame, next) =>
        if next == 0 then
          throw (connectionFailure .h3FrameError "frame decoder consumed no bytes")
        else
          let (frames, rest) ← parseFramesLoop fuel (buffer.extract next buffer.size) maxFrameSize
          pure (#[frame] ++ frames, rest)
      | .error (.incompleteHeader _) => pure (#[], buffer)
      | .error (.incompletePayload _ _) => pure (#[], buffer)
      | .error error => throw (StepError.connection (frameError error))

private def parseFrames (buffer : ByteArray) (maxFrameSize : Nat) :
    Except StepError (Array Frame.Frame × ByteArray) :=
  parseFramesLoop (buffer.size + 1) buffer maxFrameSize

/-- Split `bytes` into chunks of at most `chunkSize` octets, without copying when it already
fits in one chunk. -/
private def splitChunks (bytes : ByteArray) (chunkSize : Nat) : Array ByteArray :=
  let size := max chunkSize 1
  if bytes.size <= size then
    if bytes.size == 0 then #[] else #[bytes]
  else
    Id.run do
      let mut chunks : Array ByteArray := #[]
      let mut offset := 0
      while offset < bytes.size do
        let stop := min bytes.size (offset + size)
        chunks := chunks.push (bytes.extract offset stop)
        offset := stop
      return chunks

/-- Encode DATA frame write actions for `bytes` on `streamId`, splitting at `maxFrameSize`.
With `fin = true` and no bytes, one empty final DATA frame is emitted; with `fin = false`, no
action is emitted for an empty chunk. -/
private def dataFrameActions (streamId : Nat) (bytes : ByteArray) (fin : Bool)
    (maxFrameSize : Nat) : Except Error.ProtocolError (Array Action) := do
  let chunks := splitChunks bytes maxFrameSize
  if chunks.size == 0 then
    if fin then
      match Frame.encode (Frame.data ByteArray.empty) maxFrameSize with
      | .error error => throw (frameError error)
      | .ok frame => pure #[Action.writeStream streamId frame true]
    else
      pure #[]
  else
    let mut actions : Array Action := #[]
    for index in [:chunks.size] do
      let isLast := index + 1 == chunks.size
      let frameBytes ←
        match Frame.encode (Frame.data (chunks[index]!)) maxFrameSize with
        | .error error => throw (frameError error)
        | .ok frame => pure frame
      actions := actions.push (Action.writeStream streamId frameBytes (isLast && fin))
    pure actions

/-- Encode and clear the QPACK decoder stream's queued instructions, appending one write action
on the client QPACK decoder stream when the queue is nonempty. -/
private def flushDecoderStream (state : State) (actions : Array Action) :
    Except StepError (State × Array Action) := do
  match state.localQpackDecoderId with
  | none => pure (state, actions)
  | some streamId =>
    match Qpack.Decoder.takeDecoderStream state.qpackDecoder with
    | .error error => throw (StepError.connection (decoderError error))
    | .ok (bytes, decoder) =>
      let state := { state with qpackDecoder := decoder }
      if bytes.size == 0 then
        pure (state, actions)
      else
        pure (state, actions.push (Action.writeStream streamId bytes false))

/-- Cancel QPACK decoding state for one request stream, queuing a Stream Cancellation when the
decoder knows the stream. -/
private def cancelQpackStream (state : State) (streamId : Nat) : Except StepError State := do
  match Qpack.Decoder.cancelStream state.qpackDecoder streamId with
  | .error error => throw (StepError.connection (decoderError error))
  | .ok decoder => pure { state with qpackDecoder := decoder }

/-- End the connection and every active request with `error`. Each active request receives one
`requestComplete` action with a `connectionClosed` outcome; the request entries and inbound
stream table are cleared. A second call on an already closed state finds no active request. -/
def failAll (state : State) (error : Error.ProtocolError) : State × Array Action :=
  let actions := state.requests.map
    (fun request => Action.requestComplete request.streamId
      (Request.RequestOutcome.connectionClosed error))
  let failed :=
    { state with
      closed := true
      connectionError := some error
      requests := #[]
      inboundUni := #[] }
  (failed, actions)

/-! ## Response field sections -/

/-- Determine which kind of field section a HEADERS frame on `request` is. -/
private def sectionKindFor (request : RequestStream) : Except StepError SectionKind :=
  match request.phase with
  | .awaitingHead => pure .head
  | .headReceived => pure .trailers
  | .trailersReceived =>
    throw (connectionFailure .h3MessageError
      "a HEADERS frame arrived after the trailing field section")

/-- Apply one decoded response field section to its request stream. A response head is
validated; 101 is refused; informational 1xx heads are validated and skipped; a final head
records whether a body is allowed and emits `responseHead`. A trailing section is validated and
emits `trailers`. -/
private def applyDecodedSection (state : State) (streamId : Nat) (kind : SectionKind)
    (fields : Array Field) (actions : Array Action) :
    Except StepError (State × Array Action) := do
  match state.request? streamId with
  | none => pure (state, actions)
  | some request =>
    match kind with
    | .head =>
      match Field.validateResponseHead fields state.config.localSettings.maxFieldSectionSize with
      | .error error => throw (StepError.connection (fieldError error))
      | .ok head =>
        if head.status == 101 then
          throw (connectionFailure .h3MessageError
            "101 Switching Protocols is not permitted in HTTP/3")
        else if head.status < 200 then
          pure (state, actions)
        else
          let noBody := request.method == "HEAD" || head.status == 204 || head.status == 304
          let state := updateRequest state streamId
            (fun entry => { entry with phase := .headReceived, noBody := noBody })
          pure (state, actions.push
            (Action.responseEvent streamId (.responseHead head.status head.fields)))
    | .trailers =>
      if request.phase != .headReceived then
        throw (connectionFailure .h3MessageError
          "trailing HEADERS arrived before the final response head or after earlier trailers")
      else
        match Field.validateTrailers fields state.config.localSettings.maxFieldSectionSize with
        | .error error => throw (StepError.connection (fieldError error))
        | .ok trailers =>
          let state := updateRequest state streamId
            (fun entry => { entry with phase := .trailersReceived })
          pure (state, actions.push
            (Action.responseEvent streamId (.trailers trailers)))

/-- Validate and decode one response HEADERS field section. A blocked section leaves the
request awaiting its insertion count and records the section kind; a decoded section is
applied immediately. -/
private def handleRequestHeaders (state : State) (streamId : Nat) (request : RequestStream)
    (payload : ByteArray) (actions : Array Action) :
    Except StepError (State × Array Action) := do
  let kind ← sectionKindFor request
  match Qpack.Decoder.decodeFieldSection state.qpackDecoder streamId payload with
  | .error error => throw (StepError.connection (decoderError error))
  | .ok result =>
    let state := { state with qpackDecoder := result.state }
    if result.blocked then
      let state := updateRequest state streamId
        (fun entry => { entry with blockedKind := some kind })
      pure (state, actions)
    else
      applyDecodedSection state streamId kind result.fields actions

/-- Process one complete frame on an active request stream. -/
private def processOneRequestFrame (state : State) (streamId : Nat) (request : RequestStream)
    (frame : Frame.Frame) : Except StepError (State × Array Action) := do
  match Frame.validateOnStream .request frame with
  | .error error => throw (StepError.connection (frameError error))
  | .ok () =>
    match Frame.resolvedType frame.frameType with
    | .data =>
      if request.phase == .awaitingHead then
        throw (connectionFailure .h3MessageError
          "a DATA frame arrived before the final response head")
      else if request.phase == .trailersReceived then
        throw (connectionFailure .h3MessageError
          "a DATA frame arrived after the trailing field section")
      else if request.noBody then
        if frame.payload.size == 0 then
          pure (state, #[])
        else
          throw (connectionFailure .h3MessageError
            "a response that forbids a body carried a nonempty DATA frame")
      else if frame.payload.size == 0 then
        pure (state, #[])
      else
        pure (state, #[Action.responseEvent streamId (.data frame.payload)])
    | .headers =>
      match state.request? streamId with
      | none => pure (state, #[])
      | some current => handleRequestHeaders state streamId current frame.payload #[]
    | .pushPromise =>
      throw (connectionFailure .h3IdError
        "a PUSH_PROMISE frame arrived on a request stream without a MAX_PUSH_ID")
    | .unknown _ => pure (state, #[])
    | .settings | .goAway | .cancelPush | .maxPushId | .reservedHttp2 _ =>
      throw (connectionFailure .h3FrameUnexpected
        "a control or reserved frame arrived on a request stream")

/-- Complete the response side of a request stream that has received its end of stream. -/
private def finalizeResponse (state : State) (streamId : Nat) (actions : Array Action) :
    Except StepError (State × Array Action) := do
  match state.request? streamId with
  | none => pure (state, actions)
  | some request =>
    if request.phase == .awaitingHead then
      throw (connectionFailure .h3MessageError
        "the response stream ended before a final response head")
    else
      let state := removeRequest state streamId
      pure (state, actions ++ #[
        Action.responseEvent streamId .completed,
        Action.requestComplete streamId .completed ])

private def processRequestFramesLoop (fuel : Nat) (state : State) (streamId : Nat)
    (frames : Array Frame.Frame) (index : Nat) (actions : Array Action) :
    Except StepError (State × Array Action) := do
  match fuel with
  | 0 => pure (state, actions)
  | fuel + 1 =>
    if index >= frames.size then
      pure (state, actions)
    else
      match state.request? streamId with
      | none => pure (state, actions)
      | some request =>
        if request.blockedKind.isSome then
          let deferred := frames.extract index frames.size
          let state := updateRequest state streamId
            (fun entry => { entry with deferredFrames := entry.deferredFrames ++ deferred })
          pure (state, actions)
        else
          match frames[index]? with
          | none => pure (state, actions)
          | some frame =>
            let (state, emitted) ← processOneRequestFrame state streamId request frame
            processRequestFramesLoop fuel state streamId frames (index + 1) (actions ++ emitted)

private def processRequestFrames (state : State) (streamId : Nat)
    (frames : Array Frame.Frame) (actions : Array Action) :
    Except StepError (State × Array Action) :=
  processRequestFramesLoop (frames.size + 1) state streamId frames 0 actions

/-- Resolve a blocked response field section once the peer encoder stream has supplied its
inserts, then process any deferred frames and complete the stream if its end has arrived. -/
private def resolveBlockedSection (state : State) (streamId : Nat) (fields : Array Field) :
    Except StepError (State × Array Action) := do
  match state.request? streamId with
  | none => pure (state, #[])
  | some request =>
    let kind :=
      match request.blockedKind with
      | some blocked => blocked
      | none =>
        match request.phase with
        | .awaitingHead => .head
        | .headReceived => .trailers
        | .trailersReceived => .trailers
    let state := updateRequest state streamId
      (fun entry => { entry with blockedKind := none })
    let (state, actions) ← applyDecodedSection state streamId kind fields #[]
    match state.request? streamId with
    | none => pure (state, actions)
    | some current =>
      if current.blockedKind.isSome then
        pure (state, actions)
      else if current.deferredFrames.size == 0 then
        if current.remoteFin then
          finalizeResponse state streamId actions
        else
          pure (state, actions)
      else
        let deferred := current.deferredFrames
        let state := updateRequest state streamId
          (fun entry => { entry with deferredFrames := #[] })
        let (state, more) ← processRequestFrames state streamId deferred #[]
        let actions := actions ++ more
        match state.request? streamId with
        | none => pure (state, actions)
        | some entry =>
          if entry.blockedKind.isNone && entry.remoteFin then
            finalizeResponse state streamId actions
          else
            pure (state, actions)

/-- Feed peer QPACK encoder-stream octets to the decoder and resolve any blocked response
sections they unblock. -/
private def handlePeerEncoderChunk (state : State) (chunk : ByteArray) :
    Except StepError (State × Array Action) := do
  match Qpack.Decoder.feedEncoderStream state.qpackDecoder chunk with
  | .error error => throw (StepError.connection (decoderError error))
  | .ok result =>
    let mut current := { state with qpackDecoder := result.state }
    let mut actions : Array Action := #[]
    for resolved in result.resolved do
      let (next, emitted) ← resolveBlockedSection current resolved.streamId resolved.fields
      current := next
      actions := actions ++ emitted
    pure (current, actions)

/-- Handle response-side bytes (and optional end of stream) on an active request stream. -/
private def handleRequestStreamData (state : State) (streamId : Nat) (chunk : ByteArray)
    (fin : Bool) : Except StepError (State × Array Action) := do
  match state.request? streamId with
  | none =>
    if streamId < state.nextBidi then
      pure (state, #[])
    else
      throw (connectionFailure .h3StreamCreationError
        s!"data arrived on unopened request stream {streamId}")
  | some request =>
    if request.remoteFin then
      throw (localFailure .h3FrameError
        s!"data arrived after the end of request stream {streamId}")
    else
      let buffer := request.inboundBuffer ++ chunk
      let (frames, rest) ← parseFrames buffer state.config.maxFrameSize
      if fin && rest.size != 0 then
        throw (connectionFailure .h3FrameError
          s!"request stream {streamId} ended in the middle of a frame")
      let state := updateRequest state streamId
        (fun entry => { entry with inboundBuffer := rest, remoteFin := fin })
      if request.blockedKind.isSome then
        let state := updateRequest state streamId
          (fun entry => { entry with deferredFrames := entry.deferredFrames ++ frames })
        pure (state, #[])
      else
        let (state, actions) ← processRequestFrames state streamId frames #[]
        match state.request? streamId with
        | none => pure (state, actions)
        | some current =>
          if current.blockedKind.isNone && current.remoteFin then
            finalizeResponse state streamId actions
          else
            pure (state, actions)

/-! ## Control stream and GOAWAY -/

private def applySettings (state : State) (settings : Array Settings.Setting) : State :=
  let updated := settings.foldl
    (fun current setting =>
      match setting.id with
      | .qpackMaxTableCapacity =>
        { current with peerQpackMaxTableCapacity := setting.value }
      | .maxFieldSectionSize =>
        { current with peerMaxFieldSectionSize := some setting.value }
      | .qpackBlockedStreams =>
        { current with peerQpackBlockedStreams := setting.value }
      | .enableConnectProtocol =>
        { current with peerEnableConnectProtocol := setting.value != 0 }
      | .h3Datagram =>
        { current with peerH3Datagram := setting.value != 0 }
      | .unknown _ => current)
    state
  { updated with peerSettings := settings, peerSettingsReceived := true }

/-- Apply a peer GOAWAY identifier: requests with identifiers above it end as
`goAwayUnprocessed`, and their QPACK decoding state is cancelled. -/
private def applyGoAway (state : State) (lastStreamId : Nat) :
    Except StepError (State × Array Action) := do
  let mut remaining : Array RequestStream := #[]
  let mut actions : Array Action := #[]
  let mut decoder := state.qpackDecoder
  for request in state.requests do
    if request.streamId > lastStreamId then
      actions := actions.push
        (Action.requestComplete request.streamId
          (Request.RequestOutcome.goAwayUnprocessed lastStreamId))
      match Qpack.Decoder.cancelStream decoder request.streamId with
      | .error error => throw (StepError.connection (decoderError error))
      | .ok next => decoder := next
    else
      remaining := remaining.push request
  pure
    ({ state with
        peerGoAwayId := some lastStreamId
        requests := remaining
        qpackDecoder := decoder },
      actions)

/-- Process one frame on the peer control stream. -/
private def processOneControlFrame (state : State) (frame : Frame.Frame) :
    Except StepError (State × Array Action) := do
  let resolved := Frame.resolvedType frame.frameType
  if !state.peerSettingsReceived && resolved != Frame.FrameType.settings then
    throw (connectionFailure .h3MissingSettings
      "the first frame on the peer control stream was not SETTINGS")
  match Frame.validateOnStream .control frame with
  | .error error => throw (StepError.connection (frameError error))
  | .ok () =>
    match resolved with
    | .settings =>
      if state.peerSettingsReceived then
        throw (connectionFailure .h3FrameUnexpected
          "a second SETTINGS frame arrived on the control stream")
      match Frame.decodeSettings frame with
      | .error error => throw (StepError.connection (frameError error))
      | .ok settings => pure (applySettings state settings, #[])
    | .goAway =>
      match Frame.decodeGoAway frame with
      | .error error => throw (StepError.connection (frameError error))
      | .ok goAway =>
        match state.peerGoAwayId with
        | some previous =>
          if goAway.streamId > previous then
            throw (connectionFailure .h3IdError
              s!"GOAWAY stream identifier {goAway.streamId} increased above {previous}")
          else
            applyGoAway state goAway.streamId
        | none => applyGoAway state goAway.streamId
    | .cancelPush =>
      throw (connectionFailure .h3FrameUnexpected
        "a server must not send CANCEL_PUSH on the control stream")
    | .maxPushId =>
      throw (connectionFailure .h3FrameUnexpected
        "a server must not send MAX_PUSH_ID on the control stream")
    | .data | .headers | .pushPromise =>
      throw (connectionFailure .h3FrameUnexpected
        s!"{Frame.FrameType.name resolved} is not permitted on a control stream")
    | .reservedHttp2 _ =>
      throw (connectionFailure .h3FrameUnexpected
        "a reserved HTTP/2 frame type is forbidden in HTTP/3")
    | .unknown _ => pure (state, #[])

private def processControlFramesLoop (fuel : Nat) (state : State)
    (frames : Array Frame.Frame) (index : Nat) (actions : Array Action) :
    Except StepError (State × Array Action) := do
  match fuel with
  | 0 => pure (state, actions)
  | fuel + 1 =>
    if index >= frames.size then
      pure (state, actions)
    else
      match frames[index]? with
      | none => pure (state, actions)
      | some frame =>
        let (state, emitted) ← processOneControlFrame state frame
        processControlFramesLoop fuel state frames (index + 1) (actions ++ emitted)

private def processControlFrames (state : State) (frames : Array Frame.Frame) :
    Except StepError (State × Array Action) :=
  processControlFramesLoop (frames.size + 1) state frames 0 #[]

/-- Parse and process buffered control stream octets incrementally. -/
private def processControlStreamChunk (state : State) (streamId : Nat) (chunk : ByteArray) :
    Except StepError (State × Array Action) := do
  let stream ←
    match state.inboundUni.toList.find? (fun existing => existing.streamId == streamId) with
    | some existing => pure existing
    | none =>
      throw (localFailure .h3InternalError
        s!"missing inbound stream state for control stream {streamId}")
  let buffer := stream.frameBuffer ++ chunk
  let (frames, rest) ← parseFrames buffer state.config.maxFrameSize
  let state := putUni state { stream with frameBuffer := rest }
  processControlFrames state frames

/-! ## QPACK decoder stream (peer) and peer unidirectional streams -/

private def decodePeerDecoderStreamLoop (fuel : Nat) (bytes : ByteArray) (offset : Nat)
    (instructions : Array Qpack.Decoder.DecoderInstruction) :
    Except StepError (Array Qpack.Decoder.DecoderInstruction × ByteArray) := do
  if offset >= bytes.size then
    pure (instructions, ByteArray.empty)
  else
    match fuel with
    | 0 => pure (instructions, bytes.extract offset bytes.size)
    | fuel + 1 =>
      let first := bytes.get! offset
      if (first &&& 0x80) != 0 then
        match Qpack.Prefix.decode bytes offset 7 with
        | .ok (streamId, next) =>
          decodePeerDecoderStreamLoop fuel bytes next (instructions.push
            (Qpack.Decoder.DecoderInstruction.sectionAcknowledgment streamId))
        | .error .incomplete =>
          pure (instructions, bytes.extract offset bytes.size)
        | .error .overflow =>
          throw (connectionFailure .qpackDecoderStreamError
            "a peer decoder-stream stream identifier exceeds 2^62 - 1")
        | .error (.invalidPrefix bits) =>
          throw (connectionFailure .qpackDecoderStreamError
            s!"invalid decoder-stream prefix width {bits}")
      else if (first &&& 0xC0) == 0x40 then
        match Qpack.Prefix.decode bytes offset 6 with
        | .ok (streamId, next) =>
          decodePeerDecoderStreamLoop fuel bytes next (instructions.push
            (Qpack.Decoder.DecoderInstruction.streamCancellation streamId))
        | .error .incomplete =>
          pure (instructions, bytes.extract offset bytes.size)
        | .error .overflow =>
          throw (connectionFailure .qpackDecoderStreamError
            "a peer decoder-stream stream identifier exceeds 2^62 - 1")
        | .error (.invalidPrefix bits) =>
          throw (connectionFailure .qpackDecoderStreamError
            s!"invalid decoder-stream prefix width {bits}")
      else
        match Qpack.Prefix.decode bytes offset 6 with
        | .ok (increment, next) =>
          if increment == 0 then
            throw (connectionFailure .qpackDecoderStreamError
              "a peer decoder-stream Insert Count Increment was zero")
          else
            decodePeerDecoderStreamLoop fuel bytes next (instructions.push
              (Qpack.Decoder.DecoderInstruction.insertCountIncrement increment))
        | .error .incomplete =>
          pure (instructions, bytes.extract offset bytes.size)
        | .error .overflow =>
          throw (connectionFailure .qpackDecoderStreamError
            "a peer decoder-stream increment exceeds 2^62 - 1")
        | .error (.invalidPrefix bits) =>
          throw (connectionFailure .qpackDecoderStreamError
            s!"invalid decoder-stream prefix width {bits}")

private def decodePeerDecoderStream (bytes : ByteArray) :
    Except StepError (Array Qpack.Decoder.DecoderInstruction × ByteArray) :=
  decodePeerDecoderStreamLoop (bytes.size + 1) bytes 0 #[]

private def processPeerDecoderStreamChunk (state : State) (streamId : Nat) (chunk : ByteArray) :
    Except StepError (State × Array Action) := do
  let stream ←
    match state.inboundUni.toList.find? (fun existing => existing.streamId == streamId) with
    | some existing => pure existing
    | none =>
      throw (localFailure .h3InternalError
        s!"missing inbound stream state for QPACK decoder stream {streamId}")
  let buffer := stream.decoderBuffer ++ chunk
  let (_, rest) ← decodePeerDecoderStream buffer
  let state := putUni state { stream with decoderBuffer := rest }
  pure (state, #[])

/-- Handle bytes and optional end of stream on a peer-initiated unidirectional stream, decoding
the stream type varint incrementally and dispatching by role. -/
private def handlePeerUniStreamData (state : State) (streamId : Nat) (chunk : ByteArray)
    (fin : Bool) : Except StepError (State × Array Action) := do
  let existing := state.inboundUni.toList.find? (fun stream => stream.streamId == streamId)
  let stream :=
    match existing with
    | some current => current
    | none => ({ streamId := streamId } : InboundStream)
  if stream.closed then
    pure (state, #[])
  else if !stream.typeDecoded then
    let combined := stream.typeBytes ++ chunk
    match VarInt.decode combined 0 with
    | .error (.incomplete _ _) =>
      if fin then
        throw (connectionFailure .h3StreamCreationError
          s!"peer unidirectional stream {streamId} ended before its type was complete")
      else
        pure (putUni state { stream with typeBytes := combined }, #[])
    | .error error =>
      throw (connectionFailure .h3FrameError
        s!"invalid peer unidirectional stream type: {VarInt.Error.describe error}")
    | .ok (typeNat, next) =>
      let rest := combined.extract next combined.size
      match typeNat with
      | 0 =>
        if state.peerControlId.isSome then
          throw (connectionFailure .h3StreamCreationError
            "a second peer control stream was opened")
        else if fin then
          throw (connectionFailure .h3ClosedCriticalStream
            "the peer closed its control stream")
        else
          let stream :=
            { stream with
                role := .control
                typeDecoded := true
                typeBytes := ByteArray.empty
                frameBuffer := ByteArray.empty }
          let state := putUni { state with peerControlId := some streamId } stream
          if rest.size == 0 then
            pure (state, #[])
          else
            processControlStreamChunk state streamId rest
      | 1 =>
        throw (connectionFailure .h3IdError
          "a server push stream is not permitted without a MAX_PUSH_ID")
      | 2 =>
        if state.peerQpackEncoderId.isSome then
          throw (connectionFailure .h3StreamCreationError
            "a second peer QPACK encoder stream was opened")
        else if fin then
          throw (connectionFailure .h3ClosedCriticalStream
            "the peer closed its QPACK encoder stream")
        else
          let stream :=
            { stream with
                role := .qpackEncoder
                typeDecoded := true
                typeBytes := ByteArray.empty }
          let state := putUni { state with peerQpackEncoderId := some streamId } stream
          if rest.size == 0 then
            pure (state, #[])
          else
            handlePeerEncoderChunk state rest
      | 3 =>
        if state.peerQpackDecoderId.isSome then
          throw (connectionFailure .h3StreamCreationError
            "a second peer QPACK decoder stream was opened")
        else if fin then
          throw (connectionFailure .h3ClosedCriticalStream
            "the peer closed its QPACK decoder stream")
        else
          let stream :=
            { stream with
                role := .qpackDecoder
                typeDecoded := true
                typeBytes := ByteArray.empty
                decoderBuffer := ByteArray.empty }
          let state := putUni { state with peerQpackDecoderId := some streamId } stream
          if rest.size == 0 then
            pure (state, #[])
          else
            processPeerDecoderStreamChunk state streamId rest
      | _ =>
        let stream :=
          { stream with
              role := .ignored
              typeDecoded := true
              typeBytes := ByteArray.empty
              closed := fin }
        pure (putUni state stream, #[])
  else
    match stream.role with
    | .control =>
      if fin then
        throw (connectionFailure .h3ClosedCriticalStream
          "the peer closed its control stream")
      else
        processControlStreamChunk state streamId chunk
    | .qpackEncoder =>
      if fin then
        throw (connectionFailure .h3ClosedCriticalStream
          "the peer closed its QPACK encoder stream")
      else
        handlePeerEncoderChunk state chunk
    | .qpackDecoder =>
      if fin then
        throw (connectionFailure .h3ClosedCriticalStream
          "the peer closed its QPACK decoder stream")
      else
        processPeerDecoderStreamChunk state streamId chunk
    | .ignored =>
      let stream := if fin then { stream with closed := true } else stream
      pure (putUni state stream, #[])
    | .pending =>
      if fin then
        throw (connectionFailure .h3StreamCreationError
          s!"peer unidirectional stream {streamId} ended before its type was decoded")
      else
        pure (state, #[])
    | .push =>
      throw (connectionFailure .h3IdError
        "a server push stream is not permitted without a MAX_PUSH_ID")

/-! ## Stream dispatch, reset, STOP_SENDING, and cancellation -/

private def handleStreamData (state : State) (streamId : Nat) (chunk : ByteArray)
    (fin : Bool) : Except StepError (State × Array Action) := do
  if isCriticalLocalId state streamId then
    throw (connectionFailure .h3ClosedCriticalStream
      s!"client critical stream {streamId} was closed or received peer data")
  else
    match streamId % 4 with
    | 0 => handleRequestStreamData state streamId chunk fin
    | 1 =>
      throw (connectionFailure .h3StreamCreationError
        s!"server-initiated bidirectional stream {streamId} is not permitted")
    | 2 =>
      throw (connectionFailure .h3StreamCreationError
        s!"peer sent data on client-initiated unidirectional stream {streamId}")
    | _ => handlePeerUniStreamData state streamId chunk fin

private def handleStreamOpened (state : State) (streamId : Nat) :
    Except StepError (State × Array Action) := do
  if streamId % 4 == 1 then
    throw (connectionFailure .h3StreamCreationError
      s!"server-initiated bidirectional stream {streamId} is not permitted")
  else if streamId % 4 == 3 then
    match state.inboundUni.toList.find? (fun stream => stream.streamId == streamId) with
    | some _ => pure (state, #[])
    | none =>
      let stream : InboundStream := { streamId := streamId }
      pure (putUni state stream, #[])
  else
    pure (state, #[])

private def handleStreamResetStop (state : State) (streamId : Nat) (isReset : Bool)
    (code : Nat) : Except StepError (State × Array Action) := do
  if isCriticalLocalId state streamId || isCriticalPeerId state streamId then
    throw (connectionFailure .h3ClosedCriticalStream
      s!"critical stream {streamId} was closed by the peer")
  else
    match streamId % 4 with
    | 0 =>
      match state.request? streamId with
      | none => pure (state, #[])
      | some _ =>
        let state ← cancelQpackStream state streamId
        let state := removeRequest state streamId
        let outcome :=
          if isReset then Request.RequestOutcome.streamReset (Error.Code.ofNat code)
          else Request.RequestOutcome.stopSending (Error.Code.ofNat code)
        pure (state, #[Action.requestComplete streamId outcome])
    | 1 =>
      throw (connectionFailure .h3StreamCreationError
        s!"server-initiated bidirectional stream {streamId} is not permitted")
    | 2 => pure (state, #[])
    | _ =>
      match state.inboundUni.toList.find? (fun stream => stream.streamId == streamId) with
      | none => pure (state, #[])
      | some stream =>
        if stream.role == .ignored || stream.role == .pending then
          if stream.role == .ignored then
            pure (putUni state { stream with closed := true }, #[])
          else
            pure (state, #[])
        else
          throw (connectionFailure .h3ClosedCriticalStream
            s!"critical stream {streamId} was closed by the peer")

private def handleCancel (state : State) (streamId : Nat) (isDeadline : Bool) :
    Except StepError (State × Array Action) := do
  match state.request? streamId with
  | none => pure (state, #[])
  | some _ =>
    let state ← cancelQpackStream state streamId
    let state := removeRequest state streamId
    let outcome :=
      if isDeadline then Request.RequestOutcome.deadline
      else Request.RequestOutcome.cancelled
    let code : Error.Code := .h3RequestCancelled
    pure (state, #[
      Action.resetStream streamId code,
      Action.stopSending streamId code,
      Action.requestComplete streamId outcome ])

/-! ## Request submission and request body -/

private def handleSubmit (state : State) (request : Request.Request) :
    Except StepError (State × Array Action) := do
  let streamId := state.nextBidi
  match state.peerGoAwayId with
  | some lastStreamId =>
    if streamId > lastStreamId then
      throw (localFailure .h3RequestRejected
        s!"request stream {streamId} is above the GOAWAY last stream {lastStreamId}")
  | none => pure ()
  match Request.validate request state.peerMaxFieldSectionSize with
  | .error error => throw (localFailure (Field.Error.h3Code error) (Field.Error.describe error))
  | .ok validated =>
    let payload ←
      match Qpack.Encoder.encodeFieldSection validated.fields with
      | .error error => throw (localFailure (encoderError error).code (encoderError error).detail)
      | .ok bytes => pure bytes
    let headersBytes ←
      match Frame.encode (Frame.headers payload) state.config.maxFrameSize with
      | .error error =>
        let mapped := frameError error
        throw (localFailure mapped.code mapped.detail)
      | .ok bytes => pure bytes
    let (headersFin, bodyActions, requestFinSent) ←
      if validated.incrementalBody then
        let initial := validated.body.getD ByteArray.empty
        let actions ←
          match dataFrameActions streamId initial false state.config.maxFrameSize with
          | .error error => throw (localFailure error.code error.detail)
          | .ok actions => pure actions
        pure (false, actions, false)
      else
        match validated.body with
        | none => pure (true, (#[] : Array Action), true)
        | some bodyBytes =>
          let actions ←
            match dataFrameActions streamId bodyBytes true state.config.maxFrameSize with
            | .error error => throw (localFailure error.code error.detail)
            | .ok actions => pure actions
          pure (false, actions, true)
    let entry : RequestStream :=
      { streamId := streamId
        method := validated.head.method
        requestFinSent := requestFinSent }
    let state :=
      { state with
        nextBidi := streamId + 4
        requests := state.requests.push entry }
    let actions : Array Action :=
      #[Action.openBidiStream streamId,
        Action.writeStream streamId headersBytes headersFin] ++ bodyActions
    pure (state, actions)

private def handleSendBody (state : State) (streamId : Nat) (bytes : ByteArray) (fin : Bool) :
    Except StepError (State × Array Action) := do
  match state.request? streamId with
  | none =>
    throw (localFailure .h3MessageError
      s!"sendBody named no active request stream {streamId}")
  | some request =>
    if request.requestFinSent then
      throw (localFailure .h3MessageError
        s!"request stream {streamId} has already ended")
    else
      let actions ←
        match dataFrameActions streamId bytes fin state.config.maxFrameSize with
        | .error error => throw (localFailure error.code error.detail)
        | .ok actions => pure actions
      let state := updateRequest state streamId
        (fun entry => { entry with requestFinSent := entry.requestFinSent || fin })
      pure (state, actions)

/-! ## Start, top-level event dispatch, and `step` -/

private def handleStart (state : State) : Except StepError (State × Array Action) := do
  if state.started then
    pure (state, #[])
  else
    match validateConfig state.config with
    | .error error => throw (StepError.local error)
    | .ok () =>
      let settings := advertisedSettings state.config
      let settingsFrame ←
        match Frame.settingsFrame settings with
        | .error error =>
          let mapped := frameError error
          throw (localFailure mapped.code mapped.detail)
        | .ok frame => pure frame
      let settingsBytes ←
        match Frame.encode settingsFrame state.config.maxFrameSize with
        | .error error =>
          let mapped := frameError error
          throw (localFailure mapped.code mapped.detail)
        | .ok bytes => pure bytes
      let typeControl ←
        match VarInt.encode 0x00 with
        | .ok bytes => pure bytes
        | .error error => throw (localFailure .h3FrameError (VarInt.Error.describe error))
      let typeEncoder ←
        match VarInt.encode 0x02 with
        | .ok bytes => pure bytes
        | .error error => throw (localFailure .h3FrameError (VarInt.Error.describe error))
      let typeDecoder ←
        match VarInt.encode 0x03 with
        | .ok bytes => pure bytes
        | .error error => throw (localFailure .h3FrameError (VarInt.Error.describe error))
      let controlId := state.nextUni
      let encoderId := controlId + 4
      let decoderId := controlId + 8
      let nextUni := controlId + 12
      let decoderState :=
        Qpack.Decoder.new
          state.config.localSettings.qpackMaxTableCapacity
          state.config.localSettings.qpackBlockedStreams
          state.config.localSettings.maxFieldSectionSize
      let next :=
        { state with
            started := true
            nextUni := nextUni
            localControlId := some controlId
            localQpackEncoderId := some encoderId
            localQpackDecoderId := some decoderId
            qpackDecoder := decoderState }
      let actions : Array Action := #[
        Action.openUniStream .control controlId,
        Action.writeStream controlId (typeControl ++ settingsBytes) false,
        Action.openUniStream .qpackEncoder encoderId,
        Action.writeStream encoderId typeEncoder false,
        Action.openUniStream .qpackDecoder decoderId,
        Action.writeStream decoderId typeDecoder false ]
      pure (next, actions)

private def handleEvent (state : State) (event : Event) : Except StepError (State × Array Action) := do
  match event with
  | .connectionError code detail =>
    let error : Error.ProtocolError := { code := code, detail := detail }
    let (failed, actions) := failAll state error
    pure (failed, #[Action.closeConnection code detail] ++ actions)
  | .transportClosed code detail =>
    let error : Error.ProtocolError := { code := code, detail := detail }
    pure (failAll state error)
  | .close =>
    let detail := "graceful application close"
    let error : Error.ProtocolError := { code := .h3NoError, detail := detail }
    let (failed, actions) := failAll state error
    pure (failed, #[Action.closeConnection .h3NoError detail] ++ actions)
  | .start => handleStart state
  | .submit request =>
    if !state.started then
      throw (localFailure .h3InternalError "event received before Event.start")
    else
      handleSubmit state request
  | .sendBody streamId bytes fin =>
    if !state.started then
      throw (localFailure .h3InternalError "event received before Event.start")
    else
      handleSendBody state streamId bytes fin
  | .streamOpened streamId =>
    if !state.started then
      throw (localFailure .h3InternalError "event received before Event.start")
    else
      handleStreamOpened state streamId
  | .streamData streamId chunk fin =>
    if !state.started then
      throw (localFailure .h3InternalError "event received before Event.start")
    else
      handleStreamData state streamId chunk fin
  | .streamFin streamId =>
    if !state.started then
      throw (localFailure .h3InternalError "event received before Event.start")
    else
      handleStreamData state streamId ByteArray.empty true
  | .streamClosed streamId =>
    if !state.started then
      throw (localFailure .h3InternalError "event received before Event.start")
    else
      handleStreamData state streamId ByteArray.empty true
  | .streamReset streamId code =>
    if !state.started then
      throw (localFailure .h3InternalError "event received before Event.start")
    else
      handleStreamResetStop state streamId true code
  | .stopSending streamId code =>
    if !state.started then
      throw (localFailure .h3InternalError "event received before Event.start")
    else
      handleStreamResetStop state streamId false code
  | .cancel streamId =>
    if !state.started then
      throw (localFailure .h3InternalError "event received before Event.start")
    else
      handleCancel state streamId false
  | .deadline streamId =>
    if !state.started then
      throw (localFailure .h3InternalError "event received before Event.start")
    else
      handleCancel state streamId true

/-- Apply one event deterministically. A local caller-contract refusal returns `.error` and
leaves the connection unchanged; a connection failure or graceful close returns the closed
state and the `closeConnection` (where applicable) plus every active request's terminal
`requestComplete` action. -/
def step (state : State) (event : Event) :
    Except Error.ProtocolError (State × Array Action) :=
  if state.closed then
    .ok (state, #[])
  else
    match handleEvent state event with
    | .error (.local error) => .error error
    | .error (.connection error) =>
      let (failed, actions) := failAll state error
      .ok (failed, #[Action.closeConnection error.code error.detail] ++ actions)
    | .ok (next, actions) =>
      if next.closed then
        .ok (next, actions)
      else
        match flushDecoderStream next actions with
        | .error (.local error) => .error error
        | .error (.connection error) =>
          let (failed, actions) := failAll next error
          .ok (failed, #[Action.closeConnection error.code error.detail] ++ actions)
        | .ok result => .ok result

end Connection

end Http.H3

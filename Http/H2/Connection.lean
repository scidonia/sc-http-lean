/-
  The HTTP/2 protocol work over the caller's `Carrier`: the client preface, the SETTINGS exchange,
  and frame reads and writes.

  These functions are stateless frame utilities, not a connection object. `Stream` drives one
  stream through them, and `Multiplexer` owns the connection-level coordination — its single
  reader, its serialized writer and its per-stream state — over the same helpers. Because the
  helpers keep no state of their own, a caller that already established an h2c or an `https`
  connection sees the same functions.

  The client sends the 24-octet connection preface followed by its SETTINGS, and nothing else,
  before it reads the server's SETTINGS. Its SETTINGS carries only `ENABLE_PUSH: 0`, because
  this exchange cannot accept a pushed stream and because RFC 9113 §6.5.2 lets a client forbid
  push. Every server SETTINGS acknowledgement is written; a later SETTINGS frame is acknowledged
  too. The server's initial `SETTINGS_MAX_FRAME_SIZE` governs the request HEADERS frame, the only
  frame this exchange sends whose size is not fixed; a received frame is checked against this
  exchange's own advertised limit, the protocol default of 16,384 octets, because that is the
  value the client's SETTINGS leaves in force.
-/
import Http.H2.Exchange

namespace Http.H2

/-- The client connection preface (RFC 9113 §3.4). -/
def connectionPreface : ByteArray :=
  "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".toUTF8

/-- The parameters the client's initial SETTINGS frame carries: push disabled, and therefore the
protocol default for every other limit. -/
def clientSettings : Array Codec.Settings.Setting :=
  #[{ id := .enablePush, value := 0 }]

/-- The protocol's initial stream flow-control window (RFC 9113 §6.9.2): 65,535 octets, the value
a peer's `INITIAL_WINDOW_SIZE` overrides. -/
def defaultInitialWindowSize : Nat := 65535

/-- The limits the server's SETTINGS frame sets for what this exchange may send. The one-shot
exchange uses only `MAX_FRAME_SIZE`, because its single request is one HEADERS block and it
applies no flow control of its own; the multiplexer also uses `INITIAL_WINDOW_SIZE` to seed each
stream's send window and `MAX_CONCURRENT_STREAMS` to decide how many streams it may have open.
`MAX_CONCURRENT_STREAMS` has no protocol default, so `none` means the server has named no limit
and the client may keep as many streams open as its own configuration allows. -/
structure ServerSettings where
  /-- The largest frame payload the server accepts. -/
  maxFrameSize : Nat := Codec.defaultMaxFrameSize
  /-- The server's initial per-stream send window for a request body. -/
  initialWindowSize : Nat := defaultInitialWindowSize
  /-- The server's `MAX_CONCURRENT_STREAMS`, or `none` when its SETTINGS does not name one. -/
  maxConcurrentStreams : Option Nat := none

/-- Concatenate chunks in order with one allocation for the result. -/
def concatByteArrays (chunks : Array ByteArray) : ByteArray :=
  Id.run do
    let mut total := 0
    for chunk in chunks do
      total := total + chunk.size
    let mut out := ByteArray.emptyWithCapacity total
    for chunk in chunks do
      out := out ++ chunk
    return out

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

/-- A SETTINGS parameter a server must not send (RFC 9113 §6.5.2): a server cannot ask its
client to accept pushes. -/
def forbiddenSetting? (settings : Array Codec.Settings.Setting) : Option ProtocolError :=
  settings.findSome? fun setting =>
    match setting.id with
    | .enablePush => some (.forbiddenSetting .enablePush setting.value)
    | _ => none

/-- The server's `MAX_FRAME_SIZE`, or the protocol default when its SETTINGS does not name one.
The value is already range-checked by `Settings.decode`. -/
def maxFrameSizeOf (settings : Array Codec.Settings.Setting) : Nat :=
  settings.foldl (fun size setting =>
    match setting.id with
    | .maxFrameSize => setting.value.toNat
    | _ => size) Codec.defaultMaxFrameSize

/-- The server's `INITIAL_WINDOW_SIZE`, or the protocol default when its SETTINGS does not name
one. The value is already range-checked by `Settings.decode`. -/
def initialWindowSizeOf (settings : Array Codec.Settings.Setting) : Nat :=
  settings.foldl (fun size setting =>
    match setting.id with
    | .initialWindowSize => setting.value.toNat
    | _ => size) defaultInitialWindowSize

/-- The server's `MAX_CONCURRENT_STREAMS`, or `none` when its SETTINGS does not name one. The
value is already range-checked by `Settings.decode`. -/
def maxConcurrentStreamsOf (settings : Array Codec.Settings.Setting) : Option Nat :=
  settings.foldl (fun limit setting =>
    match setting.id with
    | .maxConcurrentStreams => some setting.value.toNat
    | _ => limit) none

/-- A big-endian 32-bit integer from a fixed-size frame payload. -/
def readUInt32 (bytes : ByteArray) (offset : Nat) : UInt32 :=
  ((bytes.get! offset).toUInt32 <<< 24)
    ||| ((bytes.get! (offset + 1)).toUInt32 <<< 16)
    ||| ((bytes.get! (offset + 2)).toUInt32 <<< 8)
    ||| (bytes.get! (offset + 3)).toUInt32

/-- The refusal a GOAWAY frame carries: its error code and the last stream identifier the peer
processed. A payload shorter than the fixed part is a malformed frame payload, not a GOAWAY
value. -/
def goAwayRefusal (frame : Codec.Frame) : ProtocolError :=
  if frame.payload.size < 8 then
    .invalidFramePayload .goAway frame.payload.size
  else
    .goAway (readUInt32 frame.payload 4) (readUInt32 frame.payload 0 &&& Codec.maxStreamId)

/-- Check the rules `Codec.decode` applies to a received frame, without copying its payload
back into a second byte array. -/
private def validateFrame (frame : Codec.Frame) : Except ProtocolError Unit := do
  match Codec.validateStreamId frame.frameType frame.streamId with
  | .error error => throw (.malformedFrame error)
  | .ok () => pure ()
  if frame.frameType == .settings then
    match Codec.validateSettingsPayload frame.flags frame.payload with
    | .error error => throw (.malformedFrame error)
    | .ok () => pure ()
  match Codec.applicationPayload? frame with
  | .error error => throw (.malformedFrame error)
  | .ok _ => pure ()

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

end Http.H2

/-
  The pure HTTP/2 protocol constants and frame validation: the client preface, the SETTINGS
  exchange values, the server-settings limits, and the received-frame validation rule.

  These functions are stateless protocol utilities, not a connection object. `Stream` and the
  pure connection core in `Multiplexer` use them. The caller's byte-level `Carrier` and the IO
  helpers that read and write frames over it live in `Http.H2Driver`.

  The client sends the 24-octet connection preface followed by its SETTINGS, and nothing else,
  before it reads the server's SETTINGS. Its SETTINGS carries only `ENABLE_PUSH: 0`, because
  neither route can accept a pushed stream and because RFC 9113 §6.5.2 lets a client forbid
  push. Every server SETTINGS acknowledgement is written; a later SETTINGS frame is acknowledged
  too. The server's initial `SETTINGS_MAX_FRAME_SIZE` bounds what the client may send and governs
  request HEADERS and DATA framing; a received frame is checked against the client's own
  advertised limit, the protocol default of 16,384 octets, because that is the value the client's
  SETTINGS leaves in force.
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

/-- The limits the server's SETTINGS frame sets for what this client may send. The one-shot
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
def validateFrame (frame : Codec.Frame) : Except ProtocolError Unit := do
  match Codec.validateStreamId frame.frameType frame.streamId with
  | .error error => throw (.malformedFrame error)
  | .ok () => pure ()
  if frame.frameType == .settings then
    match Codec.validateSettingsPayload frame.flags frame.payload with
    | .error error => throw (.malformedFrame error)
    | .ok () => pure ()
  match Codec.applicationPayloadRange?
      frame.frameType frame.flags frame.payload 0 frame.payload.size with
  | .error error => throw (.malformedFrame error)
  | .ok _ => pure ()

end Http.H2

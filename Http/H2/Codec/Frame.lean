/-
  HTTP/2 frames (RFC 9113 §4.1 and §6).

  A frame is a pure value: the type octet, the type-specific flags and the 31-bit stream
  identifier from the 9-octet header, plus the payload octets. The header's length is derived
  from the payload when encoding, so a value cannot carry a length that disagrees with its
  payload. Decoding is offset-based and returns the number of octets it consumed, so a caller
  reads a sequence of frames without a second framing layer.

  The codec refuses rather than repairs. A declared length above the caller's
  `maxFrameSize`, a stream identifier the frame's type forbids, a pad length that reaches
  through the payload, and a HEADERS priority field that does not fit are typed errors. The
  reserved header bit is read as zero: RFC 9113 §4.1 requires a receiver to ignore it, so a
  sender that sets it does not change the stream identifier this codec reports, while
  `encode` refuses a stream identifier above 2^31 - 1 because that value cannot be written.

  Padding and the HEADERS priority field are part of the payload on the wire. `payload` keeps
  those octets exactly as received, and `applicationPayload?` strips them; that keeps
  re-encoding a decoded frame byte-identical while giving a consumer the DATA octets, the
  field block, or the PUSH_PROMISE promised stream identifier followed by its field-block
  fragment. SETTINGS payload structure is checked here for length and acknowledgement;
  `Http.H2.Codec.Settings` decodes the individual parameters.

  A frame's type-specific rules follow the wire code, not the constructor that carries it: a
  value built as `.unknown` with a recognized code is validated as that type, so a
  recognized code meets every rule it defines. A code no frame type defines keeps its
  payload opaque, as RFC 9113 §4.1 requires an unknown type to be ignored.
-/
namespace Http.H2.Codec

/-- A frame type (RFC 9113 §6). An unrecognized type octet is kept, because RFC 9113 requires
an unknown type to be ignored rather than refused. -/
inductive FrameType where
  | data
  | headers
  | priority
  | rstStream
  | settings
  | pushPromise
  | ping
  | goAway
  | windowUpdate
  | continuation
  | unknown (code : UInt8)
  deriving Repr, BEq, DecidableEq

namespace FrameType

/-- The type octet this frame type writes. -/
def toCode : FrameType → UInt8
  | .data => 0x0
  | .headers => 0x1
  | .priority => 0x2
  | .rstStream => 0x3
  | .settings => 0x4
  | .pushPromise => 0x5
  | .ping => 0x6
  | .goAway => 0x7
  | .windowUpdate => 0x8
  | .continuation => 0x9
  | .unknown code => code

/-- The frame type a received octet names. -/
def ofCode (code : UInt8) : FrameType :=
  match code.toNat with
  | 0 => .data
  | 1 => .headers
  | 2 => .priority
  | 3 => .rstStream
  | 4 => .settings
  | 5 => .pushPromise
  | 6 => .ping
  | 7 => .goAway
  | 8 => .windowUpdate
  | 9 => .continuation
  | _ => .unknown code

end FrameType

/-- The flags octet. A flag's meaning is type-specific: `END_STREAM` and `ACK` are both bit 0
of their own frame types, and an undefined flag is carried unchanged so a consumer can apply
the type's own rules. -/
structure Flags where
  raw : UInt8
  deriving Repr, BEq, DecidableEq

namespace Flags

def none : Flags := ⟨0x00⟩

/-- `END_STREAM` on DATA and HEADERS (RFC 9113 §6.1, §6.2). -/
def endStream : Flags := ⟨0x01⟩

/-- `ACK` on SETTINGS and PING (RFC 9113 §6.5, §6.7). -/
def ack : Flags := ⟨0x01⟩

/-- `END_HEADERS` on HEADERS, PUSH_PROMISE and CONTINUATION. -/
def endHeaders : Flags := ⟨0x04⟩

/-- `PADDED` on DATA, HEADERS and PUSH_PROMISE (RFC 9113 §6.1, §6.2, §6.6). -/
def padded : Flags := ⟨0x08⟩

/-- `PRIORITY` on HEADERS. -/
def priority : Flags := ⟨0x20⟩

/-- Whether every bit of `bit` is set in `flags`. -/
def has (flags bit : Flags) : Bool := (flags.raw &&& bit.raw) == bit.raw

def union (a b : Flags) : Flags := ⟨a.raw ||| b.raw⟩

end Flags

/-- A frame as a value. `payload` holds the payload octets exactly as they appear on the wire,
including a pad length, padding, and a HEADERS priority field when the flags announce them. -/
structure Frame where
  frameType : FrameType
  flags : Flags
  streamId : UInt32
  payload : ByteArray
  deriving BEq

/-- The 9-octet frame header (RFC 9113 §4.1). `length` counts only the payload octets. -/
structure FrameHeader where
  length : Nat
  frameType : FrameType
  flags : Flags
  streamId : UInt32
  deriving Repr, BEq, DecidableEq

/-- Why a frame is not readable or not writable. -/
inductive FrameError where
  /-- The input ended before the nine header octets arrived. -/
  | incompleteHeader
  /-- The input ended before the announced payload arrived. -/
  | incompletePayload (declared available : Nat)
  /-- The declared payload length exceeds the caller's maximum frame size. -/
  | frameTooLarge (declared limit : Nat)
  /-- A stream-level frame names stream 0, or a connection-level frame names a stream. -/
  | invalidStreamId (frameType : FrameType) (streamId : UInt32)
  /-- A pad length reaches the whole payload, or the payload has no pad length octet. -/
  | invalidPadding (padLength available : Nat)
  /-- The `PRIORITY` flag is set but the five priority octets do not fit. -/
  | invalidPriorityField
  /-- A SETTINGS payload is not a sequence of six-octet parameters. -/
  | invalidSettingsPayload (length : Nat)
  /-- A SETTINGS acknowledgement carried a payload. -/
  | invalidSettingsAck (length : Nat)
  deriving Repr, BEq

/-- The default maximum frame size (RFC 9113 §6.5.2). A connection that negotiated a larger
`SETTINGS_MAX_FRAME_SIZE` passes that value instead. -/
def defaultMaxFrameSize : Nat := 16384

/-- The largest payload a frame header can announce: 24 bits. -/
def maxFramePayload : Nat := 0xffffff

/-- The largest stream identifier the 31-bit field holds. -/
def maxStreamId : UInt32 := 0x7fffffff

/-- A DATA, HEADERS, PRIORITY, RST_STREAM, PUSH_PROMISE or CONTINUATION frame addresses one
stream, so its identifier is non-zero (RFC 9113 §4.1). -/
def streamFrame (frameType : FrameType) : Bool :=
  match frameType with
  | .data | .headers | .priority | .rstStream | .pushPromise | .continuation => true
  | _ => false

/-- A SETTINGS, PING or GOAWAY frame applies to the connection, so its stream identifier is
zero (RFC 9113 §4.1). -/
def connectionFrame (frameType : FrameType) : Bool :=
  match frameType with
  | .settings | .ping | .goAway => true
  | _ => false

/-- Check the frame type's stream-identifier rule. The rule follows the wire code, so a
recognized code carried as `.unknown` is checked as that type and the error names it. -/
def validateStreamId (frameType : FrameType) (streamId : UInt32) :
    Except FrameError Unit :=
  let frameType := FrameType.ofCode frameType.toCode
  if streamId > maxStreamId then
    throw (.invalidStreamId frameType streamId)
  else if streamFrame frameType && streamId == 0 then
    throw (.invalidStreamId frameType streamId)
  else if connectionFrame frameType && streamId != 0 then
    throw (.invalidStreamId frameType streamId)
  else
    pure ()

/-- Check a SETTINGS payload of `size` octets: a non-acknowledgement carries whole six-octet
parameters, and an acknowledgement carries no payload (RFC 9113 §6.5). -/
private def validateSettingsLength (flags : Flags) (size : Nat) :
    Except FrameError Unit :=
  if Flags.has flags Flags.ack then
    if size != 0 then throw (.invalidSettingsAck size) else pure ()
  else if size % 6 != 0 then
    throw (.invalidSettingsPayload size)
  else
    pure ()

/-- Check the SETTINGS payload's structure: a non-acknowledgement carries whole six-octet
parameters, and an acknowledgement carries no payload (RFC 9113 §6.5). -/
def validateSettingsPayload (flags : Flags) (payload : ByteArray) :
    Except FrameError Unit :=
  validateSettingsLength flags payload.size

/-- The `[start, stop)` bounds of a frame's application payload relative to the wire payload
`bytes[payloadStart, payloadStart + payloadSize)`. The bounds strip a pad length and its
padding and a HEADERS priority field, checking the same framing rules as `applicationPayload?`
without copying any octets. The rules follow the wire code, so a recognized code carried as
`.unknown` is checked as that type; a genuinely unknown code keeps the whole payload. -/
def applicationPayloadRange? (frameType : FrameType) (flags : Flags)
    (bytes : ByteArray) (payloadStart payloadSize : Nat) :
    Except FrameError (Nat × Nat) := do
  let resolved := FrameType.ofCode frameType.toCode
  let mut start := 0
  let mut stop := payloadSize
  if resolved == .data || resolved == .headers
      || resolved == .pushPromise then
    if Flags.has flags Flags.padded then
      if payloadSize == 0 then throw (.invalidPadding 0 0)
      let padLength := (bytes.get! payloadStart).toNat
      if padLength >= payloadSize then throw (.invalidPadding padLength payloadSize)
      start := 1
      stop := payloadSize - padLength
  if resolved == .headers && Flags.has flags Flags.priority then
    if stop < start + 5 then throw .invalidPriorityField
    start := start + 5
  return (start, stop)

/-- The application payload: the DATA octets, the field block, or the PUSH_PROMISE promised
stream identifier followed by its field-block fragment, with a pad length and its padding,
and a HEADERS priority field, removed. The rules follow the wire code, so a recognized code
carried as `.unknown` is stripped as that type; a genuinely unknown code's payload is
returned whole. -/
def applicationPayload? (frame : Frame) : Except FrameError ByteArray := do
  let (start, stop) ← applicationPayloadRange?
    frame.frameType frame.flags frame.payload 0 frame.payload.size
  return frame.payload.extract start stop

private def readU24 (bytes : ByteArray) (offset : Nat) : Nat :=
  ((bytes.get! offset).toNat <<< 16)
    ||| ((bytes.get! (offset + 1)).toNat <<< 8)
    ||| (bytes.get! (offset + 2)).toNat

private def readU32 (bytes : ByteArray) (offset : Nat) : UInt32 :=
  ((bytes.get! offset).toUInt32 <<< 24)
    ||| ((bytes.get! (offset + 1)).toUInt32 <<< 16)
    ||| ((bytes.get! (offset + 2)).toUInt32 <<< 8)
    ||| (bytes.get! (offset + 3)).toUInt32

/-- Write the 9-octet header for `frame` at the end of `out`, deriving the length from its
payload. -/
private def writeHeader (out : ByteArray) (frame : Frame) : ByteArray :=
  let length := frame.payload.size.toUInt32
  let streamId := frame.streamId &&& maxStreamId
  let out := out.push (length >>> 16).toUInt8
  let out := out.push (length >>> 8).toUInt8
  let out := out.push length.toUInt8
  let out := out.push frame.frameType.toCode
  let out := out.push frame.flags.raw
  let out := out.push (streamId >>> 24).toUInt8
  let out := out.push (streamId >>> 16).toUInt8
  let out := out.push (streamId >>> 8).toUInt8
  out.push streamId.toUInt8

/-- Read the 9-octet frame header at `offset`. The reserved bit is masked out, as RFC 9113
§4.1 requires a receiver to ignore it. -/
def decodeHeader (bytes : ByteArray) (offset : Nat := 0) : Except FrameError FrameHeader := do
  if bytes.size < offset + 9 then throw .incompleteHeader
  let length := readU24 bytes offset
  let frameType := FrameType.ofCode (bytes.get! (offset + 3))
  let flags : Flags := ⟨bytes.get! (offset + 4)⟩
  let streamId := readU32 bytes (offset + 5) &&& maxStreamId
  return ⟨length, frameType, flags, streamId⟩

/-- Encode one frame. The payload may be at most `maxFrameSize` octets, at most the 24-bit
length field's range, and the stream identifier must fit the 31-bit field. Any structural
padding, priority, or SETTINGS requirement is checked before bytes are produced, and those
checks follow the type's wire code: a recognized code carried as `.unknown` is validated as
that type while its own octet is written. -/
def encode (frame : Frame) (maxFrameSize : Nat := defaultMaxFrameSize) :
    Except FrameError ByteArray := do
  let frameType := FrameType.ofCode frame.frameType.toCode
  validateStreamId frameType frame.streamId
  if frame.payload.size > maxFramePayload then
    throw (.frameTooLarge frame.payload.size maxFramePayload)
  if frame.payload.size > maxFrameSize then
    throw (.frameTooLarge frame.payload.size maxFrameSize)
  if frameType == .settings then
    validateSettingsPayload frame.flags frame.payload
  let _ ← applicationPayloadRange?
    frame.frameType frame.flags frame.payload 0 frame.payload.size
  let out := ByteArray.emptyWithCapacity (9 + frame.payload.size)
  let out := writeHeader out frame
  return out ++ frame.payload

/-- Read one frame at `offset`, returning it with the octets consumed. The declared length is
checked against `maxFrameSize` before the payload is sliced, so an oversized announcement is
refused even when the input is truncated. -/
def decode (bytes : ByteArray) (offset : Nat := 0)
    (maxFrameSize : Nat := defaultMaxFrameSize) :
    Except FrameError (Frame × Nat) := do
  let header ← decodeHeader bytes offset
  if header.length > maxFrameSize then
    throw (.frameTooLarge header.length maxFrameSize)
  let available := bytes.size - (offset + 9)
  if bytes.size < offset + 9 + header.length then
    throw (.incompletePayload header.length available)
  validateStreamId header.frameType header.streamId
  if header.frameType == .settings then
    validateSettingsLength header.flags header.length
  let _ ← applicationPayloadRange?
    header.frameType header.flags bytes (offset + 9) header.length
  let payload := bytes.extract (offset + 9) (offset + 9 + header.length)
  let frame : Frame := ⟨header.frameType, header.flags, header.streamId, payload⟩
  return (frame, offset + 9 + header.length)

end Http.H2.Codec

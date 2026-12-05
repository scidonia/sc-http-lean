/-
  HTTP/2 SETTINGS parameters (RFC 9113 §6.5).

  A SETTINGS payload is a sequence of six-octet parameters: a 16-bit identifier and a 32-bit
  value. `Http.H2.Codec.Frame` checks the frame-level rules (the type, the acknowledgement's
  empty payload, and a payload that is a whole number of parameters); this module decodes the
  parameters themselves and reports the values RFC 9113 requires a receiver to refuse:
  `ENABLE_PUSH` outside 0 and 1, `INITIAL_WINDOW_SIZE` above 2^31 - 1, and `MAX_FRAME_SIZE`
  outside 2^14 through 2^24 - 1. A parameter this codec does not know is kept, because a
  receiver must ignore it.

  Encoding validates the same values, so this module cannot emit a parameter the peer would
  have to refuse.
-/
import Http.H2.Codec.Frame

namespace Http.H2.Codec
namespace Settings

/-- A SETTINGS parameter identifier (RFC 9113 §6.5.2). An unknown identifier is kept with its
value. -/
inductive SettingId where
  | headerTableSize
  | enablePush
  | maxConcurrentStreams
  | initialWindowSize
  | maxFrameSize
  | maxHeaderListSize
  | unknown (id : UInt16)
  deriving Repr, BEq, DecidableEq

namespace SettingId

def toUInt16 : SettingId → UInt16
  | .headerTableSize => 1
  | .enablePush => 2
  | .maxConcurrentStreams => 3
  | .initialWindowSize => 4
  | .maxFrameSize => 5
  | .maxHeaderListSize => 6
  | .unknown id => id

def ofUInt16 (id : UInt16) : SettingId :=
  match id with
  | 1 => .headerTableSize
  | 2 => .enablePush
  | 3 => .maxConcurrentStreams
  | 4 => .initialWindowSize
  | 5 => .maxFrameSize
  | 6 => .maxHeaderListSize
  | id => .unknown id

end SettingId

/-- One SETTINGS parameter. -/
structure Setting where
  id : SettingId
  value : UInt32
  deriving Repr, BEq, DecidableEq

/-- Why a SETTINGS frame or parameter list is not acceptable. -/
inductive SettingsError where
  /-- The frame is not a SETTINGS frame. -/
  | notSettings (frameType : FrameType)
  /-- The frame names a stream; SETTINGS applies to the connection. -/
  | invalidStreamId (streamId : UInt32)
  /-- The payload is not a whole number of six-octet parameters. -/
  | invalidLength (length : Nat)
  /-- An acknowledgement carried a payload. -/
  | ackWithPayload (length : Nat)
  /-- `ENABLE_PUSH` is neither 0 nor 1. -/
  | invalidEnablePush (value : UInt32)
  /-- `INITIAL_WINDOW_SIZE` exceeds 2^31 - 1. -/
  | invalidInitialWindowSize (value : UInt32)
  /-- `MAX_FRAME_SIZE` is outside 2^14 through 2^24 - 1. -/
  | invalidMaxFrameSize (value : UInt32)
  deriving Repr, BEq

private def readU16 (bytes : ByteArray) (offset : Nat) : UInt16 :=
  ((bytes.get! offset).toUInt16 <<< 8) ||| (bytes.get! (offset + 1)).toUInt16

private def readU32 (bytes : ByteArray) (offset : Nat) : UInt32 :=
  ((bytes.get! offset).toUInt32 <<< 24)
    ||| ((bytes.get! (offset + 1)).toUInt32 <<< 16)
    ||| ((bytes.get! (offset + 2)).toUInt32 <<< 8)
    ||| (bytes.get! (offset + 3)).toUInt32

private def u16Bytes (n : UInt16) : ByteArray :=
  ByteArray.mk #[(n >>> 8).toUInt8, n.toUInt8]

private def u32Bytes (n : UInt32) : ByteArray :=
  ByteArray.mk #[(n >>> 24).toUInt8, (n >>> 16).toUInt8, (n >>> 8).toUInt8, n.toUInt8]

/-- Check a value against the constraint of the identifier as it appears on the wire. The
constraint is selected from the wire identifier, so an `.unknown` constructor carrying a
known identifier cannot bypass it. -/
private def validateValue (wireId : UInt16) (value : UInt32) : Except SettingsError Unit :=
  match SettingId.ofUInt16 wireId with
  | .enablePush =>
    if value > 1 then throw (.invalidEnablePush value) else pure ()
  | .initialWindowSize =>
    if value > maxStreamId then throw (.invalidInitialWindowSize value) else pure ()
  | .maxFrameSize =>
    if value < defaultMaxFrameSize.toUInt32 || value > maxFramePayload.toUInt32 then
      throw (.invalidMaxFrameSize value)
    else
      pure ()
  | _ => pure ()

/-- Decode a SETTINGS frame's parameters. An acknowledgement decodes to no parameters. -/
def decode (frame : Frame) : Except SettingsError (Array Setting) := do
  if frame.frameType != .settings then throw (.notSettings frame.frameType)
  if frame.streamId != 0 then throw (.invalidStreamId frame.streamId)
  if Flags.has frame.flags Flags.ack then
    if frame.payload.size != 0 then throw (.ackWithPayload frame.payload.size)
    return #[]
  if frame.payload.size % 6 != 0 then throw (.invalidLength frame.payload.size)
  let mut settings : Array Setting := #[]
  for i in [:frame.payload.size / 6] do
    let offset := i * 6
    let wireId := readU16 frame.payload offset
    let id := SettingId.ofUInt16 wireId
    let value := readU32 frame.payload (offset + 2)
    validateValue wireId value
    settings := settings.push ⟨id, value⟩
  return settings

/-- Encode a SETTINGS payload, refusing a value the peer would have to reject. -/
def encode (settings : Array Setting) : Except SettingsError ByteArray := do
  let mut out := ByteArray.empty
  for setting in settings do
    let wireId := setting.id.toUInt16
    validateValue wireId setting.value
    out := out ++ u16Bytes wireId ++ u32Bytes setting.value
  return out

/-- A SETTINGS frame carrying `settings`. -/
def frame (settings : Array Setting) : Except SettingsError Frame := do
  let payload ← encode settings
  return ⟨.settings, Flags.none, 0, payload⟩

/-- A SETTINGS acknowledgement frame. -/
def ackFrame : Frame := ⟨.settings, Flags.ack, 0, ByteArray.empty⟩

end Settings
end Http.H2.Codec

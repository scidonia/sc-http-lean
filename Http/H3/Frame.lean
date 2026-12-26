/-
  HTTP/3 frames (RFC 9114 §7.1 and §7.2).

  A frame is a variable-length type, a variable-length payload length and the payload octets,
  carried on a QUIC stream. There are no flags and no stream identifier in the frame header:
  RFC 9114 moved the stream role into the stream's own unidirectional or bidirectional
  direction, so role rules are a function of the stream kind the frame arrived on.

  The codec refuses what RFC 9114 requires:

  * The reserved HTTP/2-only frame types 0x02, 0x06, 0x08 and 0x09 are refused as
    `reservedFrameType`, mapped to `H3_FRAME_UNEXPECTED` (RFC 9114 §7.2.8 and §11.2.1).
  * A declared payload length above the caller's `maxFrameSize` is refused as `frameTooLarge`,
    mapped to `H3_EXCESSIVE_LOAD`, before the payload is looked for or sliced.
  * A known frame whose payload is malformed — a SETTINGS payload that is not a sequence of
    distinct defined identifier-value pairs, a GOAWAY or CANCEL_PUSH or MAX_PUSH_ID payload that
    is not exactly one variable-length integer, a PUSH_PROMISE payload without its push
    identifier — is refused by `decode` with a typed error whose `h3Code` is the RFC 9114 code
    for that failure (`H3_SETTINGS_ERROR`, `H3_FRAME_ERROR` or `H3_ID_ERROR`).
  * A GOAWAY identifier whose low two bits are not zero, which is not a client-initiated
    bidirectional stream identifier, is `invalidGoAwayId`, mapped to `H3_ID_ERROR`.

  An extension frame type this module does not define keeps its type code and payload exactly
  as received and is returned without error, because RFC 9114 requires an unknown frame type to
  be ignored rather than refused. `FrameType.allowedOn` and `validateOnStream` state and check
  which frame types RFC 9114 permits on a request stream and on an endpoint's control stream;
  unknown frame types are allowed on any stream so an extension can be ignored. Encoding
  validates the same payload and type rules, and derives the length from the payload so a value
  cannot carry a length that disagrees with its payload.
-/
import Http.H3.VarInt
import Http.H3.Error
import Http.H3.Settings

namespace Http.H3

namespace Frame

/-- A frame type (RFC 9114 §7.2). The four HTTP/2-only types 0x02, 0x06, 0x08 and 0x09 are kept
as `.reservedHttp2` so a refusal can name the code, and any other unrecognized type is kept as
`.unknown`, because RFC 9114 requires an unknown frame type to be ignored. -/
inductive FrameType where
  /-- `DATA` (0x00): request or response body octets. -/
  | data
  /-- `HEADERS` (0x01): an encoded field section. -/
  | headers
  /-- `CANCEL_PUSH` (0x03): cancel a server push. -/
  | cancelPush
  /-- `SETTINGS` (0x04): connection settings. -/
  | settings
  /-- `PUSH_PROMISE` (0x05): a promised request on a request stream. -/
  | pushPromise
  /-- `GOAWAY` (0x07): the last request stream that might be processed. -/
  | goAway
  /-- `MAX_PUSH_ID` (0x0d): the largest push identifier the client will accept. -/
  | maxPushId
  /-- A frame type HTTP/2 defined that RFC 9114 reserves (0x02, 0x06, 0x08, 0x09). -/
  | reservedHttp2 (code : Nat)
  /-- A frame type outside the defined set, carried unchanged. -/
  | unknown (code : Nat)
  deriving Repr, BEq, DecidableEq

/-- The stream kind a frame arrives on, which decides which frame types RFC 9114 permits. -/
inductive StreamKind where
  /-- A request or response stream (a client-initiated bidirectional stream). -/
  | request
  /-- An endpoint's unidirectional control stream. -/
  | control
  deriving Repr, BEq, DecidableEq

namespace StreamKind

/-- The diagnostic name of the stream kind. -/
def name : StreamKind → String
  | .request => "request"
  | .control => "control"

end StreamKind

namespace FrameType

/-- The numeric value of the frame type on the wire. -/
def toNat : FrameType → Nat
  | .data => 0x00
  | .headers => 0x01
  | .cancelPush => 0x03
  | .settings => 0x04
  | .pushPromise => 0x05
  | .goAway => 0x07
  | .maxPushId => 0x0d
  | .reservedHttp2 code => code
  | .unknown code => code

/-- Whether `code` is one of the HTTP/2-only frame types RFC 9114 §7.2.8 reserves: 0x02,
0x06, 0x08 and 0x09. -/
def isReservedHttp2 (code : Nat) : Bool :=
  code == 0x02 || code == 0x06 || code == 0x08 || code == 0x09

/-- The frame type a numeric value names. -/
def ofNat (code : Nat) : FrameType :=
  match code with
  | 0 => .data
  | 1 => .headers
  | 3 => .cancelPush
  | 4 => .settings
  | 5 => .pushPromise
  | 7 => .goAway
  | 13 => .maxPushId
  | 2 => .reservedHttp2 2
  | 6 => .reservedHttp2 6
  | 8 => .reservedHttp2 8
  | 9 => .reservedHttp2 9
  | _ => .unknown code

/-- The wire spelling of the frame type, or a diagnostic name for a reserved or unknown code. -/
def name : FrameType → String
  | .data => "DATA"
  | .headers => "HEADERS"
  | .cancelPush => "CANCEL_PUSH"
  | .settings => "SETTINGS"
  | .pushPromise => "PUSH_PROMISE"
  | .goAway => "GOAWAY"
  | .maxPushId => "MAX_PUSH_ID"
  | .reservedHttp2 code => s!"RESERVED({Http.H3.Error.hexNat code})"
  | .unknown code => s!"UNKNOWN({Http.H3.Error.hexNat code})"

/-- Whether RFC 9114 permits `frameType` on a stream of `kind`. DATA, HEADERS and PUSH_PROMISE
belong to a request stream; SETTINGS, CANCEL_PUSH, GOAWAY and MAX_PUSH_ID belong to a control
stream; reserved HTTP/2 types are permitted nowhere, and an unknown extension type is allowed
anywhere so a receiver can ignore it as RFC 9114 requires. The answer follows the wire code, so
a recognized code carried as `.unknown` is judged as that type. -/
def allowedOn (frameType : FrameType) (kind : StreamKind) : Bool :=
  match FrameType.ofNat frameType.toNat with
  | .data | .headers | .pushPromise => kind == .request
  | .cancelPush | .settings | .goAway | .maxPushId => kind == .control
  | .reservedHttp2 _ => false
  | .unknown _ => true

end FrameType

/-- A frame as a value. `payload` holds the payload octets exactly as received; the length
written on the wire is derived from the payload, so a value cannot carry a disagreeing length. -/
structure Frame where
  /-- The frame type. -/
  frameType : FrameType
  /-- The payload octets exactly as they appear after the header. -/
  payload : ByteArray
  deriving BEq

/-- The parsed frame header: the type and the payload length. -/
structure FrameHeader where
  /-- The frame type. -/
  frameType : FrameType
  /-- The payload length in octets. -/
  length : Nat
  deriving Repr, BEq, DecidableEq

/-- Why a frame is not readable or not writable. Every variant maps to an HTTP/3 error code
through `h3Code`. -/
inductive Error where
  /-- The input ended before the type or length variable-length integer arrived. -/
  | incompleteHeader (error : VarInt.Error)
  /-- The input ended before the announced payload arrived. -/
  | incompletePayload (declared available : Nat)
  /-- The declared payload length exceeds the caller's maximum frame size. -/
  | frameTooLarge (declared limit : Nat)
  /-- The frame type is one of the reserved HTTP/2-only types. -/
  | reservedFrameType (code : Nat)
  /-- The frame type is not permitted on a stream of this kind. -/
  | unexpectedOnStream (frameType : FrameType) (kind : StreamKind)
  /-- A payload decoder was given a frame of a different type. -/
  | wrongFrameType (expected actual : FrameType)
  /-- A known frame's payload is not in the format its type defines. -/
  | malformedPayload (frameType : FrameType) (detail : String)
  /-- A GOAWAY identifier is not a client-initiated bidirectional stream identifier. -/
  | invalidGoAwayId (streamId : Nat)
  /-- A SETTINGS payload failed the SETTINGS rules; its own `h3Code` is preserved. -/
  | settings (error : Settings.Error)
  /-- A variable-length integer inside a payload or header could not be encoded. -/
  | varInt (error : VarInt.Error)
  deriving Repr, BEq

namespace Error

/-- The HTTP/3 error code the failure maps to. -/
def h3Code : Error → Http.H3.Error.Code
  | .incompleteHeader _ => .h3FrameError
  | .incompletePayload _ _ => .h3FrameError
  | .frameTooLarge _ _ => .h3ExcessiveLoad
  | .reservedFrameType _ => .h3FrameUnexpected
  | .unexpectedOnStream _ _ => .h3FrameUnexpected
  | .wrongFrameType _ _ => .h3FrameUnexpected
  | .malformedPayload _ _ => .h3FrameError
  | .invalidGoAwayId _ => .h3IdError
  | .settings error => Settings.Error.h3Code error
  | .varInt _ => .h3FrameError

/-- A one-line description of the failure. -/
def describe : Error → String
  | .incompleteHeader error =>
    s!"incomplete HTTP/3 frame header: {VarInt.Error.describe error}"
  | .incompletePayload declared available =>
    s!"HTTP/3 frame declared {declared} payload octets but only {available} are available"
  | .frameTooLarge declared limit =>
    s!"HTTP/3 frame payload {declared} octets exceeds the maximum {limit}"
  | .reservedFrameType code =>
    s!"reserved HTTP/2 frame type {Http.H3.Error.hexNat code} is forbidden in HTTP/3"
  | .unexpectedOnStream frameType kind =>
    s!"{FrameType.name frameType} is not permitted on a {StreamKind.name kind} stream"
  | .wrongFrameType expected actual =>
    s!"expected a {FrameType.name expected} frame but got {FrameType.name actual}"
  | .malformedPayload frameType detail =>
    s!"malformed {FrameType.name frameType} payload: {detail}"
  | .invalidGoAwayId streamId =>
    s!"GOAWAY stream identifier {streamId} is not a client-initiated bidirectional stream identifier"
  | .settings error => s!"SETTINGS payload error: {Settings.Error.describe error}"
  | .varInt error => s!"variable-length integer error: {VarInt.Error.describe error}"

end Error

instance : ToString Error := ⟨Error.describe⟩

/-- The default maximum payload length this codec accepts on decode and emits on encode. It is
a local receive bound, not a protocol constant: RFC 9114 has no fixed maximum frame size, and a
caller may pass a larger limit to `decode` and `encode`. -/
def defaultMaxFrameSize : Nat := 16384

/-- A parsed GOAWAY payload: the identifier of the last request stream that might be processed. -/
structure GoAway where
  /-- The last client-initiated bidirectional stream identifier, or 0 when none was processed. -/
  streamId : Nat
  deriving Repr, BEq, DecidableEq

/-- A parsed CANCEL_PUSH payload. -/
structure CancelPush where
  /-- The push identifier to cancel. -/
  pushId : Nat
  deriving Repr, BEq, DecidableEq

/-- A parsed MAX_PUSH_ID payload. -/
structure MaxPushId where
  /-- The largest push identifier the sender will accept. -/
  pushId : Nat
  deriving Repr, BEq, DecidableEq

/-- A parsed PUSH_PROMISE payload: the promised push identifier followed by the field section. -/
structure PushPromise where
  /-- The promised push identifier. -/
  pushId : Nat
  /-- The encoded field section octets that follow the push identifier. -/
  fieldSection : ByteArray
  deriving BEq

private def encodeVarInt (value : Nat) : Except Error ByteArray :=
  match VarInt.encode value with
  | .ok bytes => .ok bytes
  | .error error => .error (.varInt error)

private def decodeSingleVarInt (frameType : FrameType) (payload : ByteArray) :
    Except Error Nat :=
  match VarInt.decodeExact payload with
  | .ok value => .ok value
  | .error error => .error (.malformedPayload frameType (VarInt.Error.describe error))

private def decodePushPromisePayload (payload : ByteArray) : Except Error PushPromise := do
  let (pushId, afterId) ←
    match VarInt.decode payload 0 with
    | .ok result => pure result
    | .error error =>
      throw (.malformedPayload .pushPromise (VarInt.Error.describe error))
  return ⟨pushId, payload.extract afterId payload.size⟩

/-- The frame type resolved from its wire code, so a recognized code carried as `.unknown` is
validated as the type it names. -/
def resolvedType (frameType : FrameType) : FrameType :=
  FrameType.ofNat frameType.toNat

/-- Decode a frame header at `offset`, returning the header and the offset just past it. The
type and length are each variable-length integers; a reserved HTTP/2 type is refused as soon as
its code is read. -/
def decodeHeader (bytes : ByteArray) (offset : Nat := 0) :
    Except Error (FrameHeader × Nat) := do
  let (typeNat, afterType) ←
    match VarInt.decode bytes offset with
    | .ok result => pure result
    | .error error => throw (.incompleteHeader error)
  if FrameType.isReservedHttp2 typeNat then
    throw (.reservedFrameType typeNat)
  let (length, afterLength) ←
    match VarInt.decode bytes afterType with
    | .ok result => pure result
    | .error error => throw (.incompleteHeader error)
  return (⟨FrameType.ofNat typeNat, length⟩, afterLength)

/-- Encode a frame header for `frameType` with `length` payload octets. A reserved HTTP/2 type
or a length outside the variable-length integer range is refused. -/
def encodeHeader (frameType : FrameType) (length : Nat) : Except Error ByteArray := do
  let code := frameType.toNat
  if FrameType.isReservedHttp2 code then
    throw (.reservedFrameType code)
  let typeBytes ← encodeVarInt code
  let lengthBytes ← encodeVarInt length
  return typeBytes ++ lengthBytes

/-- Check a frame against the frame-type rules its payload must satisfy. A SETTINGS payload is
decoded into settings and checked for defined, distinct identifiers and valid values; GOAWAY,
CANCEL_PUSH and MAX_PUSH_ID carry exactly one variable-length integer; PUSH_PROMISE carries a
push identifier followed by field-section octets. DATA, HEADERS and extension payloads are
opaque to the frame codec. -/
private def validatePayload (frameType : FrameType) (payload : ByteArray) :
    Except Error Unit := do
  match FrameType.ofNat frameType.toNat with
  | .settings =>
    match Settings.decode payload with
    | .ok _ => pure ()
    | .error error => throw (.settings error)
  | .goAway =>
    let streamId ← decodeSingleVarInt .goAway payload
    if streamId % 4 != 0 then
      throw (.invalidGoAwayId streamId)
    else
      pure ()
  | .cancelPush =>
    let _ ← decodeSingleVarInt .cancelPush payload
    pure ()
  | .maxPushId =>
    let _ ← decodeSingleVarInt .maxPushId payload
    pure ()
  | .pushPromise =>
    let _ ← decodePushPromisePayload payload
    pure ()
  | .reservedHttp2 code => throw (.reservedFrameType code)
  | _ => pure ()

/-- A DATA frame carrying `payload` octets. -/
def data (payload : ByteArray) : Frame := ⟨.data, payload⟩

/-- A HEADERS frame carrying the encoded field section `payload`. -/
def headers (payload : ByteArray) : Frame := ⟨.headers, payload⟩

/-- A SETTINGS frame encoding `settings`. Duplicate, unknown or out-of-range settings are
refused by `Settings.encode`. -/
def settingsFrame (settings : Array Settings.Setting) : Except Error Frame := do
  match Settings.encode settings with
  | .ok payload => pure ⟨.settings, payload⟩
  | .error error => throw (.settings error)

/-- A GOAWAY frame naming `streamId` as the last request stream that might be processed. A
stream identifier whose low two bits are not zero is refused. -/
def goAwayFrame (streamId : Nat) : Except Error Frame := do
  if streamId % 4 != 0 then throw (.invalidGoAwayId streamId)
  let payload ← encodeVarInt streamId
  return ⟨.goAway, payload⟩

/-- A CANCEL_PUSH frame cancelling `pushId`. -/
def cancelPushFrame (pushId : Nat) : Except Error Frame := do
  let payload ← encodeVarInt pushId
  return ⟨.cancelPush, payload⟩

/-- A MAX_PUSH_ID frame advertising `pushId`. -/
def maxPushIdFrame (pushId : Nat) : Except Error Frame := do
  let payload ← encodeVarInt pushId
  return ⟨.maxPushId, payload⟩

/-- A PUSH_PROMISE frame promising `pushId` with the encoded field section `fieldSection`. -/
def pushPromiseFrame (pushId : Nat) (fieldSection : ByteArray) : Except Error Frame := do
  let idBytes ← encodeVarInt pushId
  return ⟨.pushPromise, idBytes ++ fieldSection⟩

private def requireType (expected : FrameType) (frame : Frame) : Except Error Unit :=
  let actual := resolvedType frame.frameType
  if actual.toNat != expected.toNat then
    throw (.wrongFrameType expected actual)
  else
    pure ()

/-- The payload of a DATA frame. -/
def decodeData (frame : Frame) : Except Error ByteArray := do
  requireType .data frame
  return frame.payload

/-- The encoded field section carried by a HEADERS frame. -/
def decodeHeaders (frame : Frame) : Except Error ByteArray := do
  requireType .headers frame
  return frame.payload

/-- The settings carried by a SETTINGS frame. -/
def decodeSettings (frame : Frame) : Except Error (Array Settings.Setting) := do
  requireType .settings frame
  match Settings.decode frame.payload with
  | .ok settings => pure settings
  | .error error => throw (.settings error)

/-- The parsed payload of a GOAWAY frame. -/
def decodeGoAway (frame : Frame) : Except Error GoAway := do
  requireType .goAway frame
  let streamId ← decodeSingleVarInt .goAway frame.payload
  if streamId % 4 != 0 then throw (.invalidGoAwayId streamId)
  return ⟨streamId⟩

/-- The parsed payload of a CANCEL_PUSH frame. -/
def decodeCancelPush (frame : Frame) : Except Error CancelPush := do
  requireType .cancelPush frame
  let pushId ← decodeSingleVarInt .cancelPush frame.payload
  return ⟨pushId⟩

/-- The parsed payload of a MAX_PUSH_ID frame. -/
def decodeMaxPushId (frame : Frame) : Except Error MaxPushId := do
  requireType .maxPushId frame
  let pushId ← decodeSingleVarInt .maxPushId frame.payload
  return ⟨pushId⟩

/-- The parsed payload of a PUSH_PROMISE frame. -/
def decodePushPromise (frame : Frame) : Except Error PushPromise := do
  requireType .pushPromise frame
  decodePushPromisePayload frame.payload

/-- Check that RFC 9114 permits `frame` on a stream of `kind`. A reserved HTTP/2 type is
refused as `reservedFrameType`; another disallowed type is `unexpectedOnStream`; an unknown
extension frame type is accepted on any stream so a receiver can ignore it. -/
def validateOnStream (kind : StreamKind) (frame : Frame) : Except Error Unit :=
  let frameType := resolvedType frame.frameType
  match frameType with
  | .reservedHttp2 code => .error (.reservedFrameType code)
  | _ =>
    if frameType.allowedOn kind then
      .ok ()
    else
      .error (.unexpectedOnStream frameType kind)

/-- Encode one frame. The payload length is derived from `frame.payload`; a reserved HTTP/2
type, a payload above `maxFrameSize` or the variable-length integer range, and a malformed
known-frame payload are refused before bytes are produced. -/
def encode (frame : Frame) (maxFrameSize : Nat := defaultMaxFrameSize) :
    Except Error ByteArray := do
  let code := frame.frameType.toNat
  if FrameType.isReservedHttp2 code then
    throw (.reservedFrameType code)
  let frameType := FrameType.ofNat code
  if frame.payload.size > maxFrameSize then
    throw (.frameTooLarge frame.payload.size maxFrameSize)
  validatePayload frameType frame.payload
  let header ← encodeHeader frameType frame.payload.size
  return header ++ frame.payload

/-- Read one frame at `offset`, returning it with the offset just past its last payload octet.
The declared length is checked against `maxFrameSize` before the payload is looked for, so an
oversized announcement is refused even when the input is truncated; a known frame's payload is
then checked against its type's format. -/
def decode (bytes : ByteArray) (offset : Nat := 0)
    (maxFrameSize : Nat := defaultMaxFrameSize) : Except Error (Frame × Nat) := do
  let (header, payloadStart) ← decodeHeader bytes offset
  if header.length > maxFrameSize then
    throw (.frameTooLarge header.length maxFrameSize)
  let available := bytes.size - payloadStart
  if bytes.size < payloadStart + header.length then
    throw (.incompletePayload header.length available)
  let payload := bytes.extract payloadStart (payloadStart + header.length)
  validatePayload header.frameType payload
  return (⟨header.frameType, payload⟩, payloadStart + header.length)

end Frame

end Http.H3

/-
  HTTP/3 and QPACK error codes (RFC 9114 §8 and RFC 9204 §6).

  HTTP/3 and QPACK share one 62-bit application error-code space. The HTTP/3 codes occupy
  0x0100 through 0x0110, the QPACK codes 0x0200 through 0x0202, and `NO_ERROR` (0x0) is the
  transport-level graceful-shutdown code both use. An unrecognized code from a peer is kept as
  `.unknown` with its numeric value, so a diagnostic names what arrived rather than guessing.

  `Code.name` writes the wire spelling (`H3_FRAME_ERROR`), `Code.describe` states the one-line
  meaning RFC 9114 or RFC 9204 gives the code, and `Code.family` places a code in the HTTP/3,
  QPACK or transport family. `ProtocolError` pairs a code with a one-line detail naming the
  refused operation, so a codec or engine reports the same vocabulary at every boundary.
-/
namespace Http.H3

namespace Error

/-- The error codes HTTP/3 and QPACK define (RFC 9114 §8.1, RFC 9204 §6). A code outside the
defined set keeps its numeric value as `.unknown`. -/
inductive Code where
  /-- `NO_ERROR` (0x0): no error; also used for graceful shutdown. -/
  | noError
  /-- `H3_NO_ERROR` (0x0100): no error; graceful shutdown of the connection. -/
  | h3NoError
  /-- `H3_GENERAL_PROTOCOL_ERROR` (0x0101): a general protocol error was detected. -/
  | h3GeneralProtocolError
  /-- `H3_INTERNAL_ERROR` (0x0102): an internal error was encountered. -/
  | h3InternalError
  /-- `H3_STREAM_CREATION_ERROR` (0x0103): a critical stream could not be created. -/
  | h3StreamCreationError
  /-- `H3_CLOSED_CRITICAL_STREAM` (0x0104): a critical stream was closed. -/
  | h3ClosedCriticalStream
  /-- `H3_FRAME_UNEXPECTED` (0x0105): a frame was not permitted in the current context. -/
  | h3FrameUnexpected
  /-- `H3_FRAME_ERROR` (0x0106): a frame did not have the required format or content. -/
  | h3FrameError
  /-- `H3_EXCESSIVE_LOAD` (0x0107): the peer is generating excessive load. -/
  | h3ExcessiveLoad
  /-- `H3_ID_ERROR` (0x0108): an identifier was used incorrectly. -/
  | h3IdError
  /-- `H3_SETTINGS_ERROR` (0x0109): a SETTINGS frame contained an error. -/
  | h3SettingsError
  /-- `H3_MISSING_SETTINGS` (0x010a): no SETTINGS frame preceded the peer's control work. -/
  | h3MissingSettings
  /-- `H3_REQUEST_REJECTED` (0x010b): a request was not processed. -/
  | h3RequestRejected
  /-- `H3_REQUEST_CANCELLED` (0x010c): a request was cancelled. -/
  | h3RequestCancelled
  /-- `H3_REQUEST_INCOMPLETE` (0x010d): a request stream ended without the required content. -/
  | h3RequestIncomplete
  /-- `H3_MESSAGE_ERROR` (0x010e): an HTTP message was malformed. -/
  | h3MessageError
  /-- `H3_CONNECT_ERROR` (0x010f): the TCP connection for a CONNECT request failed. -/
  | h3ConnectError
  /-- `H3_VERSION_FALLBACK` (0x0110): the requested HTTP version is not supported. -/
  | h3VersionFallback
  /-- `QPACK_DECOMPRESSION_FAILED` (0x0200): a QPACK field section could not be decoded. -/
  | qpackDecompressionFailed
  /-- `QPACK_ENCODER_STREAM_ERROR` (0x0201): a QPACK encoder stream instruction was invalid. -/
  | qpackEncoderStreamError
  /-- `QPACK_DECODER_STREAM_ERROR` (0x0202): a QPACK decoder stream instruction was invalid. -/
  | qpackDecoderStreamError
  /-- A code this vocabulary does not define, kept with its numeric value. -/
  | unknown (code : Nat)
  deriving Repr, BEq, DecidableEq

/-- The error-code family a code belongs to. -/
inductive Family where
  /-- The transport-level graceful-shutdown code (`NO_ERROR`). -/
  | transport
  /-- An HTTP/3 protocol error code (`H3_*`). -/
  | http3
  /-- A QPACK error code (`QPACK_*`). -/
  | qpack
  deriving Repr, BEq, DecidableEq

/-- Lowercase hexadecimal spelling of `n`, prefixed with `0x`, for diagnostic names. -/
def hexNat (n : Nat) : String :=
  let digit (d : Nat) : Char :=
    if d < 10 then Char.ofNat (48 + d) else Char.ofNat (87 + d)
  let rec go (value : Nat) (acc : List Char) : List Char :=
    if value < 16 then digit value :: acc
    else go (value / 16) (digit (value % 16) :: acc)
  let chars := go n []
  let chars := if chars.length == 1 then '0' :: chars else chars
  "0x" ++ String.ofList chars

namespace Code

/-- The numeric value of the code on the wire. -/
def toNat : Code → Nat
  | .noError => 0x0
  | .h3NoError => 0x100
  | .h3GeneralProtocolError => 0x101
  | .h3InternalError => 0x102
  | .h3StreamCreationError => 0x103
  | .h3ClosedCriticalStream => 0x104
  | .h3FrameUnexpected => 0x105
  | .h3FrameError => 0x106
  | .h3ExcessiveLoad => 0x107
  | .h3IdError => 0x108
  | .h3SettingsError => 0x109
  | .h3MissingSettings => 0x10a
  | .h3RequestRejected => 0x10b
  | .h3RequestCancelled => 0x10c
  | .h3RequestIncomplete => 0x10d
  | .h3MessageError => 0x10e
  | .h3ConnectError => 0x10f
  | .h3VersionFallback => 0x110
  | .qpackDecompressionFailed => 0x200
  | .qpackEncoderStreamError => 0x201
  | .qpackDecoderStreamError => 0x202
  | .unknown code => code

/-- The code a numeric value names; any value outside the defined set becomes `.unknown`. -/
def ofNat (code : Nat) : Code :=
  match code with
  | 0 => .noError
  | 256 => .h3NoError -- 0x100
  | 257 => .h3GeneralProtocolError -- 0x101
  | 258 => .h3InternalError -- 0x102
  | 259 => .h3StreamCreationError -- 0x103
  | 260 => .h3ClosedCriticalStream -- 0x104
  | 261 => .h3FrameUnexpected -- 0x105
  | 262 => .h3FrameError -- 0x106
  | 263 => .h3ExcessiveLoad -- 0x107
  | 264 => .h3IdError -- 0x108
  | 265 => .h3SettingsError -- 0x109
  | 266 => .h3MissingSettings -- 0x10a
  | 267 => .h3RequestRejected -- 0x10b
  | 268 => .h3RequestCancelled -- 0x10c
  | 269 => .h3RequestIncomplete -- 0x10d
  | 270 => .h3MessageError -- 0x10e
  | 271 => .h3ConnectError -- 0x10f
  | 272 => .h3VersionFallback -- 0x110
  | 512 => .qpackDecompressionFailed -- 0x200
  | 513 => .qpackEncoderStreamError -- 0x201
  | 514 => .qpackDecoderStreamError -- 0x202
  | _ => .unknown code

/-- The wire spelling of the code, or `UNKNOWN(0x...)` for an unrecognized value. -/
def name : Code → String
  | .noError => "NO_ERROR"
  | .h3NoError => "H3_NO_ERROR"
  | .h3GeneralProtocolError => "H3_GENERAL_PROTOCOL_ERROR"
  | .h3InternalError => "H3_INTERNAL_ERROR"
  | .h3StreamCreationError => "H3_STREAM_CREATION_ERROR"
  | .h3ClosedCriticalStream => "H3_CLOSED_CRITICAL_STREAM"
  | .h3FrameUnexpected => "H3_FRAME_UNEXPECTED"
  | .h3FrameError => "H3_FRAME_ERROR"
  | .h3ExcessiveLoad => "H3_EXCESSIVE_LOAD"
  | .h3IdError => "H3_ID_ERROR"
  | .h3SettingsError => "H3_SETTINGS_ERROR"
  | .h3MissingSettings => "H3_MISSING_SETTINGS"
  | .h3RequestRejected => "H3_REQUEST_REJECTED"
  | .h3RequestCancelled => "H3_REQUEST_CANCELLED"
  | .h3RequestIncomplete => "H3_REQUEST_INCOMPLETE"
  | .h3MessageError => "H3_MESSAGE_ERROR"
  | .h3ConnectError => "H3_CONNECT_ERROR"
  | .h3VersionFallback => "H3_VERSION_FALLBACK"
  | .qpackDecompressionFailed => "QPACK_DECOMPRESSION_FAILED"
  | .qpackEncoderStreamError => "QPACK_ENCODER_STREAM_ERROR"
  | .qpackDecoderStreamError => "QPACK_DECODER_STREAM_ERROR"
  | .unknown code => s!"UNKNOWN({hexNat code})"

/-- A one-line description of the condition the code names. -/
def describe : Code → String
  | .noError => "no error"
  | .h3NoError => "no error"
  | .h3GeneralProtocolError => "a general protocol error was detected"
  | .h3InternalError => "an internal error was encountered"
  | .h3StreamCreationError => "a critical stream could not be created"
  | .h3ClosedCriticalStream => "a critical stream was closed"
  | .h3FrameUnexpected => "a frame was not permitted in the current context"
  | .h3FrameError => "a frame did not have the required format or content"
  | .h3ExcessiveLoad => "the peer is generating excessive load"
  | .h3IdError => "an identifier was used incorrectly"
  | .h3SettingsError => "a SETTINGS frame contained an error"
  | .h3MissingSettings => "no SETTINGS frame preceded the peer's control work"
  | .h3RequestRejected => "a request was not processed"
  | .h3RequestCancelled => "a request was cancelled"
  | .h3RequestIncomplete => "a request stream ended without the required content"
  | .h3MessageError => "an HTTP message was malformed"
  | .h3ConnectError => "the TCP connection for a CONNECT request failed"
  | .h3VersionFallback => "the requested HTTP version is not supported"
  | .qpackDecompressionFailed => "a QPACK field section could not be decoded"
  | .qpackEncoderStreamError => "a QPACK encoder stream instruction was invalid"
  | .qpackDecoderStreamError => "a QPACK decoder stream instruction was invalid"
  | .unknown _ => "an error code this vocabulary does not define"

/-- The family a code belongs to. An unrecognized code in the 0x0200 range is placed in the
QPACK family, `NO_ERROR` in the transport family, and every other value in the HTTP/3 family. -/
def family : Code → Family
  | .noError => .transport
  | .qpackDecompressionFailed => .qpack
  | .qpackEncoderStreamError => .qpack
  | .qpackDecoderStreamError => .qpack
  | .unknown code =>
    if code == 0 then .transport
    else if 0x200 ≤ code && code < 0x300 then .qpack
    else .http3
  | _ => .http3

end Code

/-- A protocol failure: the RFC 9114 or RFC 9204 code that names it and a one-line detail
naming the refused operation. -/
structure ProtocolError where
  /-- The error code the failure maps to. -/
  code : Code
  /-- A one-line description of the refused operation. -/
  detail : String
  deriving Repr, BEq

namespace ProtocolError

/-- A one-line description of the failure. -/
def describe (error : ProtocolError) : String :=
  s!"{error.code.name}: {error.detail}"

end ProtocolError

instance : ToString ProtocolError := ⟨ProtocolError.describe⟩

end Error

end Http.H3

/-
  Contract: the pure HTTP/3 wire codec over in-memory `ByteArray` values.

  Actor: an HTTP/3 peer sending wire frames, SETTINGS payloads, variable-length integers, and
  request/response field sections to a consumer of the pure `Http.H3` library.

  Boundary: the public `Http.H3` entries (`VarInt`, `Error`, `Settings`, `Frame`, `Field`),
  invoked as pure functions over `ByteArray` values. No socket, clock, external process, or
  public network is used.

  Given: in-memory wire bytes and values at the RFC 9000 / RFC 9114 / RFC 9204 boundaries,
  each refusal case paired with a valid control exercising the same codec entry.

  Outcome: exact canonical wire bytes and decoded values, typed refusals with the HTTP/3 error
  codes the modules define, and exact field-section accounting. Every assertion prints
  `PASS <label>` or `FAIL <label>: detail`; the process exits nonzero when any assertion fails.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h3/FrameContract.lean
-/
import Http.H3

set_option maxRecDepth 10000

open Http.H3

namespace H3CodecContract

abbrev FrameVal := Http.H3.Frame.Frame
abbrev FrameType := Http.H3.Frame.FrameType
abbrev StreamKind := Http.H3.Frame.StreamKind
abbrev FrameHeader := Http.H3.Frame.FrameHeader
abbrev FrameErr := Http.H3.Frame.Error
abbrev GoAwayVal := Http.H3.Frame.GoAway
abbrev CancelPushVal := Http.H3.Frame.CancelPush
abbrev MaxPushIdVal := Http.H3.Frame.MaxPushId
abbrev PushPromiseVal := Http.H3.Frame.PushPromise
abbrev RequestHeadVal := Http.H3.Field.RequestHead
abbrev ResponseHeadVal := Http.H3.Field.ResponseHead

namespace FrameErr

def h3Code (error : Http.H3.Frame.Error) : Http.H3.Error.Code :=
  Http.H3.Frame.Error.h3Code error

def describe (error : Http.H3.Frame.Error) : String :=
  Http.H3.Frame.Error.describe error

end FrameErr

/-! ## Values and reporting -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def zeros (n : Nat) : ByteArray :=
  ByteArray.mk (Array.mk (List.replicate n (0 : UInt8)))

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) (detail : String) : IO Bool :=
  if condition then pass label else fail label detail

def checkNat (label : String) (actual expected : Nat) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {expected}, got {actual}"

def checkString (label : String) (actual expected : String) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {repr expected}, got {repr actual}"

def checkBytes (label : String) (actual expected : ByteArray) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{hex expected}], got [{hex actual}]"

def checkErr {ε α : Type} [BEq ε] (label : String) (actual : Except ε α)
    (expected : ε) (render : ε → String) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {render expected}, got {render e}"
  | .ok _ => fail label s!"expected {render expected}, got success"

def checkValidateOk (label : String) (actual : Except FrameErr Unit) : IO Bool :=
  match actual with
  | .ok _ => pass label
  | .error e => fail label s!"expected acceptance, got {reprStr e}"

/-! ## VarInt -/

def checkVarIntEncode (label : String) (value : Nat) (expected : List Nat) : IO Bool :=
  match VarInt.encode value with
  | .ok bytes => checkBytes label bytes (octets expected)
  | .error e => fail label s!"expected [{hex (octets expected)}], got error {reprStr e}"

def checkDecodeAt (label : String) (bytes : ByteArray) (offset expectedValue expectedNext : Nat) :
    IO Bool :=
  match VarInt.decode bytes offset with
  | .ok (value, next) =>
    if value == expectedValue && next == expectedNext then pass label
    else fail label s!"expected ({expectedValue}, {expectedNext}), got ({value}, {next})"
  | .error e => fail label s!"expected ({expectedValue}, {expectedNext}), got error {reprStr e}"

def checkDecodeExact (label : String) (bytes : ByteArray) (expected : Nat) : IO Bool :=
  match VarInt.decodeExact bytes with
  | .ok value =>
    if value == expected then pass label
    else fail label s!"expected {expected}, got {value}"
  | .error e => fail label s!"expected {expected}, got error {reprStr e}"

def checkVarIntGroup : IO Bool := do
  let mut ok := true
  let seqBytes := octets [
    0x00,
    0x3f,
    0x40, 0x40,
    0x80, 0x00, 0x40, 0x00,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]
  ok := (← checkDecodeAt "sequence decode reads a one-octet value at offset 0"
    seqBytes 0 0 1) && ok
  ok := (← checkDecodeAt "sequence decode reads the next one-octet value at offset 1"
    seqBytes 1 63 2) && ok
  ok := (← checkDecodeAt "sequence decode reads a two-octet value at offset 2"
    seqBytes 2 64 4) && ok
  ok := (← checkDecodeAt "sequence decode reads a four-octet value at offset 4"
    seqBytes 4 16384 8) && ok
  ok := (← checkDecodeAt "sequence decode reads the eight-octet maximum at offset 8"
    seqBytes 8 4611686018427387903 16) && ok
  ok := (← checkNat "VarInt.maxValue is 2^62 - 1" VarInt.maxValue 4611686018427387903) && ok
  ok := (← checkNat "encodedSize(0) is 1" (VarInt.encodedSize 0) 1) && ok
  ok := (← checkNat "encodedSize(63) is 1" (VarInt.encodedSize 63) 1) && ok
  ok := (← checkNat "encodedSize(64) is 2" (VarInt.encodedSize 64) 2) && ok
  ok := (← checkNat "encodedSize(16383) is 2" (VarInt.encodedSize 16383) 2) && ok
  ok := (← checkNat "encodedSize(16384) is 4" (VarInt.encodedSize 16384) 4) && ok
  ok := (← checkNat "encodedSize(1073741823) is 4" (VarInt.encodedSize 1073741823) 4) && ok
  ok := (← checkNat "encodedSize(1073741824) is 8" (VarInt.encodedSize 1073741824) 8) && ok
  ok := (← checkNat "encodedSize(maxValue) is 8" (VarInt.encodedSize VarInt.maxValue) 8) && ok
  ok := (← checkNat "encodedSize(maxValue + 1) is the widest form 8"
    (VarInt.encodedSize (VarInt.maxValue + 1)) 8) && ok
  ok := (← checkVarIntEncode "encode(0) is 00" 0 [0x00]) && ok
  ok := (← checkVarIntEncode "encode(63) is 3f" 63 [0x3f]) && ok
  ok := (← checkVarIntEncode "encode(64) is 40 40" 64 [0x40, 0x40]) && ok
  ok := (← checkVarIntEncode "encode(16383) is 7f ff" 16383 [0x7f, 0xff]) && ok
  ok := (← checkVarIntEncode "encode(16384) is 80 00 40 00" 16384 [0x80, 0x00, 0x40, 0x00]) && ok
  ok := (← checkVarIntEncode "encode(1073741823) is bf ff ff ff"
    1073741823 [0xbf, 0xff, 0xff, 0xff]) && ok
  ok := (← checkVarIntEncode "encode(1073741824) is c0 00 00 00 40 00 00 00"
    1073741824 [0xc0, 0x00, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00]) && ok
  ok := (← checkVarIntEncode "encode(maxValue) is ff ff ff ff ff ff ff ff"
    VarInt.maxValue [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]) && ok
  ok := (← checkErr "encode(maxValue + 1) is outOfRange"
    (VarInt.encode (VarInt.maxValue + 1)) (.outOfRange (VarInt.maxValue + 1)) reprStr) && ok
  ok := (← checkVarIntEncode "the valid control encode(1) is 01" 1 [0x01]) && ok
  -- encodeAppend preserves the prefix
  match VarInt.encodeAppend (octets [0xaa]) 300 with
  | .ok bytes =>
    ok := (← checkBytes "encodeAppend appends the canonical encoding after the prefix"
      bytes (octets [0xaa, 0x41, 0x2c])) && ok
  | .error e =>
    ok := (← fail "encodeAppend appends the canonical encoding after the prefix"
      s!"got error {reprStr e}") && ok
  -- decode with offset and typed refusals
  ok := (← checkDecodeAt "decode reads a canonical two-octet integer at offset 0"
    (octets [0x40, 0x40]) 0 64 2) && ok
  ok := (← checkDecodeAt "decode reads an announced four-octet width"
    (octets [0x80, 0x00, 0x00, 0x00]) 0 0 4) && ok
  ok := (← checkDecodeAt "decode reads a value preceded by another integer at offset 1"
    (octets [0xff, 0x40, 0x40]) 1 64 3) && ok
  ok := (← checkErr "decode of an empty input is incomplete(1, 0)"
    (VarInt.decode ByteArray.empty 0) (.incomplete 1 0) reprStr) && ok
  ok := (← checkErr "decode of a truncated two-octet integer is incomplete(2, 1)"
    (VarInt.decode (octets [0x40]) 0) (.incomplete 2 1) reprStr) && ok
  ok := (← checkErr "decode of a truncated four-octet integer is incomplete(4, 3)"
    (VarInt.decode (octets [0x80, 0x00, 0x40]) 0) (.incomplete 4 3) reprStr) && ok
  ok := (← checkErr "decode of a truncated eight-octet integer is incomplete(8, 7)"
    (VarInt.decode (octets [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00]) 0)
    (.incomplete 8 7) reprStr) && ok
  ok := (← checkErr "decode at the end of the input is incomplete(1, 0)"
    (VarInt.decode (octets [0x00]) 1) (.incomplete 1 0) reprStr) && ok
  ok := (← checkDecodeExact "decodeExact of a valid integer is accepted"
    (octets [0x40, 0x40]) 64) && ok
  ok := (← checkErr "decodeExact refuses trailing bytes as trailingBytes(1, 2)"
    (VarInt.decodeExact (octets [0x00, 0x00])) (.trailingBytes 1 2) reprStr) && ok
  ok := (← checkErr "decodeExact refuses an incomplete integer"
    (VarInt.decodeExact (octets [0x40])) (.incomplete 2 1) reprStr) && ok
  ok := (← checkString "VarInt.Error.describe names the octets"
    (VarInt.Error.describe (.incomplete 2 1))
    "variable-length integer needs 2 octets but only 1 are available") && ok
  ok := (← checkString "VarInt.Error.describe names the out-of-range value"
    (VarInt.Error.describe (.outOfRange 5))
    "value 5 exceeds the maximum variable-length integer 2^62 - 1") && ok
  pure ok

/-! ## Error.Code and h3Code mapping -/

def checkErrorCodeGroup : IO Bool := do
  let mut ok := true
  ok := (← checkNat "Code.toNat noError is 0" (Error.Code.toNat .noError) 0x0) && ok
  ok := (← checkNat "Code.toNat h3FrameUnexpected is 0x105"
    (Error.Code.toNat .h3FrameUnexpected) 0x105) && ok
  ok := (← checkNat "Code.toNat h3FrameError is 0x106"
    (Error.Code.toNat .h3FrameError) 0x106) && ok
  ok := (← checkNat "Code.toNat h3ExcessiveLoad is 0x107"
    (Error.Code.toNat .h3ExcessiveLoad) 0x107) && ok
  ok := (← checkNat "Code.toNat h3IdError is 0x108"
    (Error.Code.toNat .h3IdError) 0x108) && ok
  ok := (← checkNat "Code.toNat h3SettingsError is 0x109"
    (Error.Code.toNat .h3SettingsError) 0x109) && ok
  ok := (← checkNat "Code.toNat h3MessageError is 0x10e"
    (Error.Code.toNat .h3MessageError) 0x10e) && ok
  ok := (← checkNat "Code.toNat qpackDecompressionFailed is 0x200"
    (Error.Code.toNat .qpackDecompressionFailed) 0x200) && ok
  ok := (← checkNat "Code.toNat unknown keeps its numeric value"
    (Error.Code.toNat (.unknown 0x99)) 0x99) && ok
  ok := (← checkTrue "Code.ofNat 0x106 round-trips to h3FrameError"
    (Error.Code.ofNat 0x106 == .h3FrameError) "ofNat 0x106 did not name h3FrameError") && ok
  ok := (← checkTrue "Code.ofNat 0x10e round-trips to h3MessageError"
    (Error.Code.ofNat 0x10e == .h3MessageError) "ofNat 0x10e did not name h3MessageError") && ok
  ok := (← checkTrue "Code.ofNat 0x202 round-trips to qpackDecoderStreamError"
    (Error.Code.ofNat 0x202 == .qpackDecoderStreamError)
    "ofNat 0x202 did not name qpackDecoderStreamError") && ok
  ok := (← checkNat "Code.toNat (ofNat 0x999) preserves the unknown value"
    (Error.Code.toNat (Error.Code.ofNat 0x999)) 0x999) && ok
  ok := (← checkTrue "Code.ofNat 0x999 is unknown 0x999"
    (Error.Code.ofNat 0x999 == .unknown 0x999) "ofNat 0x999 was not unknown 0x999") && ok
  ok := (← checkString "Code.name noError is NO_ERROR"
    (Error.Code.name .noError) "NO_ERROR") && ok
  ok := (← checkString "Code.name h3FrameError is H3_FRAME_ERROR"
    (Error.Code.name .h3FrameError) "H3_FRAME_ERROR") && ok
  ok := (← checkString "Code.name qpackDecoderStreamError is QPACK_DECODER_STREAM_ERROR"
    (Error.Code.name .qpackDecoderStreamError) "QPACK_DECODER_STREAM_ERROR") && ok
  ok := (← checkString "Code.name of an unknown value renders UNKNOWN(0xab)"
    (Error.Code.name (.unknown 0xab)) "UNKNOWN(0xab)") && ok
  ok := (← checkString "Code.describe h3FrameError is its one-line meaning"
    (Error.Code.describe .h3FrameError) "a frame did not have the required format or content") &&
    ok
  ok := (← checkString "Code.describe of an unknown value names the unknown vocabulary"
    (Error.Code.describe (.unknown 0x99)) "an error code this vocabulary does not define") && ok
  ok := (← checkTrue "Code.family noError is transport"
    (Error.Code.family .noError == .transport) "noError was not transport") && ok
  ok := (← checkTrue "Code.family h3FrameError is http3"
    (Error.Code.family .h3FrameError == .http3) "h3FrameError was not http3") && ok
  ok := (← checkTrue "Code.family qpackDecompressionFailed is qpack"
    (Error.Code.family .qpackDecompressionFailed == .qpack)
    "qpackDecompressionFailed was not qpack") && ok
  ok := (← checkTrue "Code.family unknown 0x0 is transport"
    (Error.Code.family (.unknown 0) == .transport) "unknown 0 was not transport") && ok
  ok := (← checkTrue "Code.family unknown 0x2ff is qpack"
    (Error.Code.family (.unknown 0x2ff) == .qpack) "unknown 0x2ff was not qpack") && ok
  ok := (← checkTrue "Code.family unknown 0x300 is http3"
    (Error.Code.family (.unknown 0x300) == .http3) "unknown 0x300 was not http3") && ok
  ok := (← checkTrue "Code.family unknown 0x06 is http3"
    (Error.Code.family (.unknown 0x06) == .http3) "unknown 0x06 was not http3") && ok
  ok := (← checkString "ProtocolError.describe names the code and detail"
    (Error.ProtocolError.describe ⟨.h3FrameError, "bad frame"⟩) "H3_FRAME_ERROR: bad frame") && ok
  -- Settings.Error.h3Code
  ok := (← checkTrue "Settings malformed maps to H3_FRAME_ERROR"
    (Settings.Error.h3Code (.malformed "x") == .h3FrameError)
    "malformed did not map to H3_FRAME_ERROR") && ok
  ok := (← checkTrue "Settings reservedIdentifier maps to H3_SETTINGS_ERROR"
    (Settings.Error.h3Code (.reservedIdentifier (.unknown 0x02) 1) == .h3SettingsError)
    "reservedIdentifier did not map to H3_SETTINGS_ERROR") && ok
  ok := (← checkTrue "Settings duplicate maps to H3_SETTINGS_ERROR"
    (Settings.Error.h3Code (.duplicate .qpackMaxTableCapacity) == .h3SettingsError)
    "duplicate did not map to H3_SETTINGS_ERROR") && ok
  ok := (← checkTrue "Settings invalidValue maps to H3_SETTINGS_ERROR"
    (Settings.Error.h3Code (.invalidValue .h3Datagram 2) == .h3SettingsError)
    "invalidValue did not map to H3_SETTINGS_ERROR") && ok
  -- Frame.Error.h3Code
  ok := (← checkTrue "Frame incompleteHeader maps to H3_FRAME_ERROR"
    (FrameErr.h3Code (.incompleteHeader (.incomplete 1 0)) == .h3FrameError)
    "incompleteHeader did not map to H3_FRAME_ERROR") && ok
  ok := (← checkTrue "Frame incompletePayload maps to H3_FRAME_ERROR"
    (FrameErr.h3Code (.incompletePayload 2 1) == .h3FrameError)
    "incompletePayload did not map to H3_FRAME_ERROR") && ok
  ok := (← checkTrue "Frame frameTooLarge maps to H3_EXCESSIVE_LOAD"
    (FrameErr.h3Code (.frameTooLarge 5 4) == .h3ExcessiveLoad)
    "frameTooLarge did not map to H3_EXCESSIVE_LOAD") && ok
  ok := (← checkTrue "Frame reservedFrameType maps to H3_FRAME_UNEXPECTED"
    (FrameErr.h3Code (.reservedFrameType 2) == .h3FrameUnexpected)
    "reservedFrameType did not map to H3_FRAME_UNEXPECTED") && ok
  ok := (← checkTrue "Frame unexpectedOnStream maps to H3_FRAME_UNEXPECTED"
    (FrameErr.h3Code (.unexpectedOnStream .data .control) == .h3FrameUnexpected)
    "unexpectedOnStream did not map to H3_FRAME_UNEXPECTED") && ok
  ok := (← checkTrue "Frame wrongFrameType maps to H3_FRAME_UNEXPECTED"
    (FrameErr.h3Code (.wrongFrameType .data .headers) == .h3FrameUnexpected)
    "wrongFrameType did not map to H3_FRAME_UNEXPECTED") && ok
  ok := (← checkTrue "Frame malformedPayload maps to H3_FRAME_ERROR"
    (FrameErr.h3Code (.malformedPayload .goAway "x") == .h3FrameError)
    "malformedPayload did not map to H3_FRAME_ERROR") && ok
  ok := (← checkTrue "Frame invalidGoAwayId maps to H3_ID_ERROR"
    (FrameErr.h3Code (.invalidGoAwayId 5) == .h3IdError)
    "invalidGoAwayId did not map to H3_ID_ERROR") && ok
  ok := (← checkTrue "Frame settings preserves the SETTINGS malformed H3_FRAME_ERROR code"
    (FrameErr.h3Code (.settings (.malformed "x")) == .h3FrameError)
    "settings malformed did not preserve H3_FRAME_ERROR") && ok
  ok := (← checkTrue "Frame settings preserves the SETTINGS duplicate H3_SETTINGS_ERROR code"
    (FrameErr.h3Code (.settings (.duplicate .qpackBlockedStreams)) == .h3SettingsError)
    "settings duplicate did not preserve H3_SETTINGS_ERROR") && ok
  ok := (← checkTrue "Frame varInt maps to H3_FRAME_ERROR"
    (FrameErr.h3Code (.varInt (.outOfRange 5)) == .h3FrameError)
    "varInt did not map to H3_FRAME_ERROR") && ok
  -- Field.Error.h3Code for every typed refusal
  let messageErrors : List Field.Error := [
    .invalidName (octets [0x20]) "x",
    .uppercaseName (octets [0x41]),
    .connectionSpecific (octets [0x63]),
    .teNotTrailers (octets [0x67]),
    .invalidValue (octets [0x78]) "x",
    .pseudoAfterRegular (octets [0x3a]),
    .duplicatePseudo (octets [0x3a]),
    .unknownPseudo (octets [0x3a]),
    .missingPseudo ":path",
    .forbiddenPseudo (octets [0x3a]),
    .emptyPseudo (octets [0x3a]),
    .invalidMethod (octets [0x20]),
    .invalidScheme (octets [0x31]),
    .invalidAuthority (octets [0x20]),
    .invalidPath (octets [0x61]),
    .invalidStatus (octets [0x30])]
  let allMessage := messageErrors.all fun e => Field.Error.h3Code e == .h3MessageError
  ok := (← checkTrue "every non-size Field.Error maps to H3_MESSAGE_ERROR" allMessage
    "at least one Field.Error did not map to H3_MESSAGE_ERROR") && ok
  ok := (← checkTrue "Field fieldSectionTooLarge maps to H3_EXCESSIVE_LOAD"
    (Field.Error.h3Code (.fieldSectionTooLarge 10 5) == .h3ExcessiveLoad)
    "fieldSectionTooLarge did not map to H3_EXCESSIVE_LOAD") && ok
  ok := (← checkString "Field.Error.describe names the size and limit"
    (Field.Error.describe (.fieldSectionTooLarge 10 5))
    "field section of 10 octets exceeds the maximum 5") && ok
  pure ok

/-! ## Settings -/

def checkSettingsEncode (label : String) (settings : Array Settings.Setting)
    (expected : List Nat) : IO Bool :=
  match Settings.encode settings with
  | .ok bytes => checkBytes label bytes (octets expected)
  | .error e => fail label s!"expected [{hex (octets expected)}], got error {reprStr e}"

def checkSettingsDecode (label : String) (payload : ByteArray)
    (expected : Array Settings.Setting) : IO Bool :=
  match Settings.decode payload with
  | .ok settings =>
    if settings == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr settings}"
  | .error e => fail label s!"expected {reprStr expected}, got error {reprStr e}"

def checkSettingsMalformed (label : String) (payload : ByteArray) : IO Bool :=
  match Settings.decode payload with
  | .error (.malformed _) => pass label
  | .error e => fail label s!"expected malformed, got {reprStr e}"
  | .ok settings => fail label s!"expected malformed, decoded {reprStr settings}"

def checkSettingsGroup : IO Bool := do
  let mut ok := true
  ok := (← checkNat "Settings.Id.toNat qpackMaxTableCapacity is 0x01"
    (Settings.Id.toNat .qpackMaxTableCapacity) 0x01) && ok
  ok := (← checkNat "Settings.Id.toNat maxFieldSectionSize is 0x06"
    (Settings.Id.toNat .maxFieldSectionSize) 0x06) && ok
  ok := (← checkNat "Settings.Id.toNat qpackBlockedStreams is 0x07"
    (Settings.Id.toNat .qpackBlockedStreams) 0x07) && ok
  ok := (← checkNat "Settings.Id.toNat enableConnectProtocol is 0x08"
    (Settings.Id.toNat .enableConnectProtocol) 0x08) && ok
  ok := (← checkNat "Settings.Id.toNat h3Datagram is 0x33"
    (Settings.Id.toNat .h3Datagram) 0x33) && ok
  ok := (← checkNat "Settings.Id.toNat unknown keeps its value"
    (Settings.Id.toNat (.unknown 0x99)) 0x99) && ok
  ok := (← checkTrue "Settings.Id.ofNat 1 is qpackMaxTableCapacity"
    (Settings.Id.ofNat 1 == .qpackMaxTableCapacity) "ofNat 1 differed") && ok
  ok := (← checkTrue "Settings.Id.ofNat 51 is h3Datagram"
    (Settings.Id.ofNat 51 == .h3Datagram) "ofNat 51 differed") && ok
  ok := (← checkTrue "Settings.Id.ofNat 0x99 is unknown 0x99"
    (Settings.Id.ofNat 0x99 == .unknown 0x99) "ofNat 0x99 differed") && ok
  ok := (← checkString "Settings.Id.name qpackMaxTableCapacity"
    (Settings.Id.name .qpackMaxTableCapacity) "QPACK_MAX_TABLE_CAPACITY") && ok
  ok := (← checkString "Settings.Id.name maxFieldSectionSize"
    (Settings.Id.name .maxFieldSectionSize) "MAX_FIELD_SECTION_SIZE") && ok
  ok := (← checkString "Settings.Id.name qpackBlockedStreams"
    (Settings.Id.name .qpackBlockedStreams) "QPACK_BLOCKED_STREAMS") && ok
  ok := (← checkString "Settings.Id.name enableConnectProtocol"
    (Settings.Id.name .enableConnectProtocol) "ENABLE_CONNECT_PROTOCOL") && ok
  ok := (← checkString "Settings.Id.name h3Datagram"
    (Settings.Id.name .h3Datagram) "H3_DATAGRAM") && ok
  ok := (← checkString "Settings.Id.name unknown renders UNKNOWN(0x99)"
    (Settings.Id.name (.unknown 0x99)) "UNKNOWN(0x99)") && ok
  -- Reserved HTTP/2-only identifiers: 0x00 and 0x02-0x05.
  ok := (← checkTrue "Settings.Id.isReservedNat marks 0x00 and 0x02-0x05 reserved"
    (Settings.Id.isReservedNat 0x00 && Settings.Id.isReservedNat 0x02
      && Settings.Id.isReservedNat 0x03 && Settings.Id.isReservedNat 0x04
      && Settings.Id.isReservedNat 0x05)
    "a reserved identifier was not marked reserved") && ok
  ok := (← checkTrue
    "Settings.Id.isReservedNat leaves defined, unknown, and GREASE identifiers unreserved"
    (!Settings.Id.isReservedNat 0x01 && !Settings.Id.isReservedNat 0x06
      && !Settings.Id.isReservedNat 0x07 && !Settings.Id.isReservedNat 0x08
      && !Settings.Id.isReservedNat 0x33 && !Settings.Id.isReservedNat 0x21
      && !Settings.Id.isReservedNat 0x99)
    "a non-reserved identifier was marked reserved") && ok
  ok := (← checkTrue "Settings.Id.isReserved agrees with the wire value"
    (Settings.Id.isReserved (.unknown 0x00) && Settings.Id.isReserved (.unknown 0x02)
      && Settings.Id.isReserved (.unknown 0x03) && Settings.Id.isReserved (.unknown 0x04)
      && Settings.Id.isReserved (.unknown 0x05)
      && !Settings.Id.isReserved .qpackMaxTableCapacity
      && !Settings.Id.isReserved (.unknown 0x21) && !Settings.Id.isReserved (.unknown 0x99))
    "Id.isReserved differed from the wire value") && ok
  ok := (← checkNat "defaultQpackMaxTableCapacity is 0"
    Settings.defaultQpackMaxTableCapacity 0) && ok
  ok := (← checkNat "defaultQpackBlockedStreams is 0"
    Settings.defaultQpackBlockedStreams 0) && ok
  ok := (← checkNat "defaultEnableConnectProtocol is 0"
    Settings.defaultEnableConnectProtocol 0) && ok
  ok := (← checkNat "defaultH3Datagram is 0" Settings.defaultH3Datagram 0) && ok
  ok := (← checkNat "qpackMaxTableCapacityLimit is 2^30 - 1"
    Settings.qpackMaxTableCapacityLimit 0x3fffffff) && ok
  ok := (← checkNat "qpackBlockedStreamsLimit is 2^30 - 1"
    Settings.qpackBlockedStreamsLimit 0x3fffffff) && ok

  -- Valid defined settings: exact wire bytes and decode round-trip.
  let allSettings : Array Settings.Setting := #[
    ⟨.qpackMaxTableCapacity, 4096⟩,
    ⟨.maxFieldSectionSize, 16384⟩,
    ⟨.qpackBlockedStreams, 10⟩,
    ⟨.enableConnectProtocol, 1⟩,
    ⟨.h3Datagram, 1⟩]
  let allPayload := octets [
    0x01, 0x50, 0x00,
    0x06, 0x80, 0x00, 0x40, 0x00,
    0x07, 0x0a,
    0x08, 0x01,
    0x33, 0x01]
  ok := (← checkSettingsEncode "Settings.encode writes the exact defined-setting bytes"
    allSettings [
      0x01, 0x50, 0x00,
      0x06, 0x80, 0x00, 0x40, 0x00,
      0x07, 0x0a,
      0x08, 0x01,
      0x33, 0x01]) && ok
  ok := (← checkSettingsDecode "Settings.decode parses the exact defined-setting bytes"
    allPayload allSettings) && ok
  ok := (← checkSettingsDecode "Settings.decode of an empty payload is the empty setting list"
    ByteArray.empty #[]) && ok
  ok := (← checkSettingsEncode "Settings.encode of an empty list is empty bytes" #[] []) && ok
  match Settings.value? allSettings (.qpackMaxTableCapacity) with
  | some value => ok := (← checkNat "Settings.value? finds qpackMaxTableCapacity" value 4096) && ok
  | none => ok := (← fail "Settings.value? finds qpackMaxTableCapacity" "got none") && ok
  match Settings.value? allSettings (.maxFieldSectionSize) with
  | some value => ok := (← checkNat "Settings.value? finds maxFieldSectionSize" value 16384) && ok
  | none => ok := (← fail "Settings.value? finds maxFieldSectionSize" "got none") && ok
  match Settings.value? allSettings (.qpackBlockedStreams) with
  | some value => ok := (← checkNat "Settings.value? finds qpackBlockedStreams" value 10) && ok
  | none => ok := (← fail "Settings.value? finds qpackBlockedStreams" "got none") && ok
  match Settings.value? allSettings (.h3Datagram) with
  | some value => ok := (← checkNat "Settings.value? finds h3Datagram" value 1) && ok
  | none => ok := (← fail "Settings.value? finds h3Datagram" "got none") && ok
  ok := (← checkTrue "Settings.value? of an absent identifier is none"
    (Settings.value? allSettings (.unknown 0x99) == none)
    "value? of an absent identifier returned a value") && ok

  -- Limit-valued settings accepted: QPACK_MAX_TABLE_CAPACITY and QPACK_BLOCKED_STREAMS at
  -- 2^30 - 1, encoded as 01 bf ff ff ff and 07 bf ff ff ff.
  ok := (← checkSettingsDecode "Settings.decode accepts QPACK_MAX_TABLE_CAPACITY at its limit"
    (octets [0x01, 0xbf, 0xff, 0xff, 0xff])
    #[⟨.qpackMaxTableCapacity, 1073741823⟩]) && ok
  ok := (← checkSettingsDecode "Settings.decode accepts QPACK_BLOCKED_STREAMS at its limit"
    (octets [0x07, 0xbf, 0xff, 0xff, 0xff])
    #[⟨.qpackBlockedStreams, 1073741823⟩]) && ok
  ok := (← checkSettingsEncode "Settings.encode writes QPACK_MAX_TABLE_CAPACITY at its limit"
    #[⟨.qpackMaxTableCapacity, 1073741823⟩] [0x01, 0xbf, 0xff, 0xff, 0xff]) && ok
  ok := (← checkSettingsEncode "Settings.encode writes QPACK_BLOCKED_STREAMS at its limit"
    #[⟨.qpackBlockedStreams, 1073741823⟩] [0x07, 0xbf, 0xff, 0xff, 0xff]) && ok
  ok := (← checkSettingsEncode "Settings.encode accepts MAX_FIELD_SECTION_SIZE at maxValue"
    #[⟨.maxFieldSectionSize, VarInt.maxValue⟩]
    ([0x06] ++ [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff])) && ok

  -- Unknown and GREASE identifiers are ignored on decode (RFC 9114 §7.2.4, §7.2.4.1).
  ok := (← checkSettingsDecode
    "Settings.decode ignores a mixed defined and unknown 0x99 parameter"
    (octets [0x01, 0x05, 0x40, 0x99, 0x01])
    #[⟨.qpackMaxTableCapacity, 5⟩]) && ok
  ok := (← checkSettingsDecode
    "Settings.decode ignores a mixed defined and GREASE 0x21 parameter"
    (octets [0x01, 0x05, 0x21, 0x07])
    #[⟨.qpackMaxTableCapacity, 5⟩]) && ok
  ok := (← checkSettingsDecode
    "Settings.decode ignores a leading GREASE 0x21 parameter before a defined one"
    (octets [0x21, 0x07, 0x01, 0x05])
    #[⟨.qpackMaxTableCapacity, 5⟩]) && ok
  ok := (← checkSettingsDecode "Settings.decode of a payload with only unknown 0x99 is empty"
    (octets [0x40, 0x99, 0x01]) #[]) && ok
  ok := (← checkSettingsDecode "Settings.decode of a payload with only GREASE 0x21 is empty"
    (octets [0x21, 0x07]) #[]) && ok
  ok := (← checkSettingsDecode "Settings.decode of a payload with only GREASE 0x40 is empty"
    (octets [0x40, 0x40, 0x01]) #[]) && ok

  -- Reserved HTTP/2-only identifiers are refused on decode and encode (RFC 9114 §7.2.4.1).
  for (wireId, value) in [(0x00, 5), (0x02, 1), (0x03, 2), (0x04, 3), (0x05, 4)] do
    ok := (← checkErr
      s!"Settings.decode refuses reserved identifier {Http.H3.Error.hexNat wireId} with its value"
      (Settings.decode (octets [wireId, value]))
      (.reservedIdentifier (Settings.Id.ofNat wireId) value) reprStr) && ok
    ok := (← checkErr
      s!"Settings.decode refuses reserved identifier {Http.H3.Error.hexNat wireId} after a defined setting"
      (Settings.decode (octets [0x01, 0x05, wireId, value]))
      (.reservedIdentifier (Settings.Id.ofNat wireId) value) reprStr) && ok
    ok := (← checkErr
      s!"Settings.encode refuses reserved identifier {Http.H3.Error.hexNat wireId} with its value"
      (Settings.encode #[⟨Settings.Id.ofNat wireId, value⟩])
      (.reservedIdentifier (Settings.Id.ofNat wireId) value) reprStr) && ok
    ok := (← checkSettingsDecode
      s!"the valid control paired with reserved identifier {Http.H3.Error.hexNat wireId} is a defined setting"
      (octets [0x01, 0x05]) #[⟨.qpackMaxTableCapacity, 5⟩]) && ok

  -- Duplicate identifier refusal and valid control.
  ok := (← checkErr "Settings.decode refuses a duplicate identifier"
    (Settings.decode (octets [0x01, 0x05, 0x01, 0x06]))
    (.duplicate .qpackMaxTableCapacity) reprStr) && ok
  ok := (← checkErr "Settings.decode refuses a duplicate LATER after a valid earlier setting"
    (Settings.decode (octets [0x01, 0x05, 0x06, 0x01, 0x01, 0x06]))
    (.duplicate .qpackMaxTableCapacity) reprStr) && ok
  ok := (← checkErr "Settings.decode refuses a duplicate ignored unknown identifier 0x99"
    (Settings.decode (octets [0x40, 0x99, 0x01, 0x40, 0x99, 0x02]))
    (.duplicate (.unknown 0x99)) reprStr) && ok
  ok := (← checkErr "Settings.decode refuses a duplicate GREASE identifier 0x21"
    (Settings.decode (octets [0x21, 0x07, 0x21, 0x08]))
    (.duplicate (.unknown 0x21)) reprStr) && ok
  ok := (← checkSettingsDecode "the valid control for a duplicate is the same first setting alone"
    (octets [0x01, 0x05]) #[⟨.qpackMaxTableCapacity, 5⟩]) && ok

  -- Out-of-range values for each bounded identifier.
  ok := (← checkErr "Settings.decode refuses ENABLE_CONNECT_PROTOCOL value 2"
    (Settings.decode (octets [0x08, 0x02])) (.invalidValue .enableConnectProtocol 2) reprStr) &&
    ok
  ok := (← checkErr "Settings.decode refuses H3_DATAGRAM value 2"
    (Settings.decode (octets [0x33, 0x02])) (.invalidValue .h3Datagram 2) reprStr) && ok
  ok := (← checkErr "Settings.decode refuses QPACK_MAX_TABLE_CAPACITY above its limit"
    (Settings.decode (octets [0x01, 0xc0, 0x00, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00]))
    (.invalidValue .qpackMaxTableCapacity 1073741824) reprStr) && ok
  ok := (← checkErr "Settings.decode refuses QPACK_BLOCKED_STREAMS above its limit"
    (Settings.decode (octets [0x07, 0xc0, 0x00, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00]))
    (.invalidValue .qpackBlockedStreams 1073741824) reprStr) && ok
  ok := (← checkSettingsDecode "the valid control for ENABLE_CONNECT_PROTOCOL is value 1"
    (octets [0x08, 0x01]) #[⟨.enableConnectProtocol, 1⟩]) && ok
  ok := (← checkSettingsDecode "the valid control for H3_DATAGRAM is value 1"
    (octets [0x33, 0x01]) #[⟨.h3Datagram, 1⟩]) && ok
  ok := (← checkSettingsDecode "the valid control for QPACK_MAX_TABLE_CAPACITY is 0x3fffffff"
    (octets [0x01, 0xbf, 0xff, 0xff, 0xff])
    #[⟨.qpackMaxTableCapacity, 1073741823⟩]) && ok
  ok := (← checkSettingsDecode "the valid control for QPACK_BLOCKED_STREAMS is 0x3fffffff"
    (octets [0x07, 0xbf, 0xff, 0xff, 0xff])
    #[⟨.qpackBlockedStreams, 1073741823⟩]) && ok

  -- Malformed / truncated payload refusals and valid control.
  ok := (← checkSettingsMalformed "Settings.decode refuses a truncated setting with no value"
    (octets [0x01])) && ok
  ok := (← checkSettingsMalformed "Settings.decode refuses a truncated setting identifier"
    (octets [0x40])) && ok
  ok := (← checkSettingsMalformed "Settings.decode refuses a truncated setting value"
    (octets [0x01, 0x40])) && ok
  ok := (← checkSettingsMalformed
    "Settings.decode refuses a second pair with a missing value"
    (octets [0x01, 0x05, 0x06])) && ok
  ok := (← checkSettingsDecode "the valid control for malformed payloads is a complete pair"
    (octets [0x01, 0x05]) #[⟨.qpackMaxTableCapacity, 5⟩]) && ok

  -- Encode writes unknown and GREASE identifiers exactly, within the varint range.
  ok := (← checkSettingsEncode
    "Settings.encode writes a GREASE 0x21 parameter followed by a defined setting exactly"
    #[⟨.unknown 0x21, 7⟩, ⟨.qpackMaxTableCapacity, 5⟩] [0x21, 0x07, 0x01, 0x05]) && ok
  ok := (← checkSettingsEncode "Settings.encode writes an unknown 0x99 parameter exactly"
    #[⟨.unknown 0x99, 1⟩] [0x40, 0x99, 0x01]) && ok
  -- Encode refusals before producing bytes.
  ok := (← checkErr "Settings.encode refuses a duplicate unknown identifier 0x99"
    (Settings.encode #[⟨.unknown 0x99, 1⟩, ⟨.unknown 0x99, 2⟩])
    (.duplicate (.unknown 0x99)) reprStr) && ok
  ok := (← checkErr "Settings.encode refuses a duplicate GREASE identifier 0x21"
    (Settings.encode #[⟨.unknown 0x21, 1⟩, ⟨.unknown 0x21, 2⟩])
    (.duplicate (.unknown 0x21)) reprStr) && ok
  ok := (← checkErr "Settings.encode refuses a duplicate identifier"
    (Settings.encode #[⟨.qpackMaxTableCapacity, 1⟩, ⟨.qpackMaxTableCapacity, 2⟩])
    (.duplicate .qpackMaxTableCapacity) reprStr) && ok
  ok := (← checkErr "Settings.encode refuses ENABLE_CONNECT_PROTOCOL value 2"
    (Settings.encode #[⟨.enableConnectProtocol, 2⟩])
    (.invalidValue .enableConnectProtocol 2) reprStr) && ok
  ok := (← checkErr "Settings.encode refuses H3_DATAGRAM value 2"
    (Settings.encode #[⟨.h3Datagram, 2⟩]) (.invalidValue .h3Datagram 2) reprStr) && ok
  ok := (← checkErr "Settings.encode refuses QPACK_MAX_TABLE_CAPACITY above its limit"
    (Settings.encode #[⟨.qpackMaxTableCapacity, 1073741824⟩])
    (.invalidValue .qpackMaxTableCapacity 1073741824) reprStr) && ok
  ok := (← checkErr "Settings.encode refuses QPACK_BLOCKED_STREAMS above its limit"
    (Settings.encode #[⟨.qpackBlockedStreams, 1073741824⟩])
    (.invalidValue .qpackBlockedStreams 1073741824) reprStr) && ok
  ok := (← checkErr "Settings.encode refuses a late invalid setting after a valid one"
    (Settings.encode #[⟨.qpackMaxTableCapacity, 1⟩, ⟨.enableConnectProtocol, 2⟩])
    (.invalidValue .enableConnectProtocol 2) reprStr) && ok
  ok := (← checkSettingsEncode "the valid encode control writes one defined setting"
    #[⟨.qpackMaxTableCapacity, 4096⟩] [0x01, 0x50, 0x00]) && ok
  pure ok

/-! ## Frame -/

def checkFrameEncode (label : String) (frame : FrameVal) (expected : List Nat) : IO Bool :=
  match Http.H3.Frame.encode frame with
  | .ok bytes => checkBytes label bytes (octets expected)
  | .error e => fail label s!"expected [{hex (octets expected)}], got error {reprStr e}"

def checkFrameEncodeMax (label : String) (frame : FrameVal) (maxSize : Nat)
    (expected : List Nat) : IO Bool :=
  match Http.H3.Frame.encode frame maxSize with
  | .ok bytes => checkBytes label bytes (octets expected)
  | .error e => fail label s!"expected [{hex (octets expected)}], got error {reprStr e}"

def checkFrameDecode (label : String) (bytes : ByteArray) (offset : Nat)
    (expected : FrameVal) (expectedNext : Nat) : IO Bool :=
  match Http.H3.Frame.decode bytes offset with
  | .ok (frame, next) =>
    if frame == expected && next == expectedNext then pass label
    else
      fail label
        s!"expected {Http.H3.Frame.FrameType.name expected.frameType} payload [{hex expected.payload}] next {expectedNext}, got {Http.H3.Frame.FrameType.name frame.frameType} payload [{hex frame.payload}] next {next}"
  | .error e => fail label s!"expected a decoded frame, got error {reprStr e}"

def checkFrameDecodeErr (label : String) (bytes : ByteArray) (offset maxSize : Nat)
    (expected : FrameErr) : IO Bool :=
  checkErr label (Http.H3.Frame.decode bytes offset maxSize) expected (fun e => reprStr e)

def checkMalformedDecode (label : String) (bytes : ByteArray) (expectedType : FrameType) :
    IO Bool :=
  match Http.H3.Frame.decode bytes with
  | .error (.malformedPayload actualType _) =>
    if actualType == expectedType then pass label
    else
      fail label
        s!"expected malformedPayload for {Http.H3.Frame.FrameType.name expectedType}, got {Http.H3.Frame.FrameType.name actualType}"
  | .error e => fail label s!"expected malformedPayload, got {reprStr e}"
  | .ok (frame, _) =>
    fail label s!"expected malformedPayload, decoded {frame.payload.size} octets"

def checkMalformedEncode (label : String) (frame : FrameVal) (expectedType : FrameType) :
    IO Bool :=
  match Http.H3.Frame.encode frame with
  | .error (.malformedPayload actualType _) =>
    if actualType == expectedType then pass label
    else
      fail label
        s!"expected malformedPayload for {Http.H3.Frame.FrameType.name expectedType}, got {Http.H3.Frame.FrameType.name actualType}"
  | .error e => fail label s!"expected malformedPayload, got {reprStr e}"
  | .ok bytes => fail label s!"expected malformedPayload, encoded [{hex bytes}]"

def checkDecodeHeader (label : String) (bytes : ByteArray) (offset : Nat)
    (expectedType : FrameType) (expectedLength expectedNext : Nat) : IO Bool :=
  match Http.H3.Frame.decodeHeader bytes offset with
  | .ok (header, next) =>
    if header.frameType == expectedType && header.length == expectedLength
        && next == expectedNext then pass label
    else
      fail label
        s!"expected {Http.H3.Frame.FrameType.name expectedType} length {expectedLength} next {expectedNext}, got {Http.H3.Frame.FrameType.name header.frameType} length {header.length} next {next}"
  | .error e => fail label s!"expected a frame header, got error {reprStr e}"

def checkDecodeHeaderErr (label : String) (bytes : ByteArray) (offset : Nat)
    (expected : FrameErr) : IO Bool :=
  checkErr label (Http.H3.Frame.decodeHeader bytes offset) expected (fun e => reprStr e)

def checkEncodeHeader (label : String) (frameType : FrameType) (length : Nat)
    (expected : List Nat) : IO Bool :=
  match Http.H3.Frame.encodeHeader frameType length with
  | .ok bytes => checkBytes label bytes (octets expected)
  | .error e => fail label s!"expected [{hex (octets expected)}], got error {reprStr e}"

def checkEncodeHeaderErr (label : String) (frameType : FrameType) (length : Nat)
    (expected : FrameErr) : IO Bool :=
  checkErr label (Http.H3.Frame.encodeHeader frameType length) expected (fun e => reprStr e)

def allowedOn' (frameType : FrameType) (kind : StreamKind) : Bool :=
  Http.H3.Frame.FrameType.allowedOn frameType kind

def checkMalformedFrameSettings (label : String) (bytes : ByteArray) : IO Bool :=
  match Http.H3.Frame.decode bytes with
  | .error (.settings (.malformed _)) => pass label
  | .error e => fail label s!"got {reprStr e}"
  | .ok _ => fail label "decoded successfully"

def checkFrameSettingsDecode (label : String) (frame : FrameVal)
    (expected : Array Settings.Setting) : IO Bool :=
  match Http.H3.Frame.decodeSettings frame with
  | .ok settings =>
    if settings == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr settings}"
  | .error e => fail label s!"expected {reprStr expected}, got error {reprStr e}"

def checkSettingsFrame (label : String) (settings : Array Settings.Setting) : IO Bool :=
  match Http.H3.Frame.settingsFrame settings with
  | .ok frame =>
    match Settings.encode settings with
    | .ok payload =>
      if frame == (⟨.settings, payload⟩ : FrameVal) then pass label
      else fail label s!"settings frame payload [{hex frame.payload}] differs from [{hex payload}]"
    | .error e => fail label s!"Settings.encode error {reprStr e}"
  | .error e => fail label s!"settingsFrame refused: {reprStr e}"

def checkFrameGroup : IO Bool := do
  let mut ok := true
  -- FrameType numeric, name, ofNat mappings.
  ok := (← checkNat "FrameType.toNat data is 0x00"
    (Http.H3.Frame.FrameType.toNat .data) 0x00) && ok
  ok := (← checkNat "FrameType.toNat headers is 0x01"
    (Http.H3.Frame.FrameType.toNat .headers) 0x01) && ok
  ok := (← checkNat "FrameType.toNat cancelPush is 0x03"
    (Http.H3.Frame.FrameType.toNat .cancelPush) 0x03) && ok
  ok := (← checkNat "FrameType.toNat settings is 0x04"
    (Http.H3.Frame.FrameType.toNat .settings) 0x04) && ok
  ok := (← checkNat "FrameType.toNat pushPromise is 0x05"
    (Http.H3.Frame.FrameType.toNat .pushPromise) 0x05) && ok
  ok := (← checkNat "FrameType.toNat goAway is 0x07"
    (Http.H3.Frame.FrameType.toNat .goAway) 0x07) && ok
  ok := (← checkNat "FrameType.toNat maxPushId is 0x0d"
    (Http.H3.Frame.FrameType.toNat .maxPushId) 0x0d) && ok
  ok := (← checkTrue "FrameType.ofNat 0 is data"
    (Http.H3.Frame.FrameType.ofNat 0 == .data) "ofNat 0 differed") && ok
  ok := (← checkTrue "FrameType.ofNat 3 is cancelPush"
    (Http.H3.Frame.FrameType.ofNat 3 == .cancelPush) "ofNat 3 differed") && ok
  ok := (← checkTrue "FrameType.ofNat 13 is maxPushId"
    (Http.H3.Frame.FrameType.ofNat 13 == .maxPushId) "ofNat 13 differed") && ok
  ok := (← checkTrue "FrameType.ofNat 2 is reservedHttp2 2"
    (Http.H3.Frame.FrameType.ofNat 2 == .reservedHttp2 2) "ofNat 2 differed") && ok
  ok := (← checkTrue "FrameType.ofNat 6 is reservedHttp2 6"
    (Http.H3.Frame.FrameType.ofNat 6 == .reservedHttp2 6) "ofNat 6 differed") && ok
  ok := (← checkTrue "FrameType.ofNat 9 is reservedHttp2 9"
    (Http.H3.Frame.FrameType.ofNat 9 == .reservedHttp2 9) "ofNat 9 differed") && ok
  ok := (← checkTrue "FrameType.ofNat 8 is reservedHttp2 8"
    (Http.H3.Frame.FrameType.ofNat 8 == .reservedHttp2 8) "ofNat 8 differed") && ok
  ok := (← checkTrue "FrameType.ofNat 0x21 is unknown 0x21"
    (Http.H3.Frame.FrameType.ofNat 0x21 == .unknown 0x21) "ofNat 0x21 differed") && ok
  ok := (← checkString "FrameType.name data" (Http.H3.Frame.FrameType.name .data) "DATA") && ok
  ok := (← checkString "FrameType.name headers"
    (Http.H3.Frame.FrameType.name .headers) "HEADERS") && ok
  ok := (← checkString "FrameType.name settings"
    (Http.H3.Frame.FrameType.name .settings) "SETTINGS") && ok
  ok := (← checkString "FrameType.name goAway"
    (Http.H3.Frame.FrameType.name .goAway) "GOAWAY") && ok
  ok := (← checkString "FrameType.name reserved 2 renders RESERVED(0x02)"
    (Http.H3.Frame.FrameType.name (.reservedHttp2 2)) "RESERVED(0x02)") && ok
  ok := (← checkString "FrameType.name reserved 8 renders RESERVED(0x08)"
    (Http.H3.Frame.FrameType.name (.reservedHttp2 8)) "RESERVED(0x08)") && ok
  ok := (← checkString "FrameType.name unknown 0x21 renders UNKNOWN(0x21)"
    (Http.H3.Frame.FrameType.name (.unknown 0x21)) "UNKNOWN(0x21)") && ok

  -- allowedOn stream-kind rules with valid controls.
  ok := (← checkTrue "allowedOn permits DATA on a request stream"
    (allowedOn' .data .request) "DATA was refused on request") && ok
  ok := (← checkTrue "allowedOn refuses DATA on a control stream"
    (!allowedOn' .data .control) "DATA was permitted on control") && ok
  ok := (← checkTrue "allowedOn permits HEADERS on a request stream"
    (allowedOn' .headers .request) "HEADERS was refused on request") && ok
  ok := (← checkTrue "allowedOn refuses HEADERS on a control stream"
    (!allowedOn' .headers .control) "HEADERS was permitted on control") && ok
  ok := (← checkTrue "allowedOn permits PUSH_PROMISE on a request stream"
    (allowedOn' .pushPromise .request) "PUSH_PROMISE was refused on request") && ok
  ok := (← checkTrue "allowedOn refuses PUSH_PROMISE on a control stream"
    (!allowedOn' .pushPromise .control) "PUSH_PROMISE was permitted on control") && ok
  ok := (← checkTrue "allowedOn permits SETTINGS on a control stream"
    (allowedOn' .settings .control) "SETTINGS was refused on control") && ok
  ok := (← checkTrue "allowedOn refuses SETTINGS on a request stream"
    (!allowedOn' .settings .request) "SETTINGS was permitted on request") && ok
  ok := (← checkTrue "allowedOn permits CANCEL_PUSH on a control stream"
    (allowedOn' .cancelPush .control) "CANCEL_PUSH was refused on control") && ok
  ok := (← checkTrue "allowedOn refuses CANCEL_PUSH on a request stream"
    (!allowedOn' .cancelPush .request) "CANCEL_PUSH was permitted on request") && ok
  ok := (← checkTrue "allowedOn permits GOAWAY on a control stream"
    (allowedOn' .goAway .control) "GOAWAY was refused on control") && ok
  ok := (← checkTrue "allowedOn refuses GOAWAY on a request stream"
    (!allowedOn' .goAway .request) "GOAWAY was permitted on request") && ok
  ok := (← checkTrue "allowedOn permits MAX_PUSH_ID on a control stream"
    (allowedOn' .maxPushId .control) "MAX_PUSH_ID was refused on control") && ok
  ok := (← checkTrue "allowedOn refuses MAX_PUSH_ID on a request stream"
    (!allowedOn' .maxPushId .request) "MAX_PUSH_ID was permitted on request") && ok
  ok := (← checkTrue "allowedOn refuses reserved type 2 on both stream kinds"
    (!allowedOn' (.reservedHttp2 2) .request && !allowedOn' (.reservedHttp2 2) .control)
    "reserved type 2 was permitted somewhere") && ok
  ok := (← checkTrue "allowedOn refuses reserved type 8 on both stream kinds"
    (!allowedOn' (.reservedHttp2 8) .request && !allowedOn' (.reservedHttp2 8) .control)
    "reserved type 8 was permitted somewhere") && ok
  ok := (← checkTrue "FrameType.isReservedHttp2 marks 0x02, 0x06, 0x08 and 0x09 reserved"
    (Http.H3.Frame.FrameType.isReservedHttp2 0x02
      && Http.H3.Frame.FrameType.isReservedHttp2 0x06
      && Http.H3.Frame.FrameType.isReservedHttp2 0x08
      && Http.H3.Frame.FrameType.isReservedHttp2 0x09)
    "a reserved HTTP/2 frame type was not marked reserved") && ok
  ok := (← checkTrue "FrameType.isReservedHttp2 leaves unknown extension types unreserved"
    (!Http.H3.Frame.FrameType.isReservedHttp2 0x21
      && !Http.H3.Frame.FrameType.isReservedHttp2 0x1f0)
    "an unknown extension frame type was marked reserved") && ok
  ok := (← checkTrue "allowedOn permits an unknown extension type on a request stream"
    (allowedOn' (.unknown 0x21) .request) "unknown extension was refused on request") && ok
  ok := (← checkTrue "allowedOn permits an unknown extension type on a control stream"
    (allowedOn' (.unknown 0x21) .control) "unknown extension was refused on control") && ok
  ok := (← checkTrue "allowedOn judges a recognized code carried as unknown by its wire code"
    (allowedOn' (.unknown 0) .request && !allowedOn' (.unknown 0) .control)
    "unknown-carried DATA was not judged by its wire code") && ok

  -- Exact wire bytes for each frame type.
  let dataFrame : FrameVal := Http.H3.Frame.data (octets [0x68, 0x69])
  ok := (← checkFrameEncode "DATA encodes to 00 02 68 69"
    dataFrame [0x00, 0x02, 0x68, 0x69]) && ok
  ok := (← checkFrameDecode "DATA decodes from 00 02 68 69"
    (octets [0x00, 0x02, 0x68, 0x69]) 0 dataFrame 4) && ok
  let headersFrame : FrameVal := Http.H3.Frame.headers (octets [0xaa, 0xbb])
  ok := (← checkFrameEncode "HEADERS encodes to 01 02 aa bb"
    headersFrame [0x01, 0x02, 0xaa, 0xbb]) && ok
  ok := (← checkFrameDecode "HEADERS decodes from 01 02 aa bb"
    (octets [0x01, 0x02, 0xaa, 0xbb]) 0 headersFrame 4) && ok
  ok := (← checkSettingsFrame "settingsFrame builds the SETTINGS value from valid settings"
    #[⟨.qpackMaxTableCapacity, 4096⟩]) && ok
  let settingsFrameVal : FrameVal := ⟨.settings, octets [0x01, 0x50, 0x00]⟩
  ok := (← checkFrameEncode "SETTINGS encodes to 04 03 01 50 00"
    settingsFrameVal [0x04, 0x03, 0x01, 0x50, 0x00]) && ok
  ok := (← checkFrameDecode "SETTINGS decodes from 04 03 01 50 00"
    (octets [0x04, 0x03, 0x01, 0x50, 0x00]) 0 settingsFrameVal 5) && ok
  match Http.H3.Frame.settingsFrame #[⟨.qpackMaxTableCapacity, 4096⟩] with
  | .ok frame =>
    ok := (← checkFrameEncode "the settingsFrame value encodes to 04 03 01 50 00"
      frame [0x04, 0x03, 0x01, 0x50, 0x00]) && ok
  | .error e =>
    ok := (← fail "the settingsFrame value encodes to 04 03 01 50 00"
      s!"settingsFrame refused: {reprStr e}") && ok
  match Http.H3.Frame.goAwayFrame 8 with
  | .ok frame =>
    ok := (← checkTrue "goAwayFrame 8 builds GOAWAY payload 08"
      (frame == (⟨.goAway, octets [0x08]⟩ : FrameVal))
      s!"got payload [{hex frame.payload}]") && ok
    ok := (← checkFrameEncode "GOAWAY encodes to 07 01 08" frame [0x07, 0x01, 0x08]) && ok
  | .error e =>
    ok := (← fail "goAwayFrame 8 builds GOAWAY payload 08" s!"refused: {reprStr e}") && ok
  ok := (← checkFrameDecode "GOAWAY decodes from 07 01 08"
    (octets [0x07, 0x01, 0x08]) 0 ⟨.goAway, octets [0x08]⟩ 3) && ok
  match Http.H3.Frame.cancelPushFrame 3 with
  | .ok frame =>
    ok := (← checkTrue "cancelPushFrame 3 builds CANCEL_PUSH payload 03"
      (frame == (⟨.cancelPush, octets [0x03]⟩ : FrameVal))
      s!"got payload [{hex frame.payload}]") && ok
    ok := (← checkFrameEncode "CANCEL_PUSH encodes to 03 01 03" frame [0x03, 0x01, 0x03]) && ok
  | .error e =>
    ok := (← fail "cancelPushFrame 3 builds CANCEL_PUSH payload 03"
      s!"refused: {reprStr e}") && ok
  ok := (← checkFrameDecode "CANCEL_PUSH decodes from 03 01 03"
    (octets [0x03, 0x01, 0x03]) 0 ⟨.cancelPush, octets [0x03]⟩ 3) && ok
  match Http.H3.Frame.maxPushIdFrame 100 with
  | .ok frame =>
    ok := (← checkTrue "maxPushIdFrame 100 builds MAX_PUSH_ID payload 40 64"
      (frame == (⟨.maxPushId, octets [0x40, 0x64]⟩ : FrameVal))
      s!"got payload [{hex frame.payload}]") && ok
    ok := (← checkFrameEncode "MAX_PUSH_ID encodes to 0d 02 40 64"
      frame [0x0d, 0x02, 0x40, 0x64]) && ok
  | .error e =>
    ok := (← fail "maxPushIdFrame 100 builds MAX_PUSH_ID payload 40 64"
      s!"refused: {reprStr e}") && ok
  ok := (← checkFrameDecode "MAX_PUSH_ID decodes from 0d 02 40 64"
    (octets [0x0d, 0x02, 0x40, 0x64]) 0 ⟨.maxPushId, octets [0x40, 0x64]⟩ 4) && ok
  match Http.H3.Frame.pushPromiseFrame 2 (octets [0xa1, 0xb2]) with
  | .ok frame =>
    ok := (← checkTrue "pushPromiseFrame 2 builds PUSH_PROMISE payload 02 a1 b2"
      (frame == (⟨.pushPromise, octets [0x02, 0xa1, 0xb2]⟩ : FrameVal))
      s!"got payload [{hex frame.payload}]") && ok
    ok := (← checkFrameEncode "PUSH_PROMISE encodes to 05 03 02 a1 b2"
      frame [0x05, 0x03, 0x02, 0xa1, 0xb2]) && ok
  | .error e =>
    ok := (← fail "pushPromiseFrame 2 builds PUSH_PROMISE payload 02 a1 b2"
      s!"refused: {reprStr e}") && ok
  ok := (← checkFrameDecode "PUSH_PROMISE decodes from 05 03 02 a1 b2"
    (octets [0x05, 0x03, 0x02, 0xa1, 0xb2]) 0
    ⟨.pushPromise, octets [0x02, 0xa1, 0xb2]⟩ 5) && ok

  -- Unknown extension type preservation.
  let extFrame : FrameVal := ⟨.unknown 0x21, octets [0xde, 0xad]⟩
  ok := (← checkFrameEncode "an unknown extension frame type is encoded unchanged"
    extFrame [0x21, 0x02, 0xde, 0xad]) && ok
  ok := (← checkFrameDecode "an unknown extension frame type is decoded unchanged"
    (octets [0x21, 0x02, 0xde, 0xad]) 0 extFrame 4) && ok
  let extBig : FrameVal := ⟨.unknown 0x1f0, octets [0x01]⟩
  ok := (← checkFrameEncode "a two-octet unknown extension frame type is preserved"
    extBig [0x41, 0xf0, 0x01, 0x01]) && ok
  ok := (← checkFrameDecode "a two-octet unknown extension frame type decodes unchanged"
    (octets [0x41, 0xf0, 0x01, 0x01]) 0 extBig 4) && ok

  -- Reserved HTTP/2 frame types refused on encode and decode.
  ok := (← checkErr "encode refuses reserved frame type 0x02"
    (Http.H3.Frame.encode (⟨.reservedHttp2 2, ByteArray.empty⟩ : FrameVal))
    (.reservedFrameType 2) (fun e => reprStr e)) && ok
  ok := (← checkErr "encode refuses reserved frame type 0x06"
    (Http.H3.Frame.encode (⟨.reservedHttp2 6, ByteArray.empty⟩ : FrameVal))
    (.reservedFrameType 6) (fun e => reprStr e)) && ok
  ok := (← checkErr "encode refuses reserved frame type 0x09"
    (Http.H3.Frame.encode (⟨.reservedHttp2 9, ByteArray.empty⟩ : FrameVal))
    (.reservedFrameType 9) (fun e => reprStr e)) && ok
  ok := (← checkErr "encode refuses reserved frame type 0x08"
    (Http.H3.Frame.encode (⟨.reservedHttp2 8, ByteArray.empty⟩ : FrameVal))
    (.reservedFrameType 8) (fun e => reprStr e)) && ok
  ok := (← checkErr "encode refuses reserved frame type carried as unknown 0x08"
    (Http.H3.Frame.encode (⟨.unknown 8, ByteArray.empty⟩ : FrameVal))
    (.reservedFrameType 8) (fun e => reprStr e)) && ok
  ok := (← checkErr "decode refuses reserved frame type 0x02"
    (Http.H3.Frame.decode (octets [0x02, 0x00])) (.reservedFrameType 2)
    (fun e => reprStr e)) && ok
  ok := (← checkErr "decode refuses reserved frame type 0x06"
    (Http.H3.Frame.decode (octets [0x06, 0x00])) (.reservedFrameType 6)
    (fun e => reprStr e)) && ok
  ok := (← checkErr "decode refuses reserved frame type 0x09"
    (Http.H3.Frame.decode (octets [0x09, 0x00])) (.reservedFrameType 9)
    (fun e => reprStr e)) && ok
  ok := (← checkErr "decode refuses reserved frame type 0x08"
    (Http.H3.Frame.decode (octets [0x08, 0x00])) (.reservedFrameType 8)
    (fun e => reprStr e)) && ok
  ok := (← checkTrue "the reserved frame refusal maps to H3_FRAME_UNEXPECTED"
    (FrameErr.h3Code (.reservedFrameType 2) == .h3FrameUnexpected)
    "reserved frame refusal did not map to H3_FRAME_UNEXPECTED") && ok
  ok := (← checkTrue "the reserved frame refusal for type 8 maps to H3_FRAME_UNEXPECTED"
    (FrameErr.h3Code (.reservedFrameType 8) == .h3FrameUnexpected)
    "reserved frame 8 refusal did not map to H3_FRAME_UNEXPECTED") && ok
  ok := (← checkFrameDecode "the valid control for a reserved refusal is a DATA frame"
    (octets [0x00, 0x00]) 0 ⟨.data, ByteArray.empty⟩ 2) && ok

  -- encodeHeader / decodeHeader exact bytes and refusals.
  ok := (← checkEncodeHeader "encodeHeader data length 2 is 00 02" .data 2 [0x00, 0x02]) && ok
  ok := (← checkEncodeHeader "encodeHeader goAway length 1 is 07 01"
    .goAway 1 [0x07, 0x01]) && ok
  ok := (← checkEncodeHeader "encodeHeader unknown 0x21 length 3 is 21 03"
    (.unknown 0x21) 3 [0x21, 0x03]) && ok
  ok := (← checkEncodeHeaderErr "encodeHeader refuses reserved frame type 2"
    (.reservedHttp2 2) 0 (.reservedFrameType 2)) && ok
  ok := (← checkEncodeHeaderErr "encodeHeader refuses reserved frame type 8"
    (.reservedHttp2 8) 0 (.reservedFrameType 8)) && ok
  ok := (← checkEncodeHeaderErr "encodeHeader refuses a length above maxValue"
    .data (VarInt.maxValue + 1) (.varInt (.outOfRange (VarInt.maxValue + 1)))) && ok
  ok := (← checkDecodeHeader "decodeHeader reads DATA length 2"
    (octets [0x00, 0x02]) 0 .data 2 2) && ok
  ok := (← checkDecodeHeader "decodeHeader reads CANCEL_PUSH length 1"
    (octets [0x03, 0x01]) 0 .cancelPush 1 2) && ok
  ok := (← checkDecodeHeader "decodeHeader reads an unknown extension type 0x21 length 3"
    (octets [0x21, 0x03]) 0 (.unknown 0x21) 3 2) && ok
  ok := (← checkDecodeHeader "decodeHeader respects a non-zero offset"
    (octets [0xaa, 0x00, 0x02]) 1 .data 2 3) && ok
  ok := (← checkDecodeHeaderErr "decodeHeader refuses reserved frame type 2"
    (octets [0x02, 0x00]) 0 (.reservedFrameType 2)) && ok
  ok := (← checkDecodeHeaderErr "decodeHeader refuses reserved frame type 6"
    (octets [0x06, 0x00]) 0 (.reservedFrameType 6)) && ok
  ok := (← checkDecodeHeaderErr "decodeHeader refuses reserved frame type 9"
    (octets [0x09, 0x00]) 0 (.reservedFrameType 9)) && ok
  ok := (← checkDecodeHeaderErr "decodeHeader refuses reserved frame type 8"
    (octets [0x08, 0x00]) 0 (.reservedFrameType 8)) && ok
  ok := (← checkErr "decodeHeader of an empty input is incompleteHeader(incomplete 1 0)"
    (Http.H3.Frame.decodeHeader ByteArray.empty 0)
    (.incompleteHeader (.incomplete 1 0)) (fun e => reprStr e)) && ok
  ok := (← checkErr "decodeHeader with only a type octet is incompleteHeader(incomplete 1 0)"
    (Http.H3.Frame.decodeHeader (octets [0x00]) 0)
    (.incompleteHeader (.incomplete 1 0)) (fun e => reprStr e)) && ok
  ok := (← checkErr "decodeHeader with a truncated two-octet type is incompleteHeader(2, 1)"
    (Http.H3.Frame.decodeHeader (octets [0x40]) 0)
    (.incompleteHeader (.incomplete 2 1)) (fun e => reprStr e)) && ok
  ok := (← checkErr "decodeHeader with a truncated two-octet length is incompleteHeader(2, 1)"
    (Http.H3.Frame.decodeHeader (octets [0x00, 0x40]) 0)
    (.incompleteHeader (.incomplete 2 1)) (fun e => reprStr e)) && ok

  -- Frame size limits, including oversized truncated announcements.
  ok := (← checkErr "encode refuses a payload above the caller maximum as frameTooLarge"
    (Http.H3.Frame.encode (⟨.data, zeros 101⟩ : FrameVal) 100)
    (.frameTooLarge 101 100) (fun e => reprStr e)) && ok
  ok := (← checkErr "encode refuses a payload above the default maximum as frameTooLarge"
    (Http.H3.Frame.encode (⟨.data, zeros 16385⟩ : FrameVal))
    (.frameTooLarge 16385 16384) (fun e => reprStr e)) && ok
  ok := (← checkErr "decode refuses an oversized truncated announcement as frameTooLarge"
    (Http.H3.Frame.decode (octets [0x00, 0x40, 0x65]) 0 100)
    (.frameTooLarge 101 100) (fun e => reprStr e)) && ok
  ok := (← checkErr "decode refuses an oversized default-length announcement as frameTooLarge"
    (Http.H3.Frame.decode (octets [0x00, 0x80, 0x00, 0x40, 0x01]) 0 16384)
    (.frameTooLarge 16385 16384) (fun e => reprStr e)) && ok
  ok := (← checkTrue "the frameTooLarge refusal maps to H3_EXCESSIVE_LOAD"
    (FrameErr.h3Code (.frameTooLarge 101 100) == .h3ExcessiveLoad)
    "frameTooLarge did not map to H3_EXCESSIVE_LOAD") && ok
  -- Valid controls at the limit.
  match Http.H3.Frame.encode (⟨.data, zeros 101⟩ : FrameVal) 101 with
  | .ok bytes =>
    ok := (← checkTrue "encode accepts a payload exactly at the caller maximum"
      (bytes.size == 104) s!"expected 104 wire octets, got {bytes.size}") && ok
  | .error e =>
    ok := (← fail "encode accepts a payload exactly at the caller maximum"
      s!"refused: {reprStr e}") && ok
  match Http.H3.Frame.decode (octets [0x00, 0x40, 0x65] ++ zeros 101) 0 101 with
  | .ok (frame, next) =>
    ok := (← checkTrue "decode accepts a payload exactly at the caller maximum"
      (frame.payload.size == 101 && next == 104)
      s!"payload {frame.payload.size}, next {next}") && ok
  | .error e =>
    ok := (← fail "decode accepts a payload exactly at the caller maximum"
      s!"refused: {reprStr e}") && ok
  match Http.H3.Frame.encode (⟨.data, zeros 16384⟩ : FrameVal) with
  | .ok bytes =>
    ok := (← checkTrue "encode accepts a payload exactly at the default maximum"
      (bytes.size == 16389) s!"expected 16389 wire octets, got {bytes.size}") && ok
  | .error e =>
    ok := (← fail "encode accepts a payload exactly at the default maximum"
      s!"refused: {reprStr e}") && ok
  match Http.H3.Frame.decode (octets [0x00, 0x80, 0x00, 0x40, 0x00] ++ zeros 16384) 0 16384 with
  | .ok (frame, next) =>
    ok := (← checkTrue "decode accepts a payload exactly at the default maximum"
      (frame.payload.size == 16384 && next == 16389)
      s!"payload {frame.payload.size}, next {next}") && ok
  | .error e =>
    ok := (← fail "decode accepts a payload exactly at the default maximum"
      s!"refused: {reprStr e}") && ok

  -- Incomplete header and payload.
  ok := (← checkErr "decode of an empty input is incompleteHeader(incomplete 1 0)"
    (Http.H3.Frame.decode ByteArray.empty) (.incompleteHeader (.incomplete 1 0))
    (fun e => reprStr e)) && ok
  ok := (← checkErr "decode of a type-only input is incompleteHeader(incomplete 1 0)"
    (Http.H3.Frame.decode (octets [0x00])) (.incompleteHeader (.incomplete 1 0))
    (fun e => reprStr e)) && ok
  ok := (← checkErr "decode of a truncated two-octet type is incompleteHeader(2, 1)"
    (Http.H3.Frame.decode (octets [0x40])) (.incompleteHeader (.incomplete 2 1))
    (fun e => reprStr e)) && ok
  ok := (← checkErr "decode of a truncated two-octet length is incompleteHeader(2, 1)"
    (Http.H3.Frame.decode (octets [0x00, 0x40])) (.incompleteHeader (.incomplete 2 1))
    (fun e => reprStr e)) && ok
  ok := (← checkErr "decode of a truncated payload is incompletePayload(3, 2)"
    (Http.H3.Frame.decode (octets [0x00, 0x03, 0xaa, 0xbb]))
    (.incompletePayload 3 2) (fun e => reprStr e)) && ok
  ok := (← checkErr "decode of a truncated HEADERS payload is incompletePayload(4, 1)"
    (Http.H3.Frame.decode (octets [0x01, 0x04, 0xaa]))
    (.incompletePayload 4 1) (fun e => reprStr e)) && ok
  ok := (← checkFrameDecode "the valid control for incomplete input is a complete DATA frame"
    (octets [0x00, 0x02, 0xaa, 0xbb]) 0 ⟨.data, octets [0xaa, 0xbb]⟩ 4) && ok
  ok := (← checkFrameDecode "a sequence decode reads a second frame at a non-zero offset"
    (octets [0x00, 0x01, 0xff, 0x00, 0x02, 0xaa, 0xbb]) 3
    ⟨.data, octets [0xaa, 0xbb]⟩ 7) && ok

  -- GOAWAY identifier rule.
  match Http.H3.Frame.goAwayFrame 5 with
  | .error (.invalidGoAwayId 5) =>
    ok := (← pass "goAwayFrame refuses a non-multiple-of-four stream id") && ok
  | .error e =>
    ok := (← fail "goAwayFrame refuses a non-multiple-of-four stream id"
      s!"got {reprStr e}") && ok
  | .ok _ =>
    ok := (← fail "goAwayFrame refuses a non-multiple-of-four stream id" "accepted id 5") && ok
  ok := (← checkErr "decode refuses a GOAWAY stream id 5 as invalidGoAwayId"
    (Http.H3.Frame.decode (octets [0x07, 0x01, 0x05])) (.invalidGoAwayId 5)
    (fun e => reprStr e)) && ok
  ok := (← checkTrue "the invalid GOAWAY id maps to H3_ID_ERROR"
    (FrameErr.h3Code (.invalidGoAwayId 5) == .h3IdError)
    "invalidGoAwayId did not map to H3_ID_ERROR") && ok
  ok := (← checkFrameDecode "the valid control for GOAWAY id 5 is id 8"
    (octets [0x07, 0x01, 0x08]) 0 ⟨.goAway, octets [0x08]⟩ 3) && ok
  ok := (← checkFrameDecode "GOAWAY id 0 is a valid stream id"
    (octets [0x07, 0x01, 0x00]) 0 ⟨.goAway, octets [0x00]⟩ 3) && ok
  match Http.H3.Frame.decodeGoAway ⟨.goAway, octets [0x08]⟩ with
  | .ok goAway =>
    ok := (← checkNat "decodeGoAway reads stream id 8" goAway.streamId 8) && ok
  | .error e =>
    ok := (← fail "decodeGoAway reads stream id 8" s!"refused: {reprStr e}") && ok
  ok := (← checkErr "decodeGoAway refuses stream id 5"
    (Http.H3.Frame.decodeGoAway ⟨.goAway, octets [0x05]⟩)
    (.invalidGoAwayId 5) (fun e => reprStr e)) && ok

  -- Malformed single-varint payloads for CANCEL_PUSH, MAX_PUSH_ID, GOAWAY, PUSH_PROMISE.
  ok := (← checkMalformedDecode "CANCEL_PUSH with an empty payload is malformed"
    (octets [0x03, 0x00]) .cancelPush) && ok
  ok := (← checkMalformedDecode "CANCEL_PUSH with trailing bytes is malformed"
    (octets [0x03, 0x02, 0x03, 0x04]) .cancelPush) && ok
  ok := (← checkMalformedDecode "MAX_PUSH_ID with an empty payload is malformed"
    (octets [0x0d, 0x00]) .maxPushId) && ok
  ok := (← checkMalformedDecode "MAX_PUSH_ID with trailing bytes is malformed"
    (octets [0x0d, 0x02, 0x03, 0x04]) .maxPushId) && ok
  ok := (← checkMalformedDecode "GOAWAY with an empty payload is malformed"
    (octets [0x07, 0x00]) .goAway) && ok
  ok := (← checkMalformedDecode "GOAWAY with trailing bytes is malformed"
    (octets [0x07, 0x02, 0x08, 0x00]) .goAway) && ok
  ok := (← checkMalformedDecode "PUSH_PROMISE with an empty payload is malformed"
    (octets [0x05, 0x00]) .pushPromise) && ok
  ok := (← checkMalformedDecode "PUSH_PROMISE with a truncated push identifier is malformed"
    (octets [0x05, 0x01, 0x40]) .pushPromise) && ok
  ok := (← checkMalformedEncode "encoding CANCEL_PUSH with an empty payload is malformed"
    ⟨.cancelPush, ByteArray.empty⟩ .cancelPush) && ok
  ok := (← checkMalformedEncode "encoding GOAWAY with trailing bytes is malformed"
    ⟨.goAway, octets [0x08, 0x00]⟩ .goAway) && ok
  ok := (← checkErr "encoding GOAWAY with id 5 is invalidGoAwayId"
    (Http.H3.Frame.encode (⟨.goAway, octets [0x05]⟩ : FrameVal))
    (.invalidGoAwayId 5) (fun e => reprStr e)) && ok
  ok := (← checkMalformedEncode "encoding MAX_PUSH_ID with an empty payload is malformed"
    ⟨.maxPushId, ByteArray.empty⟩ .maxPushId) && ok
  ok := (← checkMalformedEncode "encoding PUSH_PROMISE with an empty payload is malformed"
    ⟨.pushPromise, ByteArray.empty⟩ .pushPromise) && ok
  ok := (← checkTrue "malformed single-varint payloads map to H3_FRAME_ERROR"
    (FrameErr.h3Code (.malformedPayload .goAway "x") == .h3FrameError)
    "malformedPayload did not map to H3_FRAME_ERROR") && ok
  ok := (← checkFrameDecode "the valid control for CANCEL_PUSH is push id 3"
    (octets [0x03, 0x01, 0x03]) 0 ⟨.cancelPush, octets [0x03]⟩ 3) && ok
  ok := (← checkFrameDecode "the valid control for MAX_PUSH_ID is push id 100"
    (octets [0x0d, 0x02, 0x40, 0x64]) 0 ⟨.maxPushId, octets [0x40, 0x64]⟩ 4) && ok
  ok := (← checkFrameDecode "PUSH_PROMISE with a single-byte push id and empty field section"
    (octets [0x05, 0x01, 0x02]) 0 ⟨.pushPromise, octets [0x02]⟩ 3) && ok
  ok := (← checkFrameDecode "the valid control for GOAWAY is stream id 8"
    (octets [0x07, 0x01, 0x08]) 0 ⟨.goAway, octets [0x08]⟩ 3) && ok

  -- SETTINGS frames with unknown or GREASE parameters succeed and ignore them.
  ok := (← checkFrameDecode "decode of a SETTINGS frame with a GREASE parameter succeeds"
    (octets [0x04, 0x04, 0x21, 0x07, 0x01, 0x05]) 0
    ⟨.settings, octets [0x21, 0x07, 0x01, 0x05]⟩ 6) && ok
  ok := (← checkFrameEncode
    "encode of a SETTINGS frame with a GREASE parameter writes exact bytes"
    ⟨.settings, octets [0x21, 0x07, 0x01, 0x05]⟩
    [0x04, 0x04, 0x21, 0x07, 0x01, 0x05]) && ok
  ok := (← checkFrameSettingsDecode
    "decodeSettings of a mixed GREASE and defined SETTINGS frame returns only the defined setting"
    ⟨.settings, octets [0x21, 0x07, 0x01, 0x05]⟩ #[⟨.qpackMaxTableCapacity, 5⟩]) && ok
  ok := (← checkFrameDecode
    "decode of a SETTINGS frame with only unknown 0x99 parameters succeeds"
    (octets [0x04, 0x03, 0x40, 0x99, 0x01]) 0
    ⟨.settings, octets [0x40, 0x99, 0x01]⟩ 5) && ok
  ok := (← checkFrameEncode
    "encode of a SETTINGS frame with only unknown 0x99 parameters writes exact bytes"
    ⟨.settings, octets [0x40, 0x99, 0x01]⟩
    [0x04, 0x03, 0x40, 0x99, 0x01]) && ok
  ok := (← checkFrameSettingsDecode
    "decodeSettings of an unknown-only SETTINGS frame is the empty setting list"
    ⟨.settings, octets [0x40, 0x99, 0x01]⟩ #[]) && ok
  ok := (← checkFrameSettingsDecode
    "decodeSettings of a GREASE-only SETTINGS frame is the empty setting list"
    ⟨.settings, octets [0x21, 0x07]⟩ #[]) && ok
  ok := (← checkSettingsFrame
    "settingsFrame builds a frame containing a GREASE parameter and a defined setting"
    #[⟨.unknown 0x21, 7⟩, ⟨.qpackMaxTableCapacity, 5⟩]) && ok
  ok := (← checkSettingsFrame
    "settingsFrame builds a frame containing only an unknown 0x99 setting"
    #[⟨.unknown 0x99, 1⟩]) && ok
  ok := (← checkErr "settingsFrame refuses duplicate unknown wire identifiers"
    (Http.H3.Frame.settingsFrame #[⟨.unknown 0x99, 1⟩, ⟨.unknown 0x99, 2⟩])
    (.settings (.duplicate (.unknown 0x99))) (fun e => reprStr e)) && ok

  -- SETTINGS payload errors inside frames preserve Settings.Error.h3Code.
  ok := (← checkErr
    "decode of a SETTINGS frame with reserved HTTP/2 id 0x02 preserves the reserved error"
    (Http.H3.Frame.decode (octets [0x04, 0x02, 0x02, 0x01]))
    (.settings (.reservedIdentifier (.unknown 0x02) 1)) (fun e => reprStr e)) && ok
  ok := (← checkTrue
    "the decoded SETTINGS reserved-identifier error maps to H3_SETTINGS_ERROR"
    (FrameErr.h3Code (.settings (.reservedIdentifier (.unknown 0x02) 1)) == .h3SettingsError)
    "settings reservedIdentifier did not map to H3_SETTINGS_ERROR") && ok
  for (wireId, value) in [(0x00, 5), (0x02, 1), (0x03, 2), (0x04, 3), (0x05, 4)] do
    ok := (← checkErr
      s!"decode of a SETTINGS frame with reserved id {Http.H3.Error.hexNat wireId} carries its value"
      (Http.H3.Frame.decode (octets [0x04, 0x02, wireId, value]))
      (.settings (.reservedIdentifier (Settings.Id.ofNat wireId) value))
      (fun e => reprStr e)) && ok
    ok := (← checkErr
      s!"encode of a SETTINGS frame with reserved id {Http.H3.Error.hexNat wireId} carries its value"
      (Http.H3.Frame.encode (⟨.settings, octets [wireId, value]⟩ : FrameVal))
      (.settings (.reservedIdentifier (Settings.Id.ofNat wireId) value))
      (fun e => reprStr e)) && ok
    ok := (← checkErr
      s!"settingsFrame refuses reserved HTTP/2 id {Http.H3.Error.hexNat wireId} with its value"
      (Http.H3.Frame.settingsFrame #[⟨Settings.Id.ofNat wireId, value⟩])
      (.settings (.reservedIdentifier (Settings.Id.ofNat wireId) value))
      (fun e => reprStr e)) && ok
    ok := (← checkTrue
      s!"the SETTINGS reserved id {Http.H3.Error.hexNat wireId} error maps to H3_SETTINGS_ERROR"
      (FrameErr.h3Code (.settings (.reservedIdentifier (Settings.Id.ofNat wireId) value))
        == .h3SettingsError)
      "reserved identifier did not preserve H3_SETTINGS_ERROR") && ok
  ok := (← checkErr "decode of a SETTINGS frame with duplicate id preserves the error"
    (Http.H3.Frame.decode (octets [0x04, 0x04, 0x01, 0x05, 0x01, 0x06]))
    (.settings (.duplicate .qpackMaxTableCapacity)) (fun e => reprStr e)) && ok
  ok := (← checkErr "decode of a SETTINGS frame with invalid value preserves the error"
    (Http.H3.Frame.decode (octets [0x04, 0x02, 0x08, 0x02]))
    (.settings (.invalidValue .enableConnectProtocol 2)) (fun e => reprStr e)) && ok
  ok := (← checkMalformedFrameSettings
    "decode of a malformed SETTINGS frame preserves the malformed error"
    (octets [0x04, 0x01, 0x01])) && ok
  ok := (← checkTrue "the decoded SETTINGS malformed error maps to H3_FRAME_ERROR"
    (FrameErr.h3Code (.settings (.malformed "x")) == .h3FrameError)
    "settings malformed did not map to H3_FRAME_ERROR") && ok
  ok := (← checkErr "decodeSettings accessor preserves the reserved SETTINGS error"
    (Http.H3.Frame.decodeSettings ⟨.settings, octets [0x02, 0x01]⟩)
    (.settings (.reservedIdentifier (.unknown 0x02) 1)) (fun e => reprStr e)) && ok
  ok := (← checkErr "encode validates a SETTINGS payload and refuses a reserved HTTP/2 setting"
    (Http.H3.Frame.encode (⟨.settings, octets [0x02, 0x01]⟩ : FrameVal))
    (.settings (.reservedIdentifier (.unknown 0x02) 1)) (fun e => reprStr e)) && ok
  ok := (← checkFrameDecode "the valid control for SETTINGS payload errors is a valid SETTINGS"
    (octets [0x04, 0x03, 0x01, 0x50, 0x00]) 0
    ⟨.settings, octets [0x01, 0x50, 0x00]⟩ 5) && ok

  -- Payload accessors refuse wrong frame types.
  ok := (← checkErr "decodeData refuses a HEADERS frame as wrongFrameType"
    (Http.H3.Frame.decodeData ⟨.headers, ByteArray.empty⟩)
    (.wrongFrameType .data .headers) (fun e => reprStr e)) && ok
  ok := (← checkErr "decodeHeaders refuses a DATA frame as wrongFrameType"
    (Http.H3.Frame.decodeHeaders ⟨.data, ByteArray.empty⟩)
    (.wrongFrameType .headers .data) (fun e => reprStr e)) && ok
  ok := (← checkErr "decodeSettings refuses a DATA frame as wrongFrameType"
    (Http.H3.Frame.decodeSettings ⟨.data, ByteArray.empty⟩)
    (.wrongFrameType .settings .data) (fun e => reprStr e)) && ok
  ok := (← checkErr "decodeGoAway refuses a DATA frame as wrongFrameType"
    (Http.H3.Frame.decodeGoAway ⟨.data, ByteArray.empty⟩)
    (.wrongFrameType .goAway .data) (fun e => reprStr e)) && ok
  ok := (← checkErr "decodeCancelPush refuses a DATA frame as wrongFrameType"
    (Http.H3.Frame.decodeCancelPush ⟨.data, ByteArray.empty⟩)
    (.wrongFrameType .cancelPush .data) (fun e => reprStr e)) && ok
  ok := (← checkErr "decodeMaxPushId refuses a DATA frame as wrongFrameType"
    (Http.H3.Frame.decodeMaxPushId ⟨.data, ByteArray.empty⟩)
    (.wrongFrameType .maxPushId .data) (fun e => reprStr e)) && ok
  ok := (← checkErr "decodePushPromise refuses a DATA frame as wrongFrameType"
    (Http.H3.Frame.decodePushPromise ⟨.data, ByteArray.empty⟩)
    (.wrongFrameType .pushPromise .data) (fun e => reprStr e)) && ok
  ok := (← checkTrue "wrongFrameType maps to H3_FRAME_UNEXPECTED"
    (FrameErr.h3Code (.wrongFrameType .data .headers) == .h3FrameUnexpected)
    "wrongFrameType did not map to H3_FRAME_UNEXPECTED") && ok
  match Http.H3.Frame.decodeData ⟨.data, octets [0xaa]⟩ with
  | .ok payload => ok := (← checkBytes "decodeData returns the DATA payload" payload (octets [0xaa])) && ok
  | .error e => ok := (← fail "decodeData returns the DATA payload" s!"got {reprStr e}") && ok
  match Http.H3.Frame.decodeHeaders ⟨.headers, octets [0xbb]⟩ with
  | .ok payload =>
    ok := (← checkBytes "decodeHeaders returns the HEADERS payload" payload (octets [0xbb])) && ok
  | .error e =>
    ok := (← fail "decodeHeaders returns the HEADERS payload" s!"got {reprStr e}") && ok
  match Http.H3.Frame.decodeSettings ⟨.settings, octets [0x01, 0x50, 0x00]⟩ with
  | .ok settings =>
    ok := (← checkTrue "decodeSettings returns the settings"
      (settings == #[⟨.qpackMaxTableCapacity, 4096⟩]) s!"got {reprStr settings}") && ok
  | .error e =>
    ok := (← fail "decodeSettings returns the settings" s!"got {reprStr e}") && ok
  match Http.H3.Frame.decodeCancelPush ⟨.cancelPush, octets [0x03]⟩ with
  | .ok cancel =>
    ok := (← checkNat "decodeCancelPush returns push id 3" cancel.pushId 3) && ok
  | .error e =>
    ok := (← fail "decodeCancelPush returns push id 3" s!"got {reprStr e}") && ok
  match Http.H3.Frame.decodeMaxPushId ⟨.maxPushId, octets [0x40, 0x64]⟩ with
  | .ok push =>
    ok := (← checkNat "decodeMaxPushId returns push id 100" push.pushId 100) && ok
  | .error e =>
    ok := (← fail "decodeMaxPushId returns push id 100" s!"got {reprStr e}") && ok
  match Http.H3.Frame.decodePushPromise ⟨.pushPromise, octets [0x02, 0xa1, 0xb2]⟩ with
  | .ok promise =>
    ok := (← checkTrue "decodePushPromise returns push id 2 and the field section"
      (promise.pushId == 2 && promise.fieldSection == octets [0xa1, 0xb2])
      s!"got id {promise.pushId}, section [{hex promise.fieldSection}]") && ok
  | .error e =>
    ok := (← fail "decodePushPromise returns push id 2 and the field section"
      s!"got {reprStr e}") && ok

  -- validateOnStream stream-kind rules with controls.
  ok := (← checkValidateOk "validateOnStream accepts DATA on a request stream"
    (Http.H3.Frame.validateOnStream .request (Http.H3.Frame.data ByteArray.empty))) && ok
  ok := (← checkErr "validateOnStream refuses DATA on a control stream"
    (Http.H3.Frame.validateOnStream .control (Http.H3.Frame.data ByteArray.empty))
    (.unexpectedOnStream .data .control) (fun e => reprStr e)) && ok
  ok := (← checkValidateOk "validateOnStream accepts HEADERS on a request stream"
    (Http.H3.Frame.validateOnStream .request (Http.H3.Frame.headers ByteArray.empty))) && ok
  ok := (← checkErr "validateOnStream refuses HEADERS on a control stream"
    (Http.H3.Frame.validateOnStream .control (Http.H3.Frame.headers ByteArray.empty))
    (.unexpectedOnStream .headers .control) (fun e => reprStr e)) && ok
  ok := (← checkValidateOk "validateOnStream accepts PUSH_PROMISE on a request stream"
    (Http.H3.Frame.validateOnStream .request ⟨.pushPromise, octets [0x02]⟩)) && ok
  ok := (← checkErr "validateOnStream refuses PUSH_PROMISE on a control stream"
    (Http.H3.Frame.validateOnStream .control ⟨.pushPromise, octets [0x02]⟩)
    (.unexpectedOnStream .pushPromise .control) (fun e => reprStr e)) && ok
  ok := (← checkValidateOk "validateOnStream accepts SETTINGS on a control stream"
    (Http.H3.Frame.validateOnStream .control ⟨.settings, ByteArray.empty⟩)) && ok
  ok := (← checkErr "validateOnStream refuses SETTINGS on a request stream"
    (Http.H3.Frame.validateOnStream .request ⟨.settings, ByteArray.empty⟩)
    (.unexpectedOnStream .settings .request) (fun e => reprStr e)) && ok
  ok := (← checkValidateOk "validateOnStream accepts GOAWAY on a control stream"
    (Http.H3.Frame.validateOnStream .control ⟨.goAway, octets [0x08]⟩)) && ok
  ok := (← checkErr "validateOnStream refuses GOAWAY on a request stream"
    (Http.H3.Frame.validateOnStream .request ⟨.goAway, octets [0x08]⟩)
    (.unexpectedOnStream .goAway .request) (fun e => reprStr e)) && ok
  ok := (← checkValidateOk "validateOnStream accepts CANCEL_PUSH on a control stream"
    (Http.H3.Frame.validateOnStream .control ⟨.cancelPush, octets [0x03]⟩)) && ok
  ok := (← checkErr "validateOnStream refuses CANCEL_PUSH on a request stream"
    (Http.H3.Frame.validateOnStream .request ⟨.cancelPush, octets [0x03]⟩)
    (.unexpectedOnStream .cancelPush .request) (fun e => reprStr e)) && ok
  ok := (← checkValidateOk "validateOnStream accepts MAX_PUSH_ID on a control stream"
    (Http.H3.Frame.validateOnStream .control ⟨.maxPushId, octets [0x03]⟩)) && ok
  ok := (← checkErr "validateOnStream refuses MAX_PUSH_ID on a request stream"
    (Http.H3.Frame.validateOnStream .request ⟨.maxPushId, octets [0x03]⟩)
    (.unexpectedOnStream .maxPushId .request) (fun e => reprStr e)) && ok
  ok := (← checkValidateOk "validateOnStream accepts an unknown extension type on a request stream"
    (Http.H3.Frame.validateOnStream .request ⟨.unknown 0x21, ByteArray.empty⟩)) && ok
  ok := (← checkValidateOk "validateOnStream accepts an unknown extension type on a control stream"
    (Http.H3.Frame.validateOnStream .control ⟨.unknown 0x21, ByteArray.empty⟩)) && ok
  ok := (← checkErr "validateOnStream refuses a reserved HTTP/2 type as reservedFrameType"
    (Http.H3.Frame.validateOnStream .request ⟨.reservedHttp2 2, ByteArray.empty⟩)
    (.reservedFrameType 2) (fun e => reprStr e)) && ok
  ok := (← checkErr "validateOnStream refuses reserved HTTP/2 type 8 on a request stream"
    (Http.H3.Frame.validateOnStream .request ⟨.reservedHttp2 8, ByteArray.empty⟩)
    (.reservedFrameType 8) (fun e => reprStr e)) && ok
  ok := (← checkErr "validateOnStream refuses reserved HTTP/2 type 8 on a control stream"
    (Http.H3.Frame.validateOnStream .control ⟨.reservedHttp2 8, ByteArray.empty⟩)
    (.reservedFrameType 8) (fun e => reprStr e)) && ok
  ok := (← checkValidateOk "validateOnStream accepts an unknown extension type 0x1f0"
    (Http.H3.Frame.validateOnStream .request ⟨.unknown 0x1f0, ByteArray.empty⟩)) && ok
  ok := (← checkErr "validateOnStream judges a recognized code carried as unknown by wire code"
    (Http.H3.Frame.validateOnStream .control ⟨.unknown 0, ByteArray.empty⟩)
    (.unexpectedOnStream .data .control) (fun e => reprStr e)) && ok
  ok := (← checkString "Frame.Error.describe names the declared length and limit"
    (FrameErr.describe (.frameTooLarge 5 4))
    "HTTP/3 frame payload 5 octets exceeds the maximum 4") && ok
  pure ok

/-! ## Field -/

def mkField (name value : String) : Field := ⟨name.toUTF8, value.toUTF8⟩

def mkFieldBytes (name : String) (value : ByteArray) : Field := ⟨name.toUTF8, value⟩

def checkFieldErr {α : Type} (label : String) (actual : Except Field.Error α)
    (expected : Field.Error) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {Field.Error.describe expected}, got {Field.Error.describe e}"
  | .ok _ => fail label s!"expected {Field.Error.describe expected}, got success"

def checkFieldOk {α : Type} (label : String) (actual : Except Field.Error α) : IO Bool :=
  match actual with
  | .ok _ => pass label
  | .error e => fail label s!"expected success, got {Field.Error.describe e}"

def checkFieldInvalidName {α : Type} (label : String) (actual : Except Field.Error α)
    (name : ByteArray) : IO Bool :=
  match actual with
  | .error (.invalidName actualName _) =>
    if actualName == name then pass label
    else fail label s!"expected invalidName for [{hex name}], got [{hex actualName}]"
  | .error e => fail label s!"expected invalidName, got {Field.Error.describe e}"
  | .ok _ => fail label "expected invalidName, got success"

def checkFieldInvalidValue {α : Type} (label : String) (actual : Except Field.Error α)
    (name : ByteArray) : IO Bool :=
  match actual with
  | .error (.invalidValue actualName _) =>
    if actualName == name then pass label
    else fail label s!"expected invalidValue for [{hex name}], got [{hex actualName}]"
  | .error e => fail label s!"expected invalidValue, got {Field.Error.describe e}"
  | .ok _ => fail label "expected invalidValue, got success"

def checkRequestHead (label : String) (actual : Except Field.Error RequestHeadVal)
    (expected : RequestHeadVal) : IO Bool :=
  match actual with
  | .ok head =>
    if head == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr head}"
  | .error e => fail label s!"expected success, got {Field.Error.describe e}"

def checkResponseHead (label : String) (actual : Except Field.Error ResponseHeadVal)
    (expected : ResponseHeadVal) : IO Bool :=
  match actual with
  | .ok head =>
    if head == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr head}"
  | .error e => fail label s!"expected success, got {Field.Error.describe e}"

def checkTrailers (label : String) (actual : Except Field.Error (Array Field))
    (expected : Array Field) : IO Bool :=
  match actual with
  | .ok trailers =>
    if trailers == expected then pass label
    else fail label s!"expected {expected.size} trailer fields, got {trailers.size}"
  | .error e => fail label s!"expected success, got {Field.Error.describe e}"

def obsValue : ByteArray := octets [0x41, 0x80, 0xff, 0x09]

def validRequestFields : Array Field := #[
  mkField ":method" "GET",
  mkField ":scheme" "https",
  mkField ":authority" "example.com",
  mkField ":path" "/items",
  mkFieldBytes "x-obs" obsValue,
  mkField "te" "trailers"]

def validRequestHead : RequestHeadVal := {
  method := "GET"
  scheme := "https"
  authority := "example.com"
  path := "/items"
  fields := #[mkFieldBytes "x-obs" obsValue, mkField "te" "trailers"] }

def connectFields : Array Field := #[
  mkField ":method" "CONNECT",
  mkField ":authority" "example.com:443",
  mkField "x-custom" "v"]

def checkFieldGroup : IO Bool := do
  let mut ok := true
  -- Byte predicates.
  ok := (← checkTrue "isLowercaseTokenByte accepts lowercase letters, digits and token marks"
    (Field.isLowercaseTokenByte (UInt8.ofNat 0x61)
      && Field.isLowercaseTokenByte (UInt8.ofNat 0x30)
      && Field.isLowercaseTokenByte (UInt8.ofNat 0x21)
      && Field.isLowercaseTokenByte (UInt8.ofNat 0x7e))
    "a lowercase token byte was refused") && ok
  ok := (← checkTrue "isLowercaseTokenByte refuses uppercase, colon, space and obs-text"
    (!Field.isLowercaseTokenByte (UInt8.ofNat 0x41)
      && !Field.isLowercaseTokenByte (UInt8.ofNat 0x3a)
      && !Field.isLowercaseTokenByte (UInt8.ofNat 0x20)
      && !Field.isLowercaseTokenByte (UInt8.ofNat 0x80))
    "a non-token byte was accepted") && ok
  ok := (← checkTrue "isFieldValueByte accepts HTAB, SP, visible ASCII and obs-text"
    (Field.isFieldValueByte (UInt8.ofNat 0x09)
      && Field.isFieldValueByte (UInt8.ofNat 0x20)
      && Field.isFieldValueByte (UInt8.ofNat 0x7e)
      && Field.isFieldValueByte (UInt8.ofNat 0x80)
      && Field.isFieldValueByte (UInt8.ofNat 0xff))
    "a valid field-value octet was refused") && ok
  ok := (← checkTrue "isFieldValueByte refuses NUL, CR, LF, DEL and other controls"
    (!Field.isFieldValueByte (UInt8.ofNat 0x00)
      && !Field.isFieldValueByte (UInt8.ofNat 0x0a)
      && !Field.isFieldValueByte (UInt8.ofNat 0x0d)
      && !Field.isFieldValueByte (UInt8.ofNat 0x1f)
      && !Field.isFieldValueByte (UInt8.ofNat 0x7f))
    "a control octet was accepted in a field value") && ok
  ok := (← checkTrue "isConnectionSpecific names the five forbidden fields case-insensitively"
    (Field.isConnectionSpecific "connection".toUTF8
      && Field.isConnectionSpecific "Proxy-Connection".toUTF8
      && Field.isConnectionSpecific "keep-alive".toUTF8
      && Field.isConnectionSpecific "transfer-encoding".toUTF8
      && Field.isConnectionSpecific "upgrade".toUTF8)
    "a connection-specific field was not recognised") && ok
  ok := (← checkTrue "isConnectionSpecific does not name ordinary fields"
    (!Field.isConnectionSpecific "content-length".toUTF8
      && !Field.isConnectionSpecific "te".toUTF8)
    "an ordinary field was called connection-specific") && ok
  -- fieldSectionSize exact accounting.
  ok := (← checkNat "fieldSectionSize of no fields is 0"
    (Field.fieldSectionSize #[]) 0) && ok
  ok := (← checkNat "fieldSectionSize charges name + value + 32 per field"
    (Field.fieldSectionSize #[mkField "abc" "de"]) (3 + 2 + 32)) && ok
  ok := (← checkNat "fieldSectionSize of the valid request head is exact"
    (Field.fieldSectionSize validRequestFields) 265) && ok
  -- validateName.
  ok := (← checkFieldOk "validateName accepts a lowercase token"
    (Field.validateName "content-type".toUTF8)) && ok
  ok := (← checkFieldOk "validateName accepts every token mark byte"
    (Field.validateName "x-token!#$%&'*+-.^_`|~".toUTF8)) && ok
  ok := (← checkFieldInvalidName "validateName refuses an empty name"
    (Field.validateName ByteArray.empty) ByteArray.empty) && ok
  ok := (← checkFieldErr "validateName refuses an uppercase letter as uppercaseName"
    (Field.validateName "Content-Type".toUTF8) (.uppercaseName "Content-Type".toUTF8)) && ok
  ok := (← checkFieldInvalidName "validateName refuses an embedded space"
    (Field.validateName "bad name".toUTF8) "bad name".toUTF8) && ok
  ok := (← checkFieldInvalidName "validateName refuses a colon (pseudo-header)"
    (Field.validateName ":method".toUTF8) ":method".toUTF8) && ok
  ok := (← checkFieldInvalidName "validateName refuses an obs-text byte"
    (Field.validateName (octets [0x61, 0x80])) (octets [0x61, 0x80])) && ok
  -- validateValue.
  ok := (← checkFieldOk "validateValue accepts HTAB, SP, visible ASCII and obs-text"
    (Field.validateValue "x".toUTF8 (octets [0x09, 0x20, 0x41, 0x7e, 0x80, 0xff]))) && ok
  ok := (← checkFieldInvalidValue "validateValue refuses NUL"
    (Field.validateValue "x".toUTF8 (octets [0x00])) "x".toUTF8) && ok
  ok := (← checkFieldInvalidValue "validateValue refuses LF"
    (Field.validateValue "x".toUTF8 (octets [0x61, 0x0a])) "x".toUTF8) && ok
  ok := (← checkFieldInvalidValue "validateValue refuses CR"
    (Field.validateValue "x".toUTF8 (octets [0x0d])) "x".toUTF8) && ok
  ok := (← checkFieldInvalidValue "validateValue refuses DEL"
    (Field.validateValue "x".toUTF8 (octets [0x7f])) "x".toUTF8) && ok
  ok := (← checkFieldInvalidValue "validateValue refuses another control octet"
    (Field.validateValue "x".toUTF8 (octets [0x1f])) "x".toUTF8) && ok
  -- validateField.
  ok := (← checkFieldOk "validateField accepts an ordinary field"
    (Field.validateField (mkField "x-custom" "value"))) && ok
  ok := (← checkFieldOk "validateField accepts te: trailers"
    (Field.validateField (mkField "te" "trailers"))) && ok
  ok := (← checkFieldErr "validateField refuses te with another value"
    (Field.validateField (mkField "te" "gzip"))
    (.teNotTrailers "gzip".toUTF8)) && ok
  ok := (← checkFieldErr "validateField refuses te with a mixed member list"
    (Field.validateField (mkField "te" "trailers, gzip"))
    (.teNotTrailers "trailers, gzip".toUTF8)) && ok
  for name in ["connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade"] do
    ok := (← checkFieldErr s!"validateField refuses the {name} field"
      (Field.validateField (mkField name "x")) (.connectionSpecific name.toUTF8)) && ok
  ok := (← checkFieldErr "validateField refuses an uppercase field name"
    (Field.validateField (mkField "X-Custom" "v"))
    (.uppercaseName "X-Custom".toUTF8)) && ok
  ok := (← checkFieldInvalidName "validateField refuses a colon pseudo-header name as invalidName"
    (Field.validateField (mkField ":path" "/")) ":path".toUTF8) && ok
  ok := (← checkFieldInvalidValue "validateField refuses a control byte in the value"
    (Field.validateField (mkFieldBytes "x-custom" (octets [0x61, 0x00, 0x62])))
    "x-custom".toUTF8) && ok
  -- validateRequestHead valid controls.
  ok := (← checkRequestHead "validateRequestHead accepts the valid request with obs-text and te"
    (Field.validateRequestHead validRequestFields) validRequestHead) && ok
  ok := (← checkRequestHead "validateRequestHead accepts an OPTIONS * request"
    (Field.validateRequestHead #[
      mkField ":method" "OPTIONS",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "*"])
    ⟨"OPTIONS", "https", "example.com", "*", #[]⟩) && ok
  ok := (← checkRequestHead "validateRequestHead accepts a CONNECT head"
    (Field.validateRequestHead connectFields)
    ⟨"CONNECT", "", "example.com:443", "", #[mkField "x-custom" "v"]⟩) && ok
  ok := (← checkRequestHead "validateRequestHead accepts a CONNECT head without regular fields"
    (Field.validateRequestHead #[
      mkField ":method" "CONNECT",
      mkField ":authority" "example.com"])
    ⟨"CONNECT", "", "example.com", "", #[]⟩) && ok
  -- validateRequestHead refusals paired with valid controls.
  ok := (← checkFieldErr "validateRequestHead refuses a pseudo-header after a regular field"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField "x-regular" "v",
      mkField ":path" "/"])
    (.pseudoAfterRegular ":path".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a duplicate pseudo-header"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":method" "POST",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "/"])
    (.duplicatePseudo ":method".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses an unknown pseudo-header"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "/",
      mkField ":status" "200"])
    (.unknownPseudo ":status".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a missing :path"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":authority" "example.com"])
    (.missingPseudo ":path")) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a missing :method"
    (Field.validateRequestHead #[
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "/"])
    (.missingPseudo ":method")) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a missing :scheme"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":authority" "example.com",
      mkField ":path" "/"])
    (.missingPseudo ":scheme")) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a missing :authority"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":path" "/"])
    (.missingPseudo ":authority")) && ok
  ok := (← checkFieldErr "validateRequestHead refuses CONNECT with :scheme"
    (Field.validateRequestHead #[
      mkField ":method" "CONNECT",
      mkField ":scheme" "https",
      mkField ":authority" "example.com"])
    (.forbiddenPseudo ":scheme".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses CONNECT with :path"
    (Field.validateRequestHead #[
      mkField ":method" "CONNECT",
      mkField ":authority" "example.com",
      mkField ":path" "/"])
    (.forbiddenPseudo ":path".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses CONNECT without :authority"
    (Field.validateRequestHead #[mkField ":method" "CONNECT"])
    (.missingPseudo ":authority")) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a method with a space"
    (Field.validateRequestHead #[
      mkField ":method" "GE T",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "/"])
    (.invalidMethod "GE T".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses an empty :method as emptyPseudo"
    (Field.validateRequestHead #[
      mkField ":method" "",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "/"])
    (.emptyPseudo ":method".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses an invalid :scheme"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "1http",
      mkField ":authority" "example.com",
      mkField ":path" "/"])
    (.invalidScheme "1http".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses an :authority with a space"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":authority" "ex ample",
      mkField ":path" "/"])
    (.invalidAuthority "ex ample".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a :path with obs-text"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkFieldBytes ":path" (octets [0x2f, 0x80])])
    (.invalidPath (octets [0x2f, 0x80]))) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a :path not led by a slash"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "relative"])
    (.invalidPath "relative".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses * on a GET request"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "*"])
    (.invalidPath "*".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a fragment in :path"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "/a#b"])
    (.invalidPath "/a#b".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a connection-specific regular field"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "/",
      mkField "connection" "keep-alive"])
    (.connectionSpecific "connection".toUTF8)) && ok
  ok := (← checkFieldErr "validateRequestHead refuses a te field other than trailers"
    (Field.validateRequestHead #[
      mkField ":method" "GET",
      mkField ":scheme" "https",
      mkField ":authority" "example.com",
      mkField ":path" "/",
      mkField "te" "gzip"])
    (.teNotTrailers "gzip".toUTF8)) && ok
  -- Request field-section size boundary.
  ok := (← checkRequestHead "validateRequestHead accepts the field section at its exact limit"
    (Field.validateRequestHead validRequestFields (some 265)) validRequestHead) && ok
  ok := (← checkFieldErr "validateRequestHead refuses the field section one octet over its limit"
    (Field.validateRequestHead validRequestFields (some 264))
    (.fieldSectionTooLarge 265 264)) && ok
  ok := (← checkTrue "fieldSectionTooLarge maps to H3_EXCESSIVE_LOAD"
    (Field.Error.h3Code (.fieldSectionTooLarge 265 264) == .h3ExcessiveLoad)
    "fieldSectionTooLarge did not map to H3_EXCESSIVE_LOAD") && ok
  -- validateResponseHead valid controls.
  ok := (← checkResponseHead "validateResponseHead accepts :status 200"
    (Field.validateResponseHead #[mkField ":status" "200"])
    ⟨200, #[]⟩) && ok
  ok := (← checkResponseHead "validateResponseHead accepts :status 100"
    (Field.validateResponseHead #[mkField ":status" "100"])
    ⟨100, #[]⟩) && ok
  ok := (← checkResponseHead "validateResponseHead accepts :status 999"
    (Field.validateResponseHead #[mkField ":status" "999"])
    ⟨999, #[]⟩) && ok
  ok := (← checkResponseHead
    "validateResponseHead preserves obs-text and te: trailers regular fields"
    (Field.validateResponseHead #[
      mkField ":status" "200",
      mkFieldBytes "x-obs" obsValue,
      mkField "te" "trailers"])
    ⟨200, #[mkFieldBytes "x-obs" obsValue, mkField "te" "trailers"]⟩) && ok
  -- validateResponseHead refusals paired with valid controls.
  ok := (← checkFieldErr "validateResponseHead refuses a missing :status"
    (Field.validateResponseHead #[mkField "x" "y"]) (.missingPseudo ":status")) && ok
  ok := (← checkFieldErr "validateResponseHead refuses :status 099"
    (Field.validateResponseHead #[mkField ":status" "099"])
    (.invalidStatus "099".toUTF8)) && ok
  ok := (← checkFieldErr "validateResponseHead refuses :status 000"
    (Field.validateResponseHead #[mkField ":status" "000"])
    (.invalidStatus "000".toUTF8)) && ok
  ok := (← checkFieldErr "validateResponseHead refuses a four-digit :status"
    (Field.validateResponseHead #[mkField ":status" "1000"])
    (.invalidStatus "1000".toUTF8)) && ok
  ok := (← checkFieldErr "validateResponseHead refuses a non-digit :status"
    (Field.validateResponseHead #[mkField ":status" "2a0"])
    (.invalidStatus "2a0".toUTF8)) && ok
  ok := (← checkFieldErr "validateResponseHead refuses an empty :status as emptyPseudo"
    (Field.validateResponseHead #[mkField ":status" ""])
    (.emptyPseudo ":status".toUTF8)) && ok
  ok := (← checkFieldErr "validateResponseHead refuses a duplicate :status"
    (Field.validateResponseHead #[mkField ":status" "200", mkField ":status" "201"])
    (.duplicatePseudo ":status".toUTF8)) && ok
  ok := (← checkFieldErr "validateResponseHead refuses an unknown pseudo-header"
    (Field.validateResponseHead #[mkField ":status" "200", mkField ":reason" "ok"])
    (.unknownPseudo ":reason".toUTF8)) && ok
  ok := (← checkFieldErr "validateResponseHead refuses a pseudo-header after a regular field"
    (Field.validateResponseHead #[mkField "x" "y", mkField ":status" "200"])
    (.pseudoAfterRegular ":status".toUTF8)) && ok
  ok := (← checkFieldErr "validateResponseHead refuses a connection-specific field"
    (Field.validateResponseHead #[mkField ":status" "200", mkField "connection" "close"])
    (.connectionSpecific "connection".toUTF8)) && ok
  ok := (← checkFieldErr "validateResponseHead refuses an uppercase regular field name"
    (Field.validateResponseHead #[mkField ":status" "200", mkField "Content-Type" "text/plain"])
    (.uppercaseName "Content-Type".toUTF8)) && ok
  ok := (← checkFieldInvalidValue "validateResponseHead refuses a control byte in a value"
    (Field.validateResponseHead #[
      mkField ":status" "200",
      mkFieldBytes "x-custom" (octets [0x61, 0x00])])
    "x-custom".toUTF8) && ok
  ok := (← checkResponseHead "validateResponseHead accepts its field section at the exact limit"
    (Field.validateResponseHead #[mkField ":status" "200"] (some 42))
    ⟨200, #[]⟩) && ok
  ok := (← checkFieldErr "validateResponseHead refuses its field section one octet over"
    (Field.validateResponseHead #[mkField ":status" "200"] (some 41))
    (.fieldSectionTooLarge 42 41)) && ok
  -- validateTrailers.
  let trailerFields : Array Field := #[
    mkField "x-trailer" "value",
    mkField "te" "trailers",
    mkFieldBytes "x-obs" obsValue]
  ok := (← checkTrailers "validateTrailers accepts regular fields with obs-text and te"
    (Field.validateTrailers trailerFields) trailerFields) && ok
  ok := (← checkTrailers "validateTrailers accepts an empty trailer section"
    (Field.validateTrailers #[]) #[]) && ok
  ok := (← checkFieldErr "validateTrailers refuses a pseudo-header"
    (Field.validateTrailers #[mkField ":path" "/"])
    (.unknownPseudo ":path".toUTF8)) && ok
  ok := (← checkFieldErr "validateTrailers refuses a connection-specific field"
    (Field.validateTrailers #[mkField "upgrade" "h2c"])
    (.connectionSpecific "upgrade".toUTF8)) && ok
  ok := (← checkFieldErr "validateTrailers refuses an uppercase field name"
    (Field.validateTrailers #[mkField "X-Trailer" "v"])
    (.uppercaseName "X-Trailer".toUTF8)) && ok
  ok := (← checkFieldInvalidValue "validateTrailers refuses a control byte in a value"
    (Field.validateTrailers #[mkFieldBytes "x-trailer" (octets [0x0a])])
    "x-trailer".toUTF8) && ok
  ok := (← checkFieldErr "validateTrailers refuses a te field other than trailers"
    (Field.validateTrailers #[mkField "te" "gzip"])
    (.teNotTrailers "gzip".toUTF8)) && ok
  let trailerSize := Field.fieldSectionSize trailerFields
  ok := (← checkNat "the trailer field section size is exact"
    trailerSize (9 + 5 + 32 + 2 + 8 + 32 + 5 + 4 + 32)) && ok
  ok := (← checkTrailers "validateTrailers accepts the section at its exact limit"
    (Field.validateTrailers trailerFields (some trailerSize)) trailerFields) && ok
  ok := (← checkFieldErr "validateTrailers refuses the section one octet over its limit"
    (Field.validateTrailers trailerFields (some (trailerSize - 1)))
    (.fieldSectionTooLarge trailerSize (trailerSize - 1))) && ok
  pure ok

end H3CodecContract

open H3CodecContract

def main : IO Unit := do
  let mut ok := true
  ok := (← checkVarIntGroup) && ok
  ok := (← checkErrorCodeGroup) && ok
  ok := (← checkSettingsGroup) && ok
  ok := (← checkFrameGroup) && ok
  ok := (← checkFieldGroup) && ok
  if ok then
    IO.println "FrameContract: all assertions passed"
  else
    throw (IO.userError "FrameContract: at least one assertion failed")

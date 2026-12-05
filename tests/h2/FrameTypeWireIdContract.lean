/-
  Contract: a frame's type-specific rules follow the wire identifier, not the constructor
  that carries it, so a recognized type code carried as `.unknown` is validated as that type.

  Actor: an HTTP/2 codec consumer constructing frames whose `.unknown` constructor carries
  either a recognized type code or a genuinely unknown code.

  Boundary: an ordinary consumer imports the public `Http.H2.Codec` facade, calls the public
  `Frame.encode` and `Frame.applicationPayload?`, and for the unknown-code control also calls
  the public `Frame.decode`.

  Given: `FrameType.unknown` can name a code the codec defines. The targets are SETTINGS
  (`0x04`) on stream 1 with a structurally valid six-octet parameter list; DATA (`0x00`) on
  stream 0 with an empty payload; SETTINGS (`0x04`) on stream 0 with one payload octet; DATA
  (`0x00`) on stream 1 with PADDED and an empty payload; and HEADERS (`0x01`) on stream 1 with
  PRIORITY and an empty payload. The control is `0xf0`, which no frame type defines, with no
  flags, stream 7, and payload `[0xaa, 0xbb]`.

  Outcome: encoding the first SETTINGS alias returns `invalidStreamId .settings 1`; encoding
  the DATA alias on stream 0 returns `invalidStreamId .data 0`; encoding the malformed
  SETTINGS alias returns `invalidSettingsPayload 1`; the PADDED DATA alias's application
  payload returns `invalidPadding 0 0`; and the PRIORITY HEADERS alias's application payload
  returns `invalidPriorityField`. The true-unknown control encodes to exactly
  `[00 00 02 f0 00 00 00 00 07 aa bb]`, decodes to that same frame while consuming all eleven
  octets, and re-encodes to the identical bytes.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/FrameTypeWireIdContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec

namespace H2FrameTypeWireIdContract

/-! ## Values and display -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

/-! ## Reporting -/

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

def checkBytes (label : String) (actual expected : ByteArray) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{hex expected}], got [{hex actual}]"

def checkEncodeError (label : String) (actual : Except FrameError ByteArray)
    (expected : FrameError) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr e}"
  | .ok bytes =>
    fail label s!"expected {reprStr expected}, encoded [{hex bytes}]"

def checkPayloadError (label : String) (actual : Except FrameError ByteArray)
    (expected : FrameError) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr e}"
  | .ok bytes =>
    fail label s!"expected {reprStr expected}, got application payload [{hex bytes}]"

/-! ## The frames -/

/-- A structurally valid SETTINGS parameter list: one identifier/value pair. -/
def settingsPayload : ByteArray := octets [0x00, 0x01, 0x00, 0x00, 0x00, 0x00]

/-- SETTINGS is a connection-level frame, so stream 1 violates its stream-identifier rule. -/
def settingsAliasOnStream : Frame :=
  ⟨.unknown 0x04, Flags.none, 1, settingsPayload⟩

/-- DATA is a stream-level frame, so stream 0 violates its stream-identifier rule. -/
def dataAliasOnStreamZero : Frame :=
  ⟨.unknown 0x00, Flags.none, 0, octets []⟩

/-- A SETTINGS payload that is not a whole number of six-octet parameters. -/
def settingsAliasMalformed : Frame :=
  ⟨.unknown 0x04, Flags.none, 0, octets [0x00]⟩

/-- A PADDED DATA payload with no pad-length octet at all. -/
def paddedDataAlias : Frame :=
  ⟨.unknown 0x00, Flags.padded, 1, octets []⟩

/-- A PRIORITY HEADERS payload too short for the five priority octets. -/
def priorityHeadersAlias : Frame :=
  ⟨.unknown 0x01, Flags.priority, 1, octets []⟩

/-- A genuinely unknown type code, kept as an opaque payload on its stream. -/
def unknownControl : Frame :=
  ⟨.unknown 0xf0, Flags.none, 7, octets [0xaa, 0xbb]⟩

/-- The exact wire bytes the true-unknown control must produce. -/
def unknownControlBytes : ByteArray :=
  octets [0x00, 0x00, 0x02, 0xf0, 0x00, 0x00, 0x00, 0x00, 0x07, 0xaa, 0xbb]

/-! ## The contract -/

def checkWireType : IO Bool := do
  let mut ok := true
  ok := (← checkEncodeError
    "a SETTINGS type code carried as unknown on stream 1 is refused by its stream rule"
    (encode settingsAliasOnStream) (.invalidStreamId .settings 1)) && ok
  ok := (← checkEncodeError
    "a DATA type code carried as unknown on stream 0 is refused by its stream rule"
    (encode dataAliasOnStreamZero) (.invalidStreamId .data 0)) && ok
  ok := (← checkEncodeError
    "a SETTINGS type code carried as unknown with a malformed payload is refused"
    (encode settingsAliasMalformed) (.invalidSettingsPayload 1)) && ok
  ok := (← checkPayloadError
    "a PADDED DATA type code carried as unknown with an empty payload is refused"
    (applicationPayload? paddedDataAlias) (.invalidPadding 0 0)) && ok
  ok := (← checkPayloadError
    "a PRIORITY HEADERS type code carried as unknown with a short payload is refused"
    (applicationPayload? priorityHeadersAlias) (.invalidPriorityField)) && ok
  match encode unknownControl with
  | .error e =>
    ok := (← fail "a truly unknown frame type encodes to its exact wire bytes"
      (reprStr e)) && ok
  | .ok bytes =>
    ok := (← checkBytes "a truly unknown frame type encodes to its exact wire bytes"
      bytes unknownControlBytes) && ok
    match decode unknownControlBytes with
    | .error e =>
      ok := (← fail "a truly unknown frame type decodes to its original frame"
        (reprStr e)) && ok
    | .ok (frame, consumed) =>
      ok := (← checkNat "decoding a truly unknown frame consumes all its bytes"
        consumed unknownControlBytes.size) && ok
      ok := (← checkTrue "the decoded frame is the truly unknown type code"
        (frame.frameType == .unknown 0xf0)
        s!"expected FrameType.unknown 0xf0, got {reprStr frame.frameType}") && ok
      ok := (← checkTrue "the decoded frame keeps its stream identifier"
        (frame.streamId == 7)
        s!"expected stream 7, got {frame.streamId}") && ok
      ok := (← checkTrue "the decoded frame keeps its flags"
        (frame.flags == Flags.none)
        s!"expected no flags, got {frame.flags.raw}") && ok
      ok := (← checkBytes "the decoded frame keeps its opaque payload"
        frame.payload (octets [0xaa, 0xbb])) && ok
      match encode frame with
      | .error e =>
        ok := (← fail "re-encoding a decoded truly unknown frame returns the same bytes"
          (reprStr e)) && ok
      | .ok bytes =>
        ok := (← checkBytes
          "re-encoding a decoded truly unknown frame returns the same bytes"
          bytes unknownControlBytes) && ok
  pure ok

end H2FrameTypeWireIdContract

open H2FrameTypeWireIdContract

def main : IO Unit := do
  let ok ← checkWireType
  if ok then
    IO.println "FrameTypeWireIdContract: all assertions passed"
  else
    throw (IO.userError "FrameTypeWireIdContract: at least one assertion failed")

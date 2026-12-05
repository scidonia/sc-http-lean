/-
  Contract: a SETTINGS frame's parameters survive the public frame round-trip, with the wire
  identifier naming the parameter and a genuinely unknown identifier kept as it arrived.

  Actor: an HTTP/2 peer sending SETTINGS parameters to a consumer.

  Boundary: the consumer constructs `Settings.frame`, sends it through public `Frame.encode`
  and `Frame.decode`, then parses the decoded frame with public `Settings.decode`.

  Given: the target parameters are `headerTableSize = 256` and unknown wire ID `0x99 = 7`;
  the control carries only the unknown `0x99 = 7` parameter.

  Outcome: the target's exact wire bytes are
  `00 00 0c 04 00 00 00 00 00 | 00 01 00 00 01 00 | 00 99 00 00 00 07`, the parsed list
  equals the input pair in order, and the frame consumes all 21 octets. The control decodes
  to exactly `#[unknown 0x99 = 7]`.

  Why: a SETTINGS identifier is the wire meaning of the parameter; a known identifier must
  come back as that parameter and an unknown one must stay opaque.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/SettingsRoundTripContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec

namespace H2SettingsRoundTripContract

/-! ## Values and display -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def showSetting (setting : Settings.Setting) : String :=
  s!"{reprStr setting.id}={setting.value}"

def showSettings (settings : Array Settings.Setting) : String :=
  String.intercalate ", " (settings.toList.map showSetting)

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

def checkSettings (label : String) (actual expected : Array Settings.Setting) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{showSettings expected}], got [{showSettings actual}]"

/-! ## The parameters -/

/-- The target parameters: a known table-size parameter and a genuinely unknown identifier. -/
def parameters : Array Settings.Setting :=
  #[⟨.headerTableSize, 256⟩, ⟨.unknown 0x99, 7⟩]

/-- The control: only the unknown identifier. -/
def controlParameters : Array Settings.Setting :=
  #[⟨.unknown 0x99, 7⟩]

/-- The exact wire bytes the target must produce: length 12, type SETTINGS, no flags, stream
0, then `00 01 00 00 01 00` and `00 99 00 00 00 07`. -/
def targetBytes : ByteArray :=
  octets [0x00, 0x00, 0x0c, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x01, 0x00, 0x00, 0x01, 0x00,
    0x00, 0x99, 0x00, 0x00, 0x00, 0x07]

/-! ## The contract -/

def checkTarget : IO Bool := do
  let mut ok := true
  match Settings.frame parameters with
  | .error e =>
    ok := (← fail "the target SETTINGS frame is built" (reprStr e)) && ok
  | .ok frame =>
    match encode frame with
    | .error e =>
      ok := (← fail "the target SETTINGS frame is written" (reprStr e)) && ok
    | .ok bytes =>
      ok := (← checkBytes "the SETTINGS frame has its exact wire bytes"
        bytes targetBytes) && ok
      match decode bytes with
      | .error e =>
        ok := (← fail "the SETTINGS frame decodes" (reprStr e)) && ok
      | .ok (decoded, consumed) =>
        ok := (← checkNat "the SETTINGS frame consumes all 21 octets"
          consumed targetBytes.size) && ok
        match Settings.decode decoded with
        | .error e =>
          ok := (← fail "the SETTINGS parameters parse" (reprStr e)) && ok
        | .ok parsed =>
          ok := (← checkSettings
            "the parsed parameters equal the input pair in order"
            parsed parameters) && ok
  pure ok

def checkControl : IO Bool := do
  let mut ok := true
  match Settings.frame controlParameters with
  | .error e =>
    ok := (← fail "the unknown-identifier control frame is built" (reprStr e)) && ok
  | .ok frame =>
    match encode frame with
    | .error e =>
      ok := (← fail "the unknown-identifier control frame is written" (reprStr e)) && ok
    | .ok bytes =>
      match decode bytes with
      | .error e =>
        ok := (← fail "the unknown-identifier control frame decodes" (reprStr e)) && ok
      | .ok (decoded, _) =>
        match Settings.decode decoded with
        | .error e =>
          ok := (← fail "the unknown-identifier control parses" (reprStr e)) && ok
        | .ok parsed =>
          ok := (← checkSettings
            "the control decodes to exactly the unknown 0x99 parameter"
            parsed controlParameters) && ok
  pure ok

end H2SettingsRoundTripContract

open H2SettingsRoundTripContract

def main : IO Unit := do
  let mut ok := true
  ok := (← checkTarget) && ok
  ok := (← checkControl) && ok
  if ok then
    IO.println "SettingsRoundTripContract: all assertions passed"
  else
    throw (IO.userError "SettingsRoundTripContract: at least one assertion failed")

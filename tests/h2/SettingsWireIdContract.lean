/-
  Contract: SETTINGS encoding validates the wire identifier, not the caller's constructor.

  Actor: an HTTP/2 consumer constructing a local SETTINGS parameter list.

  Boundary: an ordinary consumer imports `Http.H2.Codec` and calls public `Settings.encode`.

  Given: the target list contains `⟨.unknown 2, 2⟩`, whose wire identifier is the known
  `ENABLE_PUSH` with the invalid value 2. A same-run control contains `⟨.unknown 7, 2⟩`, an
  actually unknown wire identifier.

  Outcome: the target returns `SettingsError.invalidEnablePush 2`; the control returns
  exactly the wire bytes `00 07 00 00 00 02`, binding the unknown identifier and its value to
  the encoded wire bytes.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/SettingsWireIdContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec

namespace H2SettingsWireIdContract

/-! ## Values and display -/

def bytesOf (octets : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (octets.map fun n => UInt8.ofNat n))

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

def checkBytes (label : String) (actual expected : ByteArray) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{hex expected}], got [{hex actual}]"

/-! ## The parameter lists -/

/-- The target list: the caller names an actually known wire identifier as `.unknown`. -/
def target : Array Settings.Setting := #[⟨.unknown 2, 2⟩]

/-- The control list: wire identifier 7 is not one this codec defines. -/
def control : Array Settings.Setting := #[⟨.unknown 7, 2⟩]

def checkWireId : IO Bool := do
  let a ←
    match Settings.encode target with
    | .error e =>
      if e == Settings.SettingsError.invalidEnablePush 2 then
        pass "an unknown constructor naming ENABLE_PUSH is refused at value 2"
      else
        fail "an unknown constructor naming ENABLE_PUSH is refused at value 2"
          s!"expected SettingsError.invalidEnablePush 2, got {repr e}"
    | .ok bytes =>
      fail "an unknown constructor naming ENABLE_PUSH is refused at value 2"
        s!"expected SettingsError.invalidEnablePush 2, encoded [{hex bytes}]"
  let b ←
    match Settings.encode control with
    | .ok bytes =>
      checkBytes "an actually unknown wire identifier encodes its exact bytes" bytes
        (bytesOf [0x00, 0x07, 0x00, 0x00, 0x00, 0x02])
    | .error e =>
      fail "an actually unknown wire identifier encodes its exact bytes"
        s!"expected [000700000002], got {repr e}"
  pure (a && b)

end H2SettingsWireIdContract

open H2SettingsWireIdContract

def main : IO Unit := do
  let ok ← checkWireId
  if ok then
    IO.println "SettingsWireIdContract: all assertions passed"
  else
    throw (IO.userError "SettingsWireIdContract: at least one assertion failed")

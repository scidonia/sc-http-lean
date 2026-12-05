/-
  Contract: a padded HEADERS frame that also carries the priority field exposes exactly its
  HPACK field block, without the pad-length octet, the five priority octets, or the trailing
  padding.

  Actor: an HTTP/2 peer sending a padded, priority HEADERS frame to a codec consumer.

  Boundary: an ordinary consumer imports the public `Http.H2.Codec` facade, encodes a public
  `Frame`, decodes the resulting wire bytes, and obtains the public `applicationPayload?`
  result from the decoded frame.

  Given: the target is HEADERS on stream 1 with PADDED, PRIORITY and END_HEADERS. Its wire
  payload is pad length 2, the five priority octets `[0x00, 0x00, 0x00, 0x00, 0x00]`, the
  one-octet complete field block `0x82`, and two zero padding octets. The same-run control is
  HEADERS on stream 1 with PADDED and END_HEADERS but no PRIORITY: pad length 2, the same
  field block, and two zero padding octets.

  Outcome: both parsed application payloads equal exactly the original field-block bytes
  `[0x82]`. The target result excludes the pad-length octet, all five priority octets, and the
  trailing padding; the control proves the PADDED-only stripping path in the same run.

  Why: a peer's priority field is framing metadata, not part of the header list a consumer
  decodes, so it must not leak into the HPACK field block.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/PaddedHeadersPayloadContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec

namespace H2PaddedHeadersPayloadContract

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

def checkPayload (label : String) (actual : Except FrameError ByteArray)
    (expected : ByteArray) : IO Bool :=
  match actual with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"expected the application payload, got {reprStr e}"

/-! ## The frames -/

/-- The complete one-octet field block `0x82`, the indexed `:method: GET`. -/
def fieldBlock : ByteArray := octets [0x82]

/-- The five priority octets: no exclusive bit, stream dependency 0, weight 0. -/
def priorityField : ByteArray := octets [0x00, 0x00, 0x00, 0x00, 0x00]

/-- The target wire payload: pad length 2, priority field, field block, two pad octets. -/
def targetPayload : ByteArray :=
  octets [0x02] ++ priorityField ++ fieldBlock ++ octets [0x00, 0x00]

/-- The control wire payload: pad length 2, field block, two pad octets. -/
def controlPayload : ByteArray := octets [0x02] ++ fieldBlock ++ octets [0x00, 0x00]

def targetFlags : Flags :=
  Flags.union (Flags.union Flags.padded Flags.priority) Flags.endHeaders

def controlFlags : Flags := Flags.union Flags.padded Flags.endHeaders

/-- The padded, priority target frame on stream 1. -/
def targetFrame : Frame := ⟨.headers, targetFlags, 1, targetPayload⟩

/-- The PADDED-only control frame on stream 1. -/
def controlFrame : Frame := ⟨.headers, controlFlags, 1, controlPayload⟩

/-! ## The contract -/

def checkTarget : IO Bool := do
  let mut ok := true
  match encode targetFrame with
  | .error e =>
    ok := (← fail "a padded, priority HEADERS frame is written" (reprStr e)) && ok
  | .ok bytes =>
    match decode bytes with
    | .error e =>
      ok := (← fail "a padded, priority HEADERS frame decodes" (reprStr e)) && ok
    | .ok (frame, consumed) =>
      ok := (← checkNat "the padded, priority HEADERS frame consumes its bytes"
        consumed bytes.size) && ok
      ok := (← checkTrue
        "the decoded frame is HEADERS on stream 1 with PADDED, PRIORITY and END_HEADERS"
        (frame.frameType == .headers && frame.streamId == 1 && frame.flags == targetFlags)
        s!"expected HEADERS on stream 1 with flags 0x2c, got {reprStr frame.frameType} \
           on stream {frame.streamId} with flags 0x{hex (ByteArray.mk #[frame.flags.raw])}")
        && ok
      ok := (← checkBytes "the decoded frame keeps its complete wire payload"
        frame.payload targetPayload) && ok
      ok := (← checkPayload
        "a padded, priority HEADERS frame exposes exactly its field block"
        (applicationPayload? frame) fieldBlock) && ok
  pure ok

def checkControl : IO Bool := do
  let mut ok := true
  match encode controlFrame with
  | .error e =>
    ok := (← fail "the PADDED-only HEADERS control frame is written" (reprStr e)) && ok
  | .ok bytes =>
    match decode bytes with
    | .error e =>
      ok := (← fail "the PADDED-only HEADERS control frame decodes" (reprStr e)) && ok
    | .ok (frame, consumed) =>
      ok := (← checkNat "the PADDED-only HEADERS control frame consumes its bytes"
        consumed bytes.size) && ok
      ok := (← checkTrue
        "the decoded control frame is HEADERS on stream 1 with PADDED and END_HEADERS"
        (frame.frameType == .headers && frame.streamId == 1 && frame.flags == controlFlags)
        s!"expected HEADERS on stream 1 with flags 0x0c, got {reprStr frame.frameType} \
           on stream {frame.streamId} with flags 0x{hex (ByteArray.mk #[frame.flags.raw])}")
        && ok
      ok := (← checkBytes "the decoded control frame keeps its complete wire payload"
        frame.payload controlPayload) && ok
      ok := (← checkPayload
        "a PADDED-only HEADERS frame exposes exactly its field block"
        (applicationPayload? frame) fieldBlock) && ok
  pure ok

end H2PaddedHeadersPayloadContract

open H2PaddedHeadersPayloadContract

def main : IO Unit := do
  let targetOk ← checkTarget
  let controlOk ← checkControl
  if targetOk && controlOk then
    IO.println "PaddedHeadersPayloadContract: all assertions passed"
  else
    throw (IO.userError "PaddedHeadersPayloadContract: at least one assertion failed")

/-
  Contract: a DATA frame's END_STREAM flag is written and read back in the 9-octet header,
  and the frame round-trips through the public encode/decode pair.

  Actor: an HTTP/2 codec consumer sending a DATA frame with END_STREAM.

  Boundary: an ordinary consumer imports the public `Http.H2.Codec` facade, calls the public
  `Frame.encode`, then gives the exact resulting bytes to public `Frame.decode`.

  Given: the target is DATA, flags END_STREAM, stream 7, payload `[0xaa, 0xbb]`. The same-run
  control has the same type, stream and payload with no flags.

  Outcome: the target's exact wire bytes are `00 00 02 00 01 00 00 00 07 aa bb`. Decoding
  reports length 2, DATA, flags `0x01`, stream 7, the same two payload octets, and consumes
  all eleven octets; re-encoding the decoded frame returns the same bytes. The control's
  header carries a zero flags octet and decodes to the same unflagged frame.

  Why: the 9-octet header and its type-specific flags are the wire contract a peer reads.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/FrameHeaderRoundTripContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec

namespace H2FrameHeaderRoundTripContract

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

/-! ## The frames -/

/-- The target: DATA with END_STREAM, on stream 7, carrying two octets. -/
def targetFrame : Frame := ⟨.data, Flags.endStream, 7, octets [0xaa, 0xbb]⟩

/-- The control: the same DATA frame with no flags. -/
def controlFrame : Frame := ⟨.data, Flags.none, 7, octets [0xaa, 0xbb]⟩

/-- The exact wire bytes the END_STREAM target must produce: length 2, type DATA, flags 0x01,
stream 7, then the payload. -/
def targetBytes : ByteArray :=
  octets [0x00, 0x00, 0x02, 0x00, 0x01, 0x00, 0x00, 0x00, 0x07, 0xaa, 0xbb]

/-- The same header with a zero flags octet. -/
def controlBytes : ByteArray :=
  octets [0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0xaa, 0xbb]

/-! ## The contract -/

def checkTarget : IO Bool := do
  let mut ok := true
  match encode targetFrame with
  | .error e =>
    ok := (← fail "the END_STREAM DATA frame is written" (reprStr e)) && ok
  | .ok bytes =>
    let exact ← checkBytes "the END_STREAM DATA frame has its exact wire bytes"
      bytes targetBytes
    ok := exact && ok
    if exact then
      match decode bytes with
      | .error e =>
        ok := (← fail "the END_STREAM DATA frame decodes" (reprStr e)) && ok
      | .ok (frame, consumed) =>
        ok := (← checkNat "the decoded DATA frame reports length 2"
          frame.payload.size 2) && ok
        ok := (← checkTrue "the decoded frame is DATA"
          (frame.frameType == .data)
          s!"expected FrameType.data, got {reprStr frame.frameType}") && ok
        ok := (← checkTrue "the decoded frame keeps the END_STREAM flag"
          (frame.flags == Flags.endStream)
          s!"expected flags 0x01, got {frame.flags.raw}") && ok
        ok := (← checkTrue "the decoded frame keeps stream 7"
          (frame.streamId == 7)
          s!"expected stream 7, got {frame.streamId}") && ok
        ok := (← checkBytes "the decoded frame keeps its two payload octets"
          frame.payload (octets [0xaa, 0xbb])) && ok
        ok := (← checkNat "decoding the DATA frame consumes all eleven octets"
          consumed targetBytes.size) && ok
        match encode frame with
        | .error e =>
          ok := (← fail "re-encoding the decoded DATA frame returns the same bytes"
            (reprStr e)) && ok
        | .ok again =>
          ok := (← checkBytes "re-encoding the decoded DATA frame returns the same bytes"
            again targetBytes) && ok
  pure ok

def checkControl : IO Bool := do
  let mut ok := true
  match encode controlFrame with
  | .error e =>
    ok := (← fail "the unflagged DATA control is written" (reprStr e)) && ok
  | .ok bytes =>
    ok := (← checkBytes "the unflagged DATA control has a zero flags octet"
      bytes controlBytes) && ok
    match decode controlBytes with
    | .error e =>
      ok := (← fail "the unflagged DATA control decodes" (reprStr e)) && ok
    | .ok (frame, consumed) =>
      ok := (← checkTrue "the control decodes to DATA with no flags"
        (frame.frameType == .data && frame.flags == Flags.none)
        s!"expected unflagged data, got {reprStr frame.frameType} with flags {frame.flags.raw}") && ok
      ok := (← checkTrue "the control decodes on stream 7"
        (frame.streamId == 7)
        s!"expected stream 7, got {frame.streamId}") && ok
      ok := (← checkBytes "the control keeps its two payload octets"
        frame.payload (octets [0xaa, 0xbb])) && ok
      ok := (← checkNat "the control consumes all eleven octets"
        consumed controlBytes.size) && ok
  pure ok

end H2FrameHeaderRoundTripContract

open H2FrameHeaderRoundTripContract

def main : IO Unit := do
  let mut ok := true
  ok := (← checkTarget) && ok
  ok := (← checkControl) && ok
  if ok then
    IO.println "FrameHeaderRoundTripContract: all assertions passed"
  else
    throw (IO.userError "FrameHeaderRoundTripContract: at least one assertion failed")

/-
  Contract: a padded PUSH_PROMISE frame's application payload is the promised stream
  identifier followed by the field-block fragment, without the pad-length octet or the
  trailing padding.

  Actor: an HTTP/2 codec consumer receiving a PUSH_PROMISE frame from its peer.

  Boundary: an ordinary consumer imports the public `Http.H2.Codec` facade, calls the public
  `decode` on the peer's frame bytes, and calls the public `applicationPayload?` on the
  decoded frame.

  Given: RFC 9113 §6.6 lays the PUSH_PROMISE payload out as pad length, promised stream ID,
  field-block fragment, then padding. The padded target is PUSH_PROMISE on stream 1 with
  PADDED and END_HEADERS, pad length 2, promised stream ID 2, the one-octet complete field
  block `0x82`, and two zero padding octets. The control is the same frame without PADDED:
  the promised stream ID and field block alone.

  Outcome: the padded target decodes and keeps its complete wire payload in `Frame.payload`,
  and `applicationPayload?` returns exactly the four promised-stream-id octets followed by
  the field-block fragment, omitting the pad-length octet and the two padding octets. The
  unpadded control returns exactly the same five octets.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/PaddedPushPromiseContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec

namespace H2PaddedPushPromiseContract

/-! ## Values and display -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def wireHeader (length : Nat) (frameType flags : Nat) (streamId : UInt32) : ByteArray :=
  octets [length >>> 16, length >>> 8, length, frameType, flags,
    (streamId >>> 24).toNat, (streamId >>> 16).toNat,
    (streamId >>> 8).toNat, streamId.toNat]

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then pass label else fail label "the condition was false"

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
  | .error e => fail label s!"expected the application payload, got {repr e}"

/-! ## The frames -/

/-- The field this PUSH_PROMISE announces and promises. -/
def promisedStreamId : ByteArray := octets [0x00, 0x00, 0x00, 0x02]

/-- The complete one-octet field-block fragment `0x82`, the indexed `:method: GET`. -/
def fieldBlock : ByteArray := octets [0x82]

/-- What the application payload must be: the promised stream ID, then the field block. -/
def applicationPayload : ByteArray := promisedStreamId ++ fieldBlock

/-- The padded wire payload: pad length 2, promised stream ID, field block, two pad octets. -/
def paddedPayload : ByteArray :=
  octets [0x02] ++ promisedStreamId ++ fieldBlock ++ octets [0x00, 0x00]

def pushPromiseFlags : Flags := Flags.union Flags.padded Flags.endHeaders

/-- The padded target frame on stream 1, with PADDED and END_HEADERS. -/
def paddedFrameBytes : ByteArray :=
  wireHeader paddedPayload.size 0x5 pushPromiseFlags.raw.toNat 1 ++ paddedPayload

/-- The unpadded control frame on stream 1, with END_HEADERS only. -/
def controlFrameBytes : ByteArray :=
  wireHeader applicationPayload.size 0x5 Flags.endHeaders.raw.toNat 1 ++ applicationPayload

/-! ## The contract -/

def checkPaddedPushPromise : IO Bool := do
  let mut ok := true
  match decode paddedFrameBytes with
  | .error e =>
    ok := (← fail "a padded PUSH_PROMISE frame decodes" (reprStr e)) && ok
  | .ok (frame, consumed) =>
    ok := (← checkNat "the padded PUSH_PROMISE frame consumes its bytes"
      consumed paddedFrameBytes.size) && ok
    ok := (← checkTrue
      "the decoded frame is PUSH_PROMISE on stream 1 with PADDED and END_HEADERS"
      (frame.frameType == .pushPromise && frame.streamId == 1
        && frame.flags == pushPromiseFlags)) && ok
    ok := (← checkBytes "the padded PUSH_PROMISE frame keeps its wire payload"
      frame.payload paddedPayload) && ok
    ok := (← checkPayload
      "a padded PUSH_PROMISE exposes the promised stream ID followed by the field block"
      (applicationPayload? frame) applicationPayload) && ok
  match decode controlFrameBytes with
  | .error e =>
    ok := (← fail "the unpadded PUSH_PROMISE control frame decodes" (reprStr e)) && ok
  | .ok (frame, consumed) =>
    ok := (← checkNat "the unpadded control frame consumes its bytes"
      consumed controlFrameBytes.size) && ok
    ok := (← checkBytes "the unpadded control frame keeps its wire payload"
      frame.payload applicationPayload) && ok
    ok := (← checkPayload
      "an unpadded PUSH_PROMISE exposes the promised stream ID followed by the field block"
      (applicationPayload? frame) applicationPayload) && ok
  pure ok

end H2PaddedPushPromiseContract

open H2PaddedPushPromiseContract

def main : IO Unit := do
  let ok ← checkPaddedPushPromise
  if ok then
    IO.println "PaddedPushPromiseContract: all assertions passed"
  else
    throw (IO.userError "PaddedPushPromiseContract: at least one assertion failed")

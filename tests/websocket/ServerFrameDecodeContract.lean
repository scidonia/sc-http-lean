/-
  Server-direction frame decoding checks for the RFC 6455 codec, through the public
  `Http.WebSocket.decodeClient` entry point only.

  Actor: an RFC 6455 server whose receive path reads frames a client sent. A client must mask
  every frame it sends (RFC 6455 §5.1), so the server requires the mask bit, reads the four-octet
  key, unmasks each payload octet with the key octet at the same payload-relative position modulo
  four, and returns the frame together with the unconsumed suffix of its input.

  The masked binary fixture `82 86 01 02 03 04 01 03 01 07 05 07 DE AD` carries the key
  `[1, 2, 3, 4]`. Its six masked payload octets `01 03 01 07 05 07` unmask to `[0, 1, 2, 3, 4, 5]`
  and the two octets after the frame are never consumed. Payload index four is the octet that
  shows the key cycle restarting at payload-relative position zero: its masked value `05` yields
  `4` with key octet `01` at index zero, while a key applied only once, or a key offset by the
  frame's header position, would not produce `4` there. The trailing `DE AD` binds the unconsumed
  suffix to the supplied input rather than to a fresh read.

  The unmasked binary fixture `82 06 00 01 02 03 04 05` has the mask bit clear, which a server
  must fail the connection on: the result is exactly `FrameError.unmaskedFrame`. The masked
  fixture is the positive control in this same invocation, so the mask detector must also accept
  a masked client frame; a check that refuses everything cannot pass.

  These are pure value checks over `ByteArray`: no socket, clock, random source, or other
  external system is involved.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/websocket/ServerFrameDecodeContract.lean
-/
import Http.WebSocket.Frame

open Http.WebSocket

namespace ServerFrameDecodeContract

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion in this invocation
reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- A readable rendering of wire bytes for failure messages. `ByteArray` carries no `Repr`
instance in this toolchain, so byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  s!"<{bytes.size} octets: "
    ++ String.intercalate " " (bytes.toList.map fun octet => toString octet.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- A readable rendering of a frame. `Frame` derives `BEq` but no `Repr`, so failures report its
fields through their own renderings instead. -/
def describeFrame (frame : Frame) : String :=
  s!"FIN {frame.fin}, opcode {repr frame.opcode}, payload {describeBytes frame.payload}"

/-! ## Fixtures -/

def rawBytes (octets : List UInt8) : ByteArray :=
  ByteArray.mk octets.toArray

def octets (values : List Nat) : ByteArray :=
  rawBytes (values.map UInt8.ofNat)

/-- The masked client binary frame, with its two-octet suffix: `FIN | binary`, the mask bit and a
seven-bit length of six, the key `[1, 2, 3, 4]`, six masked payload octets, then `DE AD`. -/
def maskedClientBinaryInput : ByteArray :=
  rawBytes [0x82, 0x86, 0x01, 0x02, 0x03, 0x04, 0x01, 0x03, 0x01, 0x07, 0x05, 0x07, 0xDE, 0xAD]

/-- The payload the masked payload octets unmask to: `[0, 1, 2, 3, 4, 5]`. -/
def maskedClientBinaryPayload : ByteArray :=
  octets [0, 1, 2, 3, 4, 5]

/-- The suffix the frame does not consume. -/
def maskedClientBinaryRest : ByteArray :=
  rawBytes [0xDE, 0xAD]

/-- The unmasked client binary frame a server must refuse: `FIN | binary`, no mask bit, a
seven-bit length of six, and the payload `[0, 1, 2, 3, 4, 5]` in the clear. -/
def unmaskedClientBinaryFrame : ByteArray :=
  rawBytes [0x82, 0x06, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05]

/-! ## WS1 — masked client receive and payload-relative mask cycling -/

def checkWS1 : IO Bool := do
  let label := "WS1: decodeClient accepts a masked client binary frame"
  match decodeClient maskedClientBinaryInput with
  | .ok (.complete frame rest) => do
    let fin ← checkEq (label ++ ": FIN") true frame.fin
    let opcode ← checkEq (label ++ ": opcode") .binary frame.opcode
    let payload ← checkEqBytes (label ++ ": payload") maskedClientBinaryPayload frame.payload
    let suffix ← checkEqBytes (label ++ ": rest") maskedClientBinaryRest rest
    pure (fin && opcode && payload && suffix)
  | .ok .incomplete => do
    reportFailure label "expected a complete frame, got incomplete"
    pure false
  | .error error => do
    reportFailure label s!"expected a complete frame, got the error {repr error}"
    pure false

/-! ## WS2 — reject an unmasked client frame -/

def checkWS2 : IO Bool := do
  let label := "WS2: decodeClient refuses an unmasked client frame"
  match decodeClient unmaskedClientBinaryFrame with
  | .error error => checkEq (label ++ ": error") .unmaskedFrame error
  | .ok .incomplete => do
    reportFailure label "expected the error .unmaskedFrame, got incomplete"
    pure false
  | .ok (.complete frame rest) => do
    reportFailure label
      s!"expected the error .unmaskedFrame, got {describeFrame frame} and rest {describeBytes rest}"
    pure false

end ServerFrameDecodeContract

open ServerFrameDecodeContract

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkWS1) && allOk
  allOk := (← checkWS2) && allOk
  if allOk then
    IO.println "websocket server frame decode check: all assertions passed"
  else
    throw (IO.userError "websocket server frame decode check: at least one assertion failed")

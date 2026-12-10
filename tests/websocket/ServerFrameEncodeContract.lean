/-
  Server-direction frame encoding checks for the RFC 6455 codec, through the public
  `Http.WebSocket.encodeServer` entry point only.

  Actor: an RFC 6455 server writing frames to its peer. RFC 6455 §5.1 forbids a server from
  masking what it sends, so the encoder takes no key, clears the mask bit in the second octet,
  writes no key, and copies the payload through unchanged.

  The fixture frame `{ fin := true, opcode := .binary, payload := [0, 1, 2, 3, 4, 5] }` must
  encode to exactly `82 06 00 01 02 03 04 05`: the first octet carries FIN and the binary opcode,
  the second octet carries the clear mask bit and the seven-bit length six, and the six payload
  octets follow unmasked. Comparing the whole byte string binds the length octet and the payload
  to the frame rather than checking that some expected bytes appear somewhere.

  These are pure value checks over `ByteArray`: no socket, clock, random source, or other
  external system is involved.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/websocket/ServerFrameEncodeContract.lean
-/
import Http.WebSocket.Frame

open Http.WebSocket

namespace ServerFrameEncodeContract

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion in this invocation
reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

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

/-! ## Fixtures -/

def rawBytes (octets : List UInt8) : ByteArray :=
  ByteArray.mk octets.toArray

def octets (values : List Nat) : ByteArray :=
  rawBytes (values.map UInt8.ofNat)

/-- The server frame to write: one final binary frame with the six-octet payload
`[0, 1, 2, 3, 4, 5]`. -/
def serverBinaryFrame : Frame :=
  { fin := true, opcode := .binary, payload := octets [0, 1, 2, 3, 4, 5] }

/-- The wire bytes a server must write for that frame: `FIN | binary`, the clear mask bit with
the seven-bit length six, then the unmasked payload. -/
def serverBinaryWire : ByteArray :=
  rawBytes [0x82, 0x06, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05]

/-! ## WS3 — emit an unmasked server frame -/

def checkWS3 : IO Bool := do
  let label := "WS3: encodeServer writes an unmasked server binary frame"
  match encodeServer serverBinaryFrame with
  | .ok actual => checkEqBytes label serverBinaryWire actual
  | .error error => do
    reportFailure label s!"expected {describeBytes serverBinaryWire}, got the error {repr error}"
    pure false

end ServerFrameEncodeContract

open ServerFrameEncodeContract

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkWS3) && allOk
  if allOk then
    IO.println "websocket server frame encode check: all assertions passed"
  else
    throw (IO.userError "websocket server frame encode check: at least one assertion failed")

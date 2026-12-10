/-
  Server-direction close-frame interpretation checks for the RFC 6455 codec, through the public
  `Http.WebSocket.closeInfoFromClient` entry point only.

  Actor: an RFC 6455 server interpreting a close frame a client sent. RFC 6455 §7.4.1 defines
  status 1010 for a client that expected an extension the server did not negotiate, so a server
  must accept a client-sent 1010 even though it must never send one itself.

  The fixture frame `{ fin := true, opcode := .close, payload := [0x03, 0xF2] }` carries the
  big-endian status 1010 and no reason. Interpreting it must yield exactly
  `{ code := some 1010, reason := "" }`: the two status octets are bound to the interpreted code
  and the absent reason bytes to the empty reason, rather than only the code being reported.

  These are pure value checks over `ByteArray`: no socket, clock, random source, or other
  external system is involved.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/websocket/ServerCloseInfoContract.lean
-/
import Http.WebSocket.Frame

open Http.WebSocket

namespace ServerCloseInfoContract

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

/-! ## Fixtures -/

def rawBytes (octets : List UInt8) : ByteArray :=
  ByteArray.mk octets.toArray

/-- A client-sent close frame whose payload is the big-endian status 1010 (`0x03F2`) and no
reason bytes. -/
def clientCloseFrame : Frame :=
  { fin := true, opcode := .close, payload := rawBytes [0x03, 0xF2] }

/-- The close information a server interprets from that payload: status 1010, empty reason. -/
def expectedCloseInfo : CloseInfo :=
  { code := some 1010, reason := "" }

/-! ## WS4 — interpret a client-sent close -/

def checkWS4 : IO Bool := do
  let label := "WS4: closeInfoFromClient interprets a client-sent 1010 close"
  match closeInfoFromClient clientCloseFrame with
  | .ok info => do
    let code ← checkEq (label ++ ": code") expectedCloseInfo.code info.code
    let reason ← checkEq (label ++ ": reason") expectedCloseInfo.reason info.reason
    pure (code && reason)
  | .error error => do
    reportFailure label
      s!"expected the close status {repr expectedCloseInfo.code}, got the error {repr error}"
    pure false

end ServerCloseInfoContract

open ServerCloseInfoContract

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkWS4) && allOk
  if allOk then
    IO.println "websocket server close info check: all assertions passed"
  else
    throw (IO.userError "websocket server close info check: at least one assertion failed")

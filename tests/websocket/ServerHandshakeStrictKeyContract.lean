/-
  Strict base64 decoding of the server handshake key, through the public
  `Http.H1.parseRequestHead` and `Http.WebSocket.Handshake.validateServerRequest` entry points
  only.

  Actor: an RFC 6455 server adapter deciding whether a parsed HTTP request head is a WebSocket
  upgrade, which requires its `Sec-WebSocket-Key` to be strict RFC 4648 base64.

  Each fixture is one otherwise valid upgrade request head differing only in its key. The server
  must refuse a key carrying a character outside the standard alphabet (`AAAA*AAA`), a key whose
  length is not a whole number of four-symbol groups (`dGhlIHNhbXBsZSBub25jZQ`), padding before
  the final group (`AAAA=AAA`), and a final group whose unused bits are not zero
  (`dGhlIHNhbXBsZSBub25jZR==`). Every refusal is required to be the outer `.invalidKey`
  constructor, so a server that silently repairs or widens the text is refused rather than
  admitted as a possibly different key. Only the out-of-alphabet key additionally pins its
  specified inner defect, `.invalidCharacter` at position 4 for `*`; the other three malformed
  keys assert the outer constructor and leave their `DecodeError` variant unspecified. The
  canonical sample key is the accepted control in the same invocation, so a key check that
  refuses every text cannot pass.

  The value is pure: no socket, clock, random source, or other external system is involved.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/websocket/ServerHandshakeStrictKeyContract.lean
-/
import Http.H1
import Http.Value
import Http.WebSocket.Base64
import Http.WebSocket.Handshake

open Http
open Http.WebSocket
open Http.WebSocket.Handshake

namespace ServerHandshakeStrictKeyCheck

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

/-- One raw request head from its request line and field pairs, in received order. -/
def rawRequest (requestLine : String) (fields : Array (String × String)) : ByteArray :=
  let fieldLines := fields.foldl
    (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  (requestLine ++ "\r\n" ++ fieldLines ++ "\r\n").toUTF8

/-- RFC 6455 §1.3's sample key. -/
def sampleKey : String := "dGhlIHNhbXBsZSBub25jZQ=="

/-- The accept value RFC 6455 §1.3 fixes for `sampleKey`. -/
def sampleAccept : String := "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="

/-- An otherwise valid upgrade request head carrying `key` as its only `Sec-WebSocket-Key`. -/
def keyRequest (key : String) : ByteArray :=
  rawRequest "GET /chat?room=7 HTTP/1.1"
    #[("Host", "api.example.com"), ("Upgrade", "websocket"),
      ("Connection", "Upgrade"), ("Sec-WebSocket-Key", key),
      ("Sec-WebSocket-Version", "13"), ("Sec-WebSocket-Protocol", "chat, superchat")]

/-- The canonical accepted request head, beside which every refused key runs. -/
def acceptedKeyRequest : ByteArray := keyRequest sampleKey

/-! ## Parsing and the public validator -/

/-- Parse one fixture request head through the public request-head parser. A fixture the parser
refuses, or one with trailing bytes, is a setup failure rather than a preflight verdict. -/
def parseRequest? (label : String) (bytes : ByteArray) : IO (Option Http.H1.RequestHead) := do
  match Http.H1.parseRequestHead {} bytes with
  | .error error => do
    reportFailure label s!"the fixture request head was refused by the parser: {repr error}"
    pure none
  | .ok (head, rest) =>
    if rest.isEmpty then
      pure (some head)
    else do
      reportFailure label s!"the fixture request head carries trailing bytes: {rest.size}"
      pure none

/-- Require the exact typed server refusal, distinguishing it from acceptance and from any other
refusal. -/
def checkRefused (label : String) (bytes : ByteArray) (supported : Array String)
    (expected : ServerHandshakeError) : IO Bool := do
  match (← parseRequest? label bytes) with
  | some head =>
    match validateServerRequest head supported with
    | .error actual => checkEq label expected actual
    | .ok handshake => do
      reportFailure label
        s!"expected the refusal {repr expected}, but the request was accepted as {repr handshake}"
      pure false
  | none => pure false

/-- Require the outer `.invalidKey` refusal, without pinning which strict-decoding defect it
reports: any other refusal constructor and acceptance are both failures. -/
def checkRefusedInvalidKey (label : String) (bytes : ByteArray)
    (supported : Array String) : IO Bool := do
  match (← parseRequest? label bytes) with
  | some head =>
    match validateServerRequest head supported with
    | .error (.invalidKey _) => do
      IO.println s!"PASS {label}"
      pure true
    | .error actual => do
      reportFailure label s!"expected the outer refusal .invalidKey, got {repr actual}"
      pure false
    | .ok handshake => do
      reportFailure label
        s!"expected the outer refusal .invalidKey, but the request was accepted as {repr handshake}"
      pure false
  | none => pure false

/-- Require the exact server handshake value, distinguishing it from any refusal. -/
def checkAccepted (label : String) (bytes : ByteArray) (supported : Array String)
    (expected : ServerHandshake) : IO Bool := do
  match (← parseRequest? label bytes) with
  | some head =>
    match validateServerRequest head supported with
    | .ok actual => checkEq label expected actual
    | .error error => do
      reportFailure label s!"expected the handshake {repr expected}, got the refusal {repr error}"
      pure false
  | none => pure false

/-! ## WSH3 — strict base64 key decoding -/

def checkWSH3 : IO Bool := do
  let outsideAlphabet ←
    checkRefused
      "WSH3: a key with a character outside the base64 alphabet is exactly invalidKey invalidCharacter at position 4"
      (keyRequest "AAAA*AAA") #["chat"]
      (.invalidKey (.invalidCharacter 4 '*'))
  let wrongLengthText ←
    checkRefusedInvalidKey
      "WSH3: an unpadded key is refused with the outer invalidKey constructor"
      (keyRequest "dGhlIHNhbXBsZSBub25jZQ") #["chat"]
  let paddingBeforeLastGroup ←
    checkRefusedInvalidKey
      "WSH3: a key with padding before the final group is refused with the outer invalidKey constructor"
      (keyRequest "AAAA=AAA") #["chat"]
  let nonZeroPadBits ←
    checkRefusedInvalidKey
      "WSH3: a key with non-zero final pad bits is refused with the outer invalidKey constructor"
      (keyRequest "dGhlIHNhbXBsZSBub25jZR==") #["chat"]
  let control ←
    checkAccepted
      "WSH3 control: the canonical sample key is accepted"
      acceptedKeyRequest #["chat"]
      { acceptValue := sampleAccept, selectedProtocol := some "chat" }
  pure (outsideAlphabet && wrongLengthText && paddingBeforeLastGroup && nonZeroPadBits && control)

end ServerHandshakeStrictKeyCheck

open ServerHandshakeStrictKeyCheck

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkWSH3) && allOk
  if allOk then
    IO.println "websocket server handshake strict key check: all assertions passed"
  else
    throw (IO.userError "websocket server handshake strict key check: at least one assertion failed")

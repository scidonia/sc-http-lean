/-
  Singleton request fields for the server handshake, through the public
  `Http.H1.parseRequestHead` and `Http.WebSocket.Handshake.validateServerRequest` entry points
  only.

  Actor: an RFC 6455 server adapter deciding whether a parsed HTTP request head is a WebSocket
  upgrade, where `Host`, `Sec-WebSocket-Key`, and `Sec-WebSocket-Version` are each required to
  occur exactly once.

  Each fixture is one otherwise valid upgrade request head carrying one of those fields twice.
  Then the server returns exactly `.duplicateHost 2`, `.duplicateKey 2`, or
  `.duplicateWebSocketVersion 2` for the repeated field, naming the count it saw. Every refused
  head runs beside the corrected one-`Host`, one-key, one-version request, which must be accepted
  in the same invocation with the RFC 6455 sample accept value and `chat` selected, so a check
  that refuses every request cannot pass.

  The value is pure: no socket, clock, random source, or other external system is involved.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/websocket/ServerHandshakeSingletonContract.lean
-/
import Http.H1
import Http.Value
import Http.WebSocket.Handshake

open Http
open Http.WebSocket
open Http.WebSocket.Handshake

namespace ServerHandshakeSingletonCheck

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

/-- The canonical accepted upgrade request head: one `Host`, one key, one version, and the offer
`chat, superchat`. -/
def acceptedRequest : ByteArray :=
  rawRequest "GET /chat?room=7 HTTP/1.1"
    #[("Host", "api.example.com"), ("Upgrade", "websocket"),
      ("Connection", "Upgrade"), ("Sec-WebSocket-Key", sampleKey),
      ("Sec-WebSocket-Version", "13"), ("Sec-WebSocket-Protocol", "chat, superchat")]

/-- An otherwise valid upgrade request head carrying two `Host` fields. -/
def duplicateHostRequest : ByteArray :=
  rawRequest "GET /chat?room=7 HTTP/1.1"
    #[("Host", "api.example.com"), ("Host", "api.example.com"),
      ("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Key", sampleKey), ("Sec-WebSocket-Version", "13"),
      ("Sec-WebSocket-Protocol", "chat, superchat")]

/-- An otherwise valid upgrade request head carrying two `Sec-WebSocket-Key` fields. -/
def duplicateKeyRequest : ByteArray :=
  rawRequest "GET /chat?room=7 HTTP/1.1"
    #[("Host", "api.example.com"), ("Upgrade", "websocket"),
      ("Connection", "Upgrade"), ("Sec-WebSocket-Key", sampleKey),
      ("Sec-WebSocket-Key", sampleKey), ("Sec-WebSocket-Version", "13"),
      ("Sec-WebSocket-Protocol", "chat, superchat")]

/-- An otherwise valid upgrade request head carrying two `Sec-WebSocket-Version` fields. -/
def duplicateVersionRequest : ByteArray :=
  rawRequest "GET /chat?room=7 HTTP/1.1"
    #[("Host", "api.example.com"), ("Upgrade", "websocket"),
      ("Connection", "Upgrade"), ("Sec-WebSocket-Key", sampleKey),
      ("Sec-WebSocket-Version", "13"), ("Sec-WebSocket-Version", "13"),
      ("Sec-WebSocket-Protocol", "chat, superchat")]

/-- The result the server must produce for `acceptedRequest` when it supports `chat`. -/
def expectedHandshake : ServerHandshake :=
  { acceptValue := sampleAccept, selectedProtocol := some "chat" }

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

/-! ## WSH5 — Host singleton -/

def checkWSH5 : IO Bool := do
  let refused ←
    checkRefused
      "WSH5: a request carrying two Host fields is exactly duplicateHost 2"
      duplicateHostRequest #["chat"] (.duplicateHost 2)
  let control ←
    checkAccepted
      "WSH5 control: the corrected one-Host request is accepted"
      acceptedRequest #["chat"] expectedHandshake
  pure (refused && control)

/-! ## WSH6 — key singleton -/

def checkWSH6 : IO Bool := do
  let refused ←
    checkRefused
      "WSH6: a request carrying two Sec-WebSocket-Key fields is exactly duplicateKey 2"
      duplicateKeyRequest #["chat"] (.duplicateKey 2)
  let control ←
    checkAccepted
      "WSH6 control: the corrected one-key request is accepted"
      acceptedRequest #["chat"] expectedHandshake
  pure (refused && control)

/-! ## WSH7 — WebSocket version singleton -/

def checkWSH7 : IO Bool := do
  let refused ←
    checkRefused
      "WSH7: a request carrying two Sec-WebSocket-Version fields is exactly duplicateWebSocketVersion 2"
      duplicateVersionRequest #["chat"] (.duplicateWebSocketVersion 2)
  let control ←
    checkAccepted
      "WSH7 control: the corrected one-version request is accepted"
      acceptedRequest #["chat"] expectedHandshake
  pure (refused && control)

end ServerHandshakeSingletonCheck

open ServerHandshakeSingletonCheck

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkWSH5) && allOk
  allOk := (← checkWSH6) && allOk
  allOk := (← checkWSH7) && allOk
  if allOk then
    IO.println "websocket server handshake singleton check: all assertions passed"
  else
    throw (IO.userError "websocket server handshake singleton check: at least one assertion failed")

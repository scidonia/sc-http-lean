/-
  Server handshake acceptance check for RFC 6455, through the public
  `Http.H1.parseRequestHead` and `Http.WebSocket.Handshake.validateServerRequest` entry points
  only.

  Actor: an RFC 6455 server adapter deciding whether a parsed HTTP request head is a WebSocket
  upgrade and, when it accepts, which `Sec-WebSocket-Accept` and subprotocol values its `101`
  response carries.

  The fixture is one fixed request head: a `GET /chat?room=7 HTTP/1.1` request with
  `Host: api.example.com`, `Upgrade: websocket`, `Connection: Upgrade`, the RFC 6455 sample key
  `dGhlIHNhbXBsZSBub25jZQ==`, `Sec-WebSocket-Version: 13`, and the offer `chat, superchat`. The
  server supports `chat`.

  Then the complete result is exactly the accept value RFC 6455 §1.3 fixes for the sample key,
  `s3pPLMBiTxaQ9kYGzzhZRbK+xOo=`, with `chat` selected: the accept value is derived from the
  parsed request's key, and the selection from the server's supported protocols.

  The value is pure: no socket, clock, random source, or other external system is involved.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/websocket/ServerHandshakeAcceptContract.lean
-/
import Http.H1
import Http.Value
import Http.WebSocket.Handshake

open Http
open Http.WebSocket
open Http.WebSocket.Handshake

namespace ServerHandshakeAcceptCheck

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

/-- The fixed upgrade request head: an origin-form `GET` at HTTP/1.1 with one `Host`, the two
upgrade fields, the sample key, version 13, and the offer `chat, superchat`. -/
def upgradeRequest : ByteArray :=
  rawRequest "GET /chat?room=7 HTTP/1.1"
    #[("Host", "api.example.com"), ("Upgrade", "websocket"),
      ("Connection", "Upgrade"), ("Sec-WebSocket-Key", sampleKey),
      ("Sec-WebSocket-Version", "13"), ("Sec-WebSocket-Protocol", "chat, superchat")]

/-- The result the server must produce for `upgradeRequest` when it supports `chat`. -/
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

/-! ## WSH1 — RFC sample acceptance result -/

def checkWSH1 : IO Bool :=
  checkAccepted
    "WSH1: a valid upgrade request with supported chat is accepted with the RFC accept value and selects chat"
    upgradeRequest #["chat"] expectedHandshake

end ServerHandshakeAcceptCheck

open ServerHandshakeAcceptCheck

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkWSH1) && allOk
  if allOk then
    IO.println "websocket server handshake accept check: all assertions passed"
  else
    throw (IO.userError "websocket server handshake accept check: at least one assertion failed")

/-
  Server subprotocol selection check for RFC 6455, through the public
  `Http.H1.parseRequestHead` and `Http.WebSocket.Handshake.validateServerRequest` entry points
  only.

  Actor: an RFC 6455 server adapter deciding whether a parsed HTTP request head is a WebSocket
  upgrade and, when it accepts, which subprotocol its `101` response selects.

  The fixture is one fixed request head whose list-valued fields are both repeated and
  comma-separated: `Upgrade: h2c` then `Upgrade: WebSocket, h2c`; `Connection: keep-alive, close`
  then `Connection: keep-alive, Upgrade`; and the offer carried as
  `Sec-WebSocket-Protocol: chat, binary` then `Sec-WebSocket-Protocol: superchat, chat`. The host,
  key, and version fields are the canonical ones, so the request is accepted.

  The required `WebSocket` upgrade token, `Upgrade` connection token, and `superchat` offer occur
  only in the later occurrence of their field, so a validator that read a single occurrence would
  refuse the request or select `chat` instead.

  Then every occurrence and every comma-separated value is combined into one token list, the
  request is accepted with the RFC 6455 sample accept value, and the selected subprotocol is
  `superchat`: the first entry of the server's supported list that the client offered, in the
  server's preference order. Further assertions on the same head require `none` for a supported
  list that matches no offer and for an empty supported list: a server never invents a protocol
  the client did not offer.

  The value is pure: no socket, clock, random source, or other external system is involved.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/websocket/ServerHandshakeProtocolContract.lean
-/
import Http.H1
import Http.Value
import Http.WebSocket.Handshake

open Http
open Http.WebSocket
open Http.WebSocket.Handshake

namespace ServerHandshakeProtocolCheck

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

/-- The fixed upgrade request head whose `Upgrade`, `Connection`, and
`Sec-WebSocket-Protocol` fields each occur twice and each carry comma-separated values. The
required `WebSocket`, `Upgrade`, and `superchat` tokens occur only in the second occurrence. -/
def combinedListRequest : ByteArray :=
  rawRequest "GET /chat?room=7 HTTP/1.1"
    #[("Host", "api.example.com"), ("Upgrade", "h2c"),
      ("Upgrade", "WebSocket, h2c"), ("Connection", "keep-alive, close"),
      ("Connection", "keep-alive, Upgrade"), ("Sec-WebSocket-Key", sampleKey),
      ("Sec-WebSocket-Version", "13"), ("Sec-WebSocket-Protocol", "chat, binary"),
      ("Sec-WebSocket-Protocol", "superchat, chat")]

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

/-! ## WSH2 — server preference over combined list fields -/

def checkWSH2 : IO Bool := do
  let preference ←
    checkAccepted
      "WSH2: repeated and comma-separated Upgrade, Connection and protocol fields are combined and the server's first supported protocol superchat is selected"
      combinedListRequest #["superchat", "chat"]
      { acceptValue := sampleAccept, selectedProtocol := some "superchat" }
  let noMatch ←
    checkAccepted
      "WSH2: a supported list matching no offer selects none"
      combinedListRequest #["video"]
      { acceptValue := sampleAccept, selectedProtocol := none }
  let noSupported ←
    checkAccepted
      "WSH2: an empty supported list selects none"
      combinedListRequest #[]
      { acceptValue := sampleAccept, selectedProtocol := none }
  pure (preference && noMatch && noSupported)

end ServerHandshakeProtocolCheck

open ServerHandshakeProtocolCheck

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkWSH2) && allOk
  if allOk then
    IO.println "websocket server handshake protocol check: all assertions passed"
  else
    throw (IO.userError "websocket server handshake protocol check: at least one assertion failed")

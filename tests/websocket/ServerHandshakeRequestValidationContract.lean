/-
  Required request shape for the server handshake, through the public
  `Http.H1.parseRequestHead` and `Http.WebSocket.Handshake.validateServerRequest` entry points
  only.

  Actor: an RFC 6455 server adapter deciding whether a parsed HTTP request head is a WebSocket
  upgrade. It accepts only a `GET` at HTTP/1.1 or higher whose `Host` is present and nonempty,
  whose `Upgrade` field carries the `websocket` token, whose `Connection` field carries the
  `Upgrade` token, whose `Sec-WebSocket-Key` decodes to sixteen octets, whose
  `Sec-WebSocket-Version` is `13`, and whose offered subprotocols are tokens.

  Each refused fixture is one otherwise valid upgrade request head differing only in the refused
  condition, and each refusal is the exact typed error that names it: `.wrongMethod .post` for a
  `POST`, `.unsupportedHttpVersion { major := 1, minor := some 0 }` for HTTP/1.0,
  `.missingHost`, `.emptyHost`, `.missingUpgrade`, `.missingConnection`, `.missingKey`,
  `.missingWebSocketVersion` for the absent or empty fields, `.upgradeNotWebsocket "h2c"` and
  `.connectionNotUpgrade "keep-alive"` for present-but-wrong tokens,
  `.unsupportedWebSocketVersion "8"` for the older protocol version, and
  `.invalidProtocol "super chat"` for an offer that is not a token. Every refused head runs
  beside the corrected request, which must be accepted in the same invocation with the RFC 6455
  sample accept value and `chat` selected, so a check that refuses every request cannot pass.

  The value is pure: no socket, clock, random source, or other external system is involved.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/websocket/ServerHandshakeRequestValidationContract.lean
-/
import Http.H1
import Http.Value
import Http.WebSocket.Handshake

open Http
open Http.WebSocket
open Http.WebSocket.Handshake

namespace ServerHandshakeRequestValidationCheck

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

/-- The valid upgrade fields: one `Host`, the two upgrade fields, the sample key, version 13, and
the offer `chat, superchat`. -/
def validFields : Array (String × String) :=
  #[("Host", "api.example.com"), ("Upgrade", "websocket"),
    ("Connection", "Upgrade"), ("Sec-WebSocket-Key", sampleKey),
    ("Sec-WebSocket-Version", "13"), ("Sec-WebSocket-Protocol", "chat, superchat")]

/-- The canonical accepted upgrade request head. -/
def acceptedRequest : ByteArray := rawRequest "GET /chat?room=7 HTTP/1.1" validFields

/-- The result the server must produce for `acceptedRequest` when it supports `chat`. -/
def expectedHandshake : ServerHandshake :=
  { acceptValue := sampleAccept, selectedProtocol := some "chat" }

/-- The valid fields with one field replaced by `replacement`. -/
def fieldsWithout (name : String) : Array (String × String) :=
  validFields.filter fun field => field.1 != name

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

/-- The canonical accepted request as the control beside one refusal. -/
def acceptedControl (label : String) : IO Bool :=
  checkAccepted (label ++ " control: the corrected request is accepted")
    acceptedRequest #["chat"] expectedHandshake

/-! ## WSH8 — method restriction -/

def checkWSH8 : IO Bool := do
  let refused ←
    checkRefused
      "WSH8: a POST carrying otherwise valid upgrade fields is exactly wrongMethod .post"
      (rawRequest "POST /chat?room=7 HTTP/1.1" validFields) #["chat"] (.wrongMethod .post)
  let control ← acceptedControl "WSH8"
  pure (refused && control)

/-! ## WSH9 — minimum HTTP version -/

def checkWSH9 : IO Bool := do
  let refused ←
    checkRefused
      "WSH9: an otherwise valid HTTP/1.0 request is exactly unsupportedHttpVersion 1.0"
      (rawRequest "GET /chat?room=7 HTTP/1.0" validFields) #["chat"]
      (.unsupportedHttpVersion { major := 1, minor := some 0 })
  let control ← acceptedControl "WSH9"
  pure (refused && control)

/-! ## WSH10 — required request fields and nonempty Host -/

def checkWSH10 : IO Bool := do
  let missingHost ←
    checkRefused
      "WSH10: a request without Host is exactly missingHost"
      (rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Host")) #["chat"] .missingHost
  let emptyHost ←
    checkRefused
      "WSH10: a request with an empty Host value is exactly emptyHost"
      (rawRequest "GET /chat?room=7 HTTP/1.1" (validFields.set! 0 ("Host", "")))
      #["chat"] .emptyHost
  let missingUpgrade ←
    checkRefused
      "WSH10: a request without Upgrade is exactly missingUpgrade"
      (rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Upgrade")) #["chat"] .missingUpgrade
  let missingConnection ←
    checkRefused
      "WSH10: a request without Connection is exactly missingConnection"
      (rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Connection"))
      #["chat"] .missingConnection
  let missingKey ←
    checkRefused
      "WSH10: a request without Sec-WebSocket-Key is exactly missingKey"
      (rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Sec-WebSocket-Key"))
      #["chat"] .missingKey
  let missingVersion ←
    checkRefused
      "WSH10: a request without Sec-WebSocket-Version is exactly missingWebSocketVersion"
      (rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Sec-WebSocket-Version"))
      #["chat"] .missingWebSocketVersion
  let control ← acceptedControl "WSH10"
  pure (missingHost && emptyHost && missingUpgrade && missingConnection && missingKey
    && missingVersion && control)

/-! ## WSH11 — required Upgrade and Connection tokens -/

def checkWSH11 : IO Bool := do
  let upgradeNotWebsocket ←
    checkRefused
      "WSH11: Upgrade h2c without a websocket token is exactly upgradeNotWebsocket h2c"
      (rawRequest "GET /chat?room=7 HTTP/1.1" (validFields.set! 1 ("Upgrade", "h2c")))
      #["chat"] (.upgradeNotWebsocket "h2c")
  let connectionNotUpgrade ←
    checkRefused
      "WSH11: Connection keep-alive without the Upgrade token is exactly connectionNotUpgrade keep-alive"
      (rawRequest "GET /chat?room=7 HTTP/1.1" (validFields.set! 2 ("Connection", "keep-alive")))
      #["chat"] (.connectionNotUpgrade "keep-alive")
  let control ← acceptedControl "WSH11"
  pure (upgradeNotWebsocket && connectionNotUpgrade && control)

/-! ## WSH12 — WebSocket protocol version -/

def checkWSH12 : IO Bool := do
  let refused ←
    checkRefused
      "WSH12: Sec-WebSocket-Version 8 on an otherwise valid request is exactly unsupportedWebSocketVersion 8"
      (rawRequest "GET /chat?room=7 HTTP/1.1"
        (validFields.set! 4 ("Sec-WebSocket-Version", "8"))) #["chat"]
      (.unsupportedWebSocketVersion "8")
  let control ← acceptedControl "WSH12"
  pure (refused && control)

/-! ## WSH13 — offered protocol token syntax -/

def checkWSH13 : IO Bool := do
  let refused ←
    checkRefused
      "WSH13: an offer containing the non-token super chat is exactly invalidProtocol super chat"
      (rawRequest "GET /chat?room=7 HTTP/1.1"
        (validFields.set! 5 ("Sec-WebSocket-Protocol", "super chat"))) #["chat"]
      (.invalidProtocol "super chat")
  let control ← acceptedControl "WSH13"
  pure (refused && control)

end ServerHandshakeRequestValidationCheck

open ServerHandshakeRequestValidationCheck

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkWSH8) && allOk
  allOk := (← checkWSH9) && allOk
  allOk := (← checkWSH10) && allOk
  allOk := (← checkWSH11) && allOk
  allOk := (← checkWSH12) && allOk
  allOk := (← checkWSH13) && allOk
  if allOk then
    IO.println "websocket server handshake request validation check: all assertions passed"
  else
    throw (IO.userError "websocket server handshake request validation check: at least one assertion failed")

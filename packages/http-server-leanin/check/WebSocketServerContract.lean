/-
  WebSocket server handshake, server-session, and loopback component contract.

  Actor: an RFC 6455 server adapter deciding a parsed request head with `HttpServerLeanin.WebSocket`
  and consuming `Http.WebSocket.ServerSession`'s pure decisions for masked client input,
  reassembly, close state, close-code mapping, and outbound queue admission and selection; and a
  loopback WebSocket client driving the public component installed through
  `webSocketHandler`/`webSocketUpgrade` on `serveH1CarrierGroupPinnedStreamingUpgrade`, over real
  loopback TCP sockets.

  Boundary: the public `HttpServerLeanin.WebSocket` handshake types and functions
  (`webSocketHandshake`, `webSocketHandshakeResponse`, `webSocketRefusalResponse`,
  `WebSocketConfig`, `WebSocketHandshake`, `WebSocketHandshakeRefusal`) with request heads built
  through the public pure `Http.H1.parseRequestHead`, and the public
  `Http.WebSocket.ServerSession` module, with frames built through the shared
  `Http.WebSocket.Frame`/`Message`/`SendQueue` codecs; and for the loopback rows the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade` route bound on `127.0.0.1`, its
  `webSocketHandler`/`webSocketUpgrade` handover, the `WebSocketConnection` operations, and the
  public `Http.WebSocket` handshake and frame codecs on the wire. No private helper, external
  peer, network beyond loopback, file, model, or wall clock is involved; the loopback rows use
  check-owned handler closures, registers, gates, stop tasks and a check-owned recording wrapper
  around `LeanIn.Runtime.HarnessClock`.

  Given: each case builds its own request bytes, frame values, configuration, and handler script,
  and no case depends on another's side effects.

  When: the cases drive the pure scenario groups — handshake acceptance and refusal mapping (WS2)
  and server session state (WS12) — and the loopback component scenarios: accepted 101 and
  subprotocol selection (WS1), fragmented and empty messages (WS3), ping and pong (WS4), close
  handshake (WS5), invalid frames, UTF-8 and close validation (WS6), configured bounds (WS7),
  ordered writes and backpressure (WS8), stop, deadline and teardown (WS9), failure containment
  (WS10), and HTTP interleaving (WS11).

  Then: each case asserts its own exact relation — for the pure rows the typed handshake refusal
  and the selected server-preference protocol, the accepted `101` field order and the
  deterministic bodyless refusal responses, masked-client header preflight precedence and bounds,
  frame decoding, fragment reassembly and UTF-8 validation, close-code mapping, server close
  payload construction, peer and local close transitions, ping/pong handling, send-queue ordering
  and bounds, and state transitions; for the loopback rows the parsed `101` fields, ordered
  server frames, decoded close payloads, typed outcomes and send failures, configured bounds,
  teardown, contained failures, and continued listener service.

  Why: the handshake and server session decisions are pure and deterministic at this boundary,
  and the connection runtime, route integration, teardown and error containment are observable
  only on real loopback sockets.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build HttpServerLeanin && lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/WebSocketServerContract.lean'
-/
import Http.H1
import Http.Server
import Http.Value
import Http.Wire
import Http.WebSocket.Frame
import Http.WebSocket.Message
import Http.WebSocket.SendQueue
import Http.WebSocket.ServerSession
import HttpServerLeanin
import HttpServerLeanin.WebSocket
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Sync
import Std.Sync.Mutex

open Http
open Http.WebSocket
open Http.WebSocket.Handshake
open Http.WebSocket.ServerSession
open HttpServerLeanin

namespace WebSocketServerContract

/-! ## Reporting -/

def passRow (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def failRow (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then passRow label
  else failRow label "the condition did not hold"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then passRow label
  else failRow label s!"expected {reprStr expected}, got {reprStr actual}"

/-- A readable rendering of body bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then passRow label
  else failRow label s!"expected {describeBytes expected}, got {describeBytes actual}"

/-- A readable rendering of a frame for failure messages. -/
def describeFrame (frame : Frame) : String :=
  "{ fin := " ++ toString frame.fin ++ ", opcode := " ++ reprStr frame.opcode
    ++ ", payload := " ++ describeBytes frame.payload ++ " }"

def describeHeaderPairs (pairs : Array (String × String)) : String :=
  "[" ++ String.intercalate ", "
    (pairs.toList.map fun pair => s!"({reprStr pair.1}, {reprStr pair.2})") ++ "]"

/-- The ordered name/value pairs of a header array, for structural comparison. -/
def headerPairs (headers : Array Header) : Array (String × String) :=
  headers.map fun header => (header.name, header.value)

def checkHeaderPairs (label : String) (expected actual : Array (String × String)) : IO Bool :=
  if expected == actual then passRow label
  else failRow label s!"expected {describeHeaderPairs expected}, got {describeHeaderPairs actual}"

/-! ## WS2 handshake request fixtures -/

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

def acceptedRequest : ByteArray := rawRequest "GET /chat?room=7 HTTP/1.1" validFields

/-- The valid fields with one field removed. -/
def fieldsWithout (name : String) : Array (String × String) :=
  validFields.filter fun field => field.1 != name

/-- The valid fields with the named field replaced in place. -/
def withField (name value : String) (fields : Array (String × String)) :
    Array (String × String) :=
  fields.map fun (fieldName, fieldValue) =>
    if fieldName == name then (fieldName, value) else (fieldName, fieldValue)

/-- The valid fields with one extra occurrence of the named field appended. -/
def withDuplicate (name value : String) (fields : Array (String × String)) :
    Array (String × String) :=
  fields.push (name, value)

/-- The sample key with the character at position 3 replaced by a space, so strict base64
refuses it at that position. -/
def nonBase64Key : String := "dGh IHNhbXBsZSBub25jZQ=="

/-- Strict base64 of eight zero octets: a well-formed key of the wrong decoded length. -/
def eightOctetKey : String := "AAAAAAAAAAA="

def acceptedConfig : HttpServerLeanin.WebSocketConfig :=
  { subprotocols := #["chat"] }

/-- The valid request with its subprotocol offer removed. -/
def noOfferRequest : ByteArray :=
  rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Sec-WebSocket-Protocol")

/-- Parse one fixture request head through the public request-head parser. A fixture the parser
refuses, or one with trailing bytes, is reported as a failed row rather than treated as a
preflight verdict. -/
def parseHead (label : String) (bytes : ByteArray) : IO (Option Http.H1.RequestHead) := do
  match Http.H1.parseRequestHead {} bytes with
  | .error error => do
    let _ ← failRow label s!"the fixture request head was refused by the parser: {reprStr error}"
    pure none
  | .ok (head, rest) =>
    if rest.isEmpty then pure (some head)
    else do
      let _ ← failRow label s!"the fixture request head carries trailing bytes: {rest.size}"
      pure none

/-- Require that `bytes` under `config` selects `expectedProtocol`; prints nothing on success. -/
def acceptedBytesSilently (label : String) (bytes : ByteArray)
    (config : HttpServerLeanin.WebSocketConfig) (expectedProtocol : Option String) : IO Bool := do
  match (← parseHead label bytes) with
  | none => pure false
  | some head =>
    match HttpServerLeanin.webSocketHandshake config head with
    | .ok handshake =>
      if handshake.selectedProtocol == expectedProtocol then pure true
      else do
        let _ ← failRow label
          s!"the corrected valid request selected {reprStr handshake.selectedProtocol}, expected {reprStr expectedProtocol}"
        pure false
    | .error refusal => do
      let _ ← failRow label s!"the corrected valid request was refused: {reprStr refusal}"
      pure false

/-- Require that the canonical valid request under `config` selects `expectedProtocol`; prints
nothing on success. -/
def acceptedSilently (label : String) (config : HttpServerLeanin.WebSocketConfig)
    (expectedProtocol : Option String) : IO Bool :=
  acceptedBytesSilently label acceptedRequest config expectedProtocol

/-- Require the exact typed refusal for `bytes` under `config`, and that the corrected valid
request is accepted under `controlConfig` in the same invocation. -/
def expectRefusal (label : String) (bytes : ByteArray)
    (config : HttpServerLeanin.WebSocketConfig)
    (expected : HttpServerLeanin.WebSocketHandshakeRefusal)
    (controlConfig : HttpServerLeanin.WebSocketConfig := acceptedConfig)
    (controlProtocol : Option String := some "chat") : IO Bool := do
  let refusalOk ← match (← parseHead label bytes) with
    | none => pure false
    | some head =>
      match HttpServerLeanin.webSocketHandshake config head with
      | .error actual =>
        if actual == expected then pure true
        else do
          let _ ← failRow label s!"expected the refusal {reprStr expected}, got {reprStr actual}"
          pure false
      | .ok handshake => do
        let _ ← failRow label
          s!"expected the refusal {reprStr expected}, got the acceptance {reprStr handshake}"
        pure false
  let controlOk ← acceptedSilently label controlConfig controlProtocol
  if refusalOk && controlOk then passRow label
  else pure false

/-- Require that `bytes` under `config` produces the exact refusal `expected`; no row is printed
here so a caller can assert the refusal response under its own label. -/
def refusalOfSilently (label : String) (bytes : ByteArray)
    (config : HttpServerLeanin.WebSocketConfig)
    (expected : HttpServerLeanin.WebSocketHandshakeRefusal) :
    IO (Option HttpServerLeanin.WebSocketHandshakeRefusal) := do
  match (← parseHead label bytes) with
  | none => pure none
  | some head =>
    match HttpServerLeanin.webSocketHandshake config head with
    | .error actual =>
      if actual == expected then pure (some actual)
      else do
        let _ ← failRow label s!"expected the refusal {reprStr expected}, got {reprStr actual}"
        pure none
    | .ok handshake => do
      let _ ← failRow label
        s!"expected the refusal {reprStr expected}, got the acceptance {reprStr handshake}"
      pure none

/-- Require that a valid request is accepted with the exact handshake value (selected protocol). -/
def acceptedHandshake (label : String) (bytes : ByteArray)
    (config : HttpServerLeanin.WebSocketConfig)
    (expectedProtocol : Option String) :
    IO (Option HttpServerLeanin.WebSocketHandshake) := do
  match (← parseHead label bytes) with
  | none => pure none
  | some head =>
    match HttpServerLeanin.webSocketHandshake config head with
    | .ok handshake =>
      if handshake.selectedProtocol == expectedProtocol then pure (some handshake)
      else do
        let _ ← failRow label
          s!"expected the selected protocol {reprStr expectedProtocol}, got {reprStr handshake.selectedProtocol}"
        pure none
    | .error refusal => do
      let _ ← failRow label s!"expected acceptance, got the refusal {reprStr refusal}"
      pure none

/-! ## WS2 handshake acceptance and refusal mapping -/

def checkWS2Acceptance : IO Bool := do
  let a ← do
    let label := "WS2 handshake: with supported [chat, superchat] and offer \"superchat, chat\" the selected protocol is chat"
    let config : HttpServerLeanin.WebSocketConfig := { subprotocols := #["chat", "superchat"] }
    match ← acceptedHandshake label acceptedRequest config (some "chat") with
    | some _ => passRow label
    | none => pure false
  let b ← do
    let label := "WS2 handshake: with supported [superchat, chat] and offer \"chat, superchat\" the selected protocol is superchat"
    let config : HttpServerLeanin.WebSocketConfig := { subprotocols := #["superchat", "chat"] }
    match ← acceptedHandshake label acceptedRequest config (some "superchat") with
    | some _ => passRow label
    | none => pure false
  let c ← do
    let label := "WS2 handshake: a valid request offering no supported protocol selects none"
    let bytes := rawRequest "GET /chat?room=7 HTTP/1.1"
      (withField "Sec-WebSocket-Protocol" "other" validFields)
    match ← acceptedHandshake label bytes acceptedConfig none with
    | some _ => passRow label
    | none => pure false
  let d ← do
    let label := "WS2 handshake: a valid request with no subprotocol offer selects none"
    match ← acceptedHandshake label noOfferRequest acceptedConfig none with
    | some _ => passRow label
    | none => pure false
  let e ← do
    let label := "WS2 handshake: the accept value equals acceptKey of the request key and the RFC 6455 sample accept"
    let expectedAccept := Http.WebSocket.Handshake.acceptKey sampleKey
    match ← acceptedHandshake label acceptedRequest acceptedConfig (some "chat") with
    | none => pure false
    | some handshake =>
      if expectedAccept == sampleAccept && handshake.acceptValue == expectedAccept then passRow label
      else failRow label s!"expected acceptKey {reprStr expectedAccept} = RFC sample {reprStr sampleAccept}, handshake gave {reprStr handshake.acceptValue}"
  pure (a && b && c && d && e)

def checkWS2SubprotocolPolicy : IO Bool := do
  let a := "WS2 subprotocol policy: requireSubprotocol false accepts a valid request selecting none"
  let controlFalse ← acceptedBytesSilently a noOfferRequest
    { subprotocols := #["chat"], requireSubprotocol := false } none
  let aRow ← if controlFalse then passRow a else pure false
  let b ← expectRefusal
    "WS2 subprotocol policy: requireSubprotocol true refuses a valid request selecting none with subprotocolRequired"
    (rawRequest "GET /chat?room=7 HTTP/1.1" (withField "Sec-WebSocket-Protocol" "other" validFields))
    { subprotocols := #["chat"], requireSubprotocol := true }
    .subprotocolRequired
    { subprotocols := #["chat"], requireSubprotocol := true } (some "chat")
  let c := "WS2 subprotocol policy: requireSubprotocol true accepts a valid request selecting a supported protocol (same-run control)"
  let controlOk ← acceptedSilently c
    { subprotocols := #["chat"], requireSubprotocol := true } (some "chat")
  let cRow ← if controlOk then passRow c else pure false
  let d ← expectRefusal
    "WS2 subprotocol policy: a malformed request stays malformed when requireSubprotocol is true"
    (rawRequest "POST /chat?room=7 HTTP/1.1" validFields)
    { subprotocols := #["chat"], requireSubprotocol := true }
    (.malformed (.wrongMethod .post))
    { subprotocols := #["chat"], requireSubprotocol := true } (some "chat")
  pure (aRow && b && cRow && d)

/-- Each malformed request fixture maps to its exact typed `ServerHandshakeError` under `.malformed`
and is paired with the corrected valid request accepted in the same run. -/
def checkWS2Malformed : IO Bool := do
  let check (label : String) (bytes : ByteArray) (expected : ServerHandshakeError) : IO Bool :=
    expectRefusal label bytes acceptedConfig (.malformed expected)
  let wrongMethod ← check
    "WS2 malformed: POST maps to wrongMethod .post"
    (rawRequest "POST /chat?room=7 HTTP/1.1" validFields) (.wrongMethod .post)
  let version ← check
    "WS2 malformed: HTTP/1.0 maps to unsupportedHttpVersion"
    (rawRequest "GET /chat?room=7 HTTP/1.0" validFields)
    (.unsupportedHttpVersion { major := 1, minor := some 0 })
  let missingHost ← check
    "WS2 malformed: missing Host maps to missingHost"
    (rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Host")) .missingHost
  let duplicateHost ← check
    "WS2 malformed: duplicate Host maps to duplicateHost 2"
    (rawRequest "GET /chat?room=7 HTTP/1.1"
      (withDuplicate "Host" "second.example.com" validFields)) (.duplicateHost 2)
  let emptyHost ← check
    "WS2 malformed: empty Host maps to emptyHost"
    (rawRequest "GET /chat?room=7 HTTP/1.1" (withField "Host" "" validFields)) .emptyHost
  let missingUpgrade ← check
    "WS2 malformed: missing Upgrade maps to missingUpgrade"
    (rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Upgrade")) .missingUpgrade
  let upgradeH2c ← check
    "WS2 malformed: Upgrade h2c maps to upgradeNotWebsocket \"h2c\""
    (rawRequest "GET /chat?room=7 HTTP/1.1" (withField "Upgrade" "h2c" validFields))
    (.upgradeNotWebsocket "h2c")
  let missingConnection ← check
    "WS2 malformed: missing Connection maps to missingConnection"
    (rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Connection")) .missingConnection
  let connectionKeepAlive ← check
    "WS2 malformed: Connection keep-alive maps to connectionNotUpgrade \"keep-alive\""
    (rawRequest "GET /chat?room=7 HTTP/1.1"
      (withField "Connection" "keep-alive" validFields)) (.connectionNotUpgrade "keep-alive")
  let missingKey ← check
    "WS2 malformed: missing Sec-WebSocket-Key maps to missingKey"
    (rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Sec-WebSocket-Key")) .missingKey
  let duplicateKey ← check
    "WS2 malformed: duplicate Sec-WebSocket-Key maps to duplicateKey 2"
    (rawRequest "GET /chat?room=7 HTTP/1.1"
      (withDuplicate "Sec-WebSocket-Key" sampleKey validFields)) (.duplicateKey 2)
  let invalidKey ← check
    "WS2 malformed: a non-base64 key maps to invalidKey (.invalidCharacter 3 ' ')"
    (rawRequest "GET /chat?room=7 HTTP/1.1" (withField "Sec-WebSocket-Key" nonBase64Key validFields))
    (.invalidKey (.invalidCharacter 3 ' '))
  let wrongKeyLength ← check
    "WS2 malformed: an 8-octet key maps to wrongKeyLength 8"
    (rawRequest "GET /chat?room=7 HTTP/1.1"
      (withField "Sec-WebSocket-Key" eightOctetKey validFields)) (.wrongKeyLength 8)
  let missingVersion ← check
    "WS2 malformed: missing Sec-WebSocket-Version maps to missingWebSocketVersion"
    (rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Sec-WebSocket-Version"))
    .missingWebSocketVersion
  let duplicateVersion ← check
    "WS2 malformed: duplicate Sec-WebSocket-Version maps to duplicateWebSocketVersion 2"
    (rawRequest "GET /chat?room=7 HTTP/1.1"
      (withDuplicate "Sec-WebSocket-Version" "13" validFields)) (.duplicateWebSocketVersion 2)
  let version8 ← check
    "WS2 malformed: version 8 maps to unsupportedWebSocketVersion \"8\""
    (rawRequest "GET /chat?room=7 HTTP/1.1"
      (withField "Sec-WebSocket-Version" "8" validFields)) (.unsupportedWebSocketVersion "8")
  let invalidProtocol ← check
    "WS2 malformed: a non-token subprotocol offer maps to invalidProtocol \"super chat\""
    (rawRequest "GET /chat?room=7 HTTP/1.1"
      (withField "Sec-WebSocket-Protocol" "super chat" validFields)) (.invalidProtocol "super chat")
  pure (wrongMethod && version && missingHost && duplicateHost && emptyHost && missingUpgrade
    && upgradeH2c && missingConnection && connectionKeepAlive && missingKey && duplicateKey
    && invalidKey && wrongKeyLength && missingVersion && duplicateVersion && version8
    && invalidProtocol)

def checkWS2AcceptedResponse : IO Bool := do
  let labelSelected := "WS2 101: the accepted response carries Upgrade, Connection, Sec-WebSocket-Accept and the selected Sec-WebSocket-Protocol in that order at HTTP/1.1 status 101 with no body"
  let rowSelected ← match ← acceptedHandshake labelSelected acceptedRequest acceptedConfig (some "chat") with
    | none => pure false
    | some handshake =>
      match HttpServerLeanin.webSocketHandshakeResponse handshake with
      | .error error => failRow labelSelected s!"expected a response, got the error {reprStr error}"
      | .ok response =>
        let expectedPairs : Array (String × String) :=
          #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
            ("Sec-WebSocket-Accept", handshake.acceptValue),
            ("Sec-WebSocket-Protocol", "chat")]
        let ok := response.version == Version.http11
          && response.status.code == 101
          && headerPairs response.headers == expectedPairs
          && response.body.isNone
          && handshake.acceptValue == sampleAccept
          && handshake.selectedProtocol == some "chat"
        if ok then passRow labelSelected
        else failRow labelSelected s!"version={reprStr response.version} status={response.status.code} headers={describeHeaderPairs (headerPairs response.headers)} bodyPresent={!response.body.isNone} handshake={reprStr handshake}"
  let labelNone := "WS2 101: the accepted response with no selected protocol carries exactly the three handshake fields and no Sec-WebSocket-Protocol"
  let rowNone ← match ← acceptedHandshake labelNone noOfferRequest acceptedConfig none with
    | none => pure false
    | some handshake =>
      match HttpServerLeanin.webSocketHandshakeResponse handshake with
      | .error error => failRow labelNone s!"expected a response, got the error {reprStr error}"
      | .ok response =>
        let expectedPairs : Array (String × String) :=
          #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
            ("Sec-WebSocket-Accept", handshake.acceptValue)]
        let ok := response.version == Version.http11
          && response.status.code == 101
          && headerPairs response.headers == expectedPairs
          && response.body.isNone
        if ok then passRow labelNone
        else failRow labelNone s!"version={reprStr response.version} status={response.status.code} headers={describeHeaderPairs (headerPairs response.headers)} bodyPresent={!response.body.isNone}"
  let labelBad := "WS2 101: an accept value carrying a prohibited header byte is refused with an error rather than written"
  let badHandshake : HttpServerLeanin.WebSocketHandshake :=
    { acceptValue := "bad\rvalue", selectedProtocol := none }
  let rowBad ← match HttpServerLeanin.webSocketHandshakeResponse badHandshake with
    | .error _ => passRow labelBad
    | .ok response => failRow labelBad s!"expected an error, got status {response.status.code} with headers {describeHeaderPairs (headerPairs response.headers)}"
  pure (rowSelected && rowNone && rowBad)

/-- One refusal-response structural check: version, status, exact ordered field pairs, body
absence, and determinism across a second call. -/
def responseMatches (refusal : HttpServerLeanin.WebSocketHandshakeRefusal) (status : Nat)
    (pairs : Array (String × String)) : Bool :=
  let response := HttpServerLeanin.webSocketRefusalResponse refusal
  let repeated := HttpServerLeanin.webSocketRefusalResponse refusal
  let shapeOk := response.version == Version.http11
    && response.status.code == status
    && headerPairs response.headers == pairs
    && response.body.isNone
  let repeatOk := repeated.version == response.version
    && repeated.status.code == response.status.code
    && headerPairs repeated.headers == headerPairs response.headers
    && repeated.body.isNone
  shapeOk && repeatOk

def describeRefusalResponse (refusal : HttpServerLeanin.WebSocketHandshakeRefusal) : String :=
  let response := HttpServerLeanin.webSocketRefusalResponse refusal
  s!"version={reprStr response.version} status={response.status.code} headers={describeHeaderPairs (headerPairs response.headers)} bodyPresent={!response.body.isNone}"

def checkWS2RefusalResponses : IO Bool := do
  -- 426 group: missingUpgrade, upgradeNotWebsocket, missingConnection, connectionNotUpgrade,
  -- and subprotocolRequired.
  let upgrade426 : Array (String × String) := #[("Upgrade", "websocket")]
  let fixtures426 : List (String × ByteArray × HttpServerLeanin.WebSocketConfig × HttpServerLeanin.WebSocketHandshakeRefusal) :=
    [("missingUpgrade",
      rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Upgrade"),
      acceptedConfig, .malformed .missingUpgrade),
     ("upgradeNotWebsocket",
      rawRequest "GET /chat?room=7 HTTP/1.1" (withField "Upgrade" "h2c" validFields),
      acceptedConfig, .malformed (.upgradeNotWebsocket "h2c")),
     ("missingConnection",
      rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Connection"),
      acceptedConfig, .malformed .missingConnection),
     ("connectionNotUpgrade",
      rawRequest "GET /chat?room=7 HTTP/1.1" (withField "Connection" "keep-alive" validFields),
      acceptedConfig, .malformed (.connectionNotUpgrade "keep-alive")),
     ("subprotocolRequired",
      rawRequest "GET /chat?room=7 HTTP/1.1"
        (withField "Sec-WebSocket-Protocol" "other" validFields),
      { subprotocols := #["chat"], requireSubprotocol := true }, .subprotocolRequired)]
  let label426 := "WS2 refusal response: missingUpgrade, upgradeNotWebsocket, missingConnection, connectionNotUpgrade and subprotocolRequired each give status 426 with the single Upgrade: websocket field, HTTP/1.1 and no body"
  let mut ok426 := true
  let mut detail426 := ""
  for (name, bytes, config, expected) in fixtures426 do
    match ← refusalOfSilently label426 bytes config expected with
    | none => ok426 := false
    | some refusal =>
      if !responseMatches refusal 426 upgrade426 then
        ok426 := false
        detail426 := s!"{name}: {describeRefusalResponse refusal}; expected 426 with {describeHeaderPairs upgrade426}"
  let control426 ← acceptedSilently label426 acceptedConfig (some "chat")
  let row426 ← if ok426 && control426 then passRow label426
    else if !ok426 then failRow label426 detail426 else pure false
  -- 400 group: every other malformed ServerHandshakeError constructor.
  let fixtures400 : List (String × ByteArray × ServerHandshakeError) :=
    [("wrongMethod", rawRequest "POST /chat?room=7 HTTP/1.1" validFields, .wrongMethod .post),
     ("unsupportedHttpVersion", rawRequest "GET /chat?room=7 HTTP/1.0" validFields,
      .unsupportedHttpVersion { major := 1, minor := some 0 }),
     ("missingHost", rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Host"), .missingHost),
     ("duplicateHost",
      rawRequest "GET /chat?room=7 HTTP/1.1"
        (withDuplicate "Host" "second.example.com" validFields), .duplicateHost 2),
     ("emptyHost", rawRequest "GET /chat?room=7 HTTP/1.1" (withField "Host" "" validFields),
      .emptyHost),
     ("missingKey", rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Sec-WebSocket-Key"),
      .missingKey),
     ("duplicateKey",
      rawRequest "GET /chat?room=7 HTTP/1.1"
        (withDuplicate "Sec-WebSocket-Key" sampleKey validFields), .duplicateKey 2),
     ("invalidKey",
      rawRequest "GET /chat?room=7 HTTP/1.1"
        (withField "Sec-WebSocket-Key" nonBase64Key validFields),
      .invalidKey (.invalidCharacter 3 ' ')),
     ("wrongKeyLength",
      rawRequest "GET /chat?room=7 HTTP/1.1"
        (withField "Sec-WebSocket-Key" eightOctetKey validFields), .wrongKeyLength 8),
     ("missingWebSocketVersion",
      rawRequest "GET /chat?room=7 HTTP/1.1" (fieldsWithout "Sec-WebSocket-Version"),
      .missingWebSocketVersion),
     ("duplicateWebSocketVersion",
      rawRequest "GET /chat?room=7 HTTP/1.1"
        (withDuplicate "Sec-WebSocket-Version" "13" validFields), .duplicateWebSocketVersion 2),
     ("unsupportedWebSocketVersion",
      rawRequest "GET /chat?room=7 HTTP/1.1"
        (withField "Sec-WebSocket-Version" "8" validFields), .unsupportedWebSocketVersion "8"),
     ("invalidProtocol",
      rawRequest "GET /chat?room=7 HTTP/1.1"
        (withField "Sec-WebSocket-Protocol" "super chat" validFields), .invalidProtocol "super chat")]
  let label400 := "WS2 refusal response: every other malformed request error gives status 400 with no fields, HTTP/1.1 and no body"
  let mut ok400 := true
  let mut detail400 := ""
  for (name, bytes, expected) in fixtures400 do
    match ← refusalOfSilently label400 bytes acceptedConfig (.malformed expected) with
    | none => ok400 := false
    | some refusal =>
      if !responseMatches refusal 400 #[] then
        ok400 := false
        detail400 := s!"{name}: {describeRefusalResponse refusal}; expected 400 with no fields"
  let control400 ← acceptedSilently label400 acceptedConfig (some "chat")
  let row400 ← if ok400 && control400 then passRow label400
    else if !ok400 then failRow label400 detail400 else pure false
  let labelRepeat := "WS2 refusal response: repeated calls return the same status, version, header pairs and body absence"
  let repeat426 := responseMatches (.malformed .missingUpgrade) 426 upgrade426
  let repeat400 := responseMatches (.subprotocolRequired) 426 upgrade426
  let repeatOther := responseMatches (.malformed .missingKey) 400 #[]
  let controlRepeat ← acceptedSilently labelRepeat acceptedConfig (some "chat")
  let rowRepeat ← if repeat426 && repeat400 && repeatOther && controlRepeat then passRow labelRepeat
    else failRow labelRepeat "a refusal response was not deterministic across repeated calls"
  pure (row426 && row400 && rowRepeat)

/-! ## WS12 frame and state fixtures -/

def rawBytes (octets : List UInt8) : ByteArray := ByteArray.mk octets.toArray

/-- A fixed four-octet client mask key used to build masked client wire bytes. -/
def maskKey : ByteArray := rawBytes [0x11, 0x22, 0x33, 0x44]

/-- Encode one client frame with the fixed mask key, yielding the wire bytes the encoder emits. -/
def maskedWire (frame : Frame) : ByteArray :=
  match Http.WebSocket.encode maskKey frame with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

/-- The prefix of the masked wire bytes up to `length` octets: a header-only pending fixture. -/
def headerPrefix (frame : Frame) (length : Nat) : ByteArray :=
  (maskedWire frame).extract 0 length

/-- A pending state from wire bytes. -/
def pendingState (bytes : ByteArray) : State := State.initial bytes

def repeatBytes (count : Nat) (octet : UInt8) : ByteArray :=
  ByteArray.mk (List.replicate count octet).toArray

def repeatAscii (count : Nat) : String :=
  String.ofList (List.replicate count 'a')

def expectPreflight (label : String) (config : Config) (bytes : ByteArray)
    (expected : Option Failure) : IO Bool :=
  checkEq label expected (checkLeadingHeader config (pendingState bytes))

/-- Run a sequence of frames through `stepFrame`, collecting each returned action in order. -/
def runFrames (config : Config) (state : State) : List Frame → Except Failure (State × List Action)
  | [] => .ok (state, [])
  | frame :: rest =>
    match stepFrame config state frame with
    | .error failure => .error failure
    | .ok (state', action) =>
      match runFrames config state' rest with
      | .error failure => .error failure
      | .ok (final, actions) => .ok (final, action :: actions)

def expectStepAction (label : String) (result : Except Failure (State × Action))
    (expected : Action) : IO Bool :=
  match result with
  | .error failure => failRow label s!"expected the action {reprStr expected}, got the failure {reprStr failure}"
  | .ok (_, action) => checkEq label expected action

def expectStepFailure (label : String) (result : Except Failure (State × Action))
    (expected : Failure) : IO Bool :=
  match result with
  | .error actual => checkEq label expected actual
  | .ok (_, action) => failRow label s!"expected the failure {reprStr expected}, got the action {reprStr action}"

def expectCommitFailure (label : String) (result : Except FrameError State)
    (expected : FrameError) : IO Bool :=
  match result with
  | .error actual => checkEq label expected actual
  | .ok _ => failRow label s!"expected the error {reprStr expected}, got a committed state"

def expectServerCloseFailureSilently (label : String) (result : Except FrameError ByteArray)
    (expected : FrameError) : IO Bool :=
  match result with
  | .error actual =>
    if actual == expected then pure true
    else failRow label s!"expected the error {reprStr expected}, got {reprStr actual}"
  | .ok payload => failRow label s!"expected the error {reprStr expected}, got the payload {describeBytes payload}"

def expectServerCloseOkSilently (label : String) (result : Except FrameError ByteArray)
    (expectedSize : Nat) : IO Bool :=
  match result with
  | .error error => failRow label s!"expected a payload, got the error {reprStr error}"
  | .ok payload =>
    if payload.size == expectedSize then pure true
    else failRow label s!"expected a {expectedSize}-octet payload, got {describeBytes payload}"

/-! ## WS12 header preflight -/

def checkWS12Preflight : IO Bool := do
  let label1 := "WS12 preflight: a masked text header announcing 100 octets over maxMessageBytes 50 is refused messageLimit 50 before any payload octet is present"
  let frame100 : Frame := { fin := true, opcode := .text, payload := repeatBytes 100 0 }
  let row1 ← expectPreflight label1 { bounds := { maxMessageBytes := 50 } }
    (headerPrefix frame100 2) (some (.messageLimit 50))
  let label2 := "WS12 preflight: a masked extended-16 header announcing 200 octets over maxMessageBytes 100 is refused messageLimit 100 before any payload octet is present"
  let frame200 : Frame := { fin := true, opcode := .text, payload := repeatBytes 200 0 }
  let row2 ← expectPreflight label2 { bounds := { maxMessageBytes := 100 } }
    (headerPrefix frame200 4) (some (.messageLimit 100))
  let label3 := "WS12 preflight: a non-final text header over maxMessageFragments 0 is refused fragmentLimit 0 before any payload octet is present"
  let frameNonFinal : Frame := { fin := false, opcode := .text, payload := rawBytes [0x61] }
  let row3 ← expectPreflight label3 { bounds := { maxMessageFragments := 0 } }
    (headerPrefix frameNonFinal 2) (some (.fragmentLimit 0))
  let label4 := "WS12 preflight: an announced length over maxMessageBytes wins over the fragment bound and the pending buffer bound"
  let frame10NonFinal : Frame := { fin := false, opcode := .text, payload := repeatBytes 10 0 }
  let row4 ← expectPreflight label4
    { bounds := { maxMessageBytes := 5, maxMessageFragments := 0 }, maxPendingBytes := 1 }
    (headerPrefix frame10NonFinal 2) (some (.messageLimit 5))
  let label5 := "WS12 preflight: a continuation header with no fragmented message is refused protocol before any bound refusal"
  let continuationFrame : Frame := { fin := true, opcode := .continuation, payload := repeatBytes 10 0 }
  let expectedSequenceMessage : String :=
    match Message.sequenceRefusal? {} .continuation with
    | some message => message
    | none => ""
  let row5 ← expectPreflight label5 { bounds := { maxMessageBytes := 5 } }
    (headerPrefix continuationFrame 2) (some (.protocol expectedSequenceMessage))
  let label6 := "WS12 preflight: a continuation header after a fragmented start is accepted when under bounds"
  let continuationUnder : Frame := { fin := true, opcode := .continuation, payload := rawBytes [0x69] }
  let fragmentedState : State :=
    { State.empty with
      reassembly := { fragmented := some .text, fragments := #[rawBytes [0x68]], bytes := 1, count := 1 } }
  let row6 ← checkEq label6 none
    (checkLeadingHeader {} (fragmentedState.appendPending (headerPrefix continuationUnder 2)))
  let label7 := "WS12 preflight: an unmasked text header is refused frame unmaskedFrame before a bound refusal"
  let row7 ← expectPreflight label7 { bounds := { maxMessageBytes := 5 } }
    (rawBytes [0x81, 0x0A]) (some (.frame .unmaskedFrame))
  let label8 := "WS12 preflight: reserved bits in the first octet are refused frame reservedBits 0x70"
  let row8 ← expectPreflight label8 {}
    (rawBytes [0xF1, 0x80]) (some (.frame (.reservedBits 0x70)))
  let label9 := "WS12 preflight: a reserved opcode 0x3 is refused frame reservedOpcode 3"
  let row9 ← expectPreflight label9 {}
    (rawBytes [0x83, 0x80]) (some (.frame (.reservedOpcode 3)))
  let label10 := "WS12 preflight: a fragmented ping control frame is refused frame fragmentedControl ping"
  let row10 ← expectPreflight label10 {}
    (rawBytes [0x09, 0x80]) (some (.frame (.fragmentedControl .ping)))
  let label11 := "WS12 preflight: a ping control frame with the 16-bit length form is refused frame controlLengthForm ping"
  let row11 ← expectPreflight label11 {}
    (rawBytes [0x89, 0xFE]) (some (.frame (.controlLengthForm .ping)))
  let label12 := "WS12 preflight: a non-canonical 16-bit length for 100 octets is refused frame nonCanonicalLength extended16 100"
  let row12 ← expectPreflight label12 {}
    (rawBytes [0x81, 0xFE, 0x00, 0x64]) (some (.frame (.nonCanonicalLength .extended16 100)))
  let label13 := "WS12 preflight: a non-canonical 64-bit length for 100 octets is refused frame nonCanonicalLength extended64 100"
  let row13 ← expectPreflight label13 {}
    (rawBytes [0x81, 0xFF, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x64])
    (some (.frame (.nonCanonicalLength .extended64 100)))
  let label14 := "WS12 preflight: a 64-bit length with the high bit set is refused frame lengthHighBitSet 9223372036854775808"
  let row14 ← expectPreflight label14 {}
    (rawBytes [0x81, 0xFF, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00])
    (some (.frame (.lengthHighBitSet 9223372036854775808)))
  let partialHeader := rawBytes [0x81, 0xFF, 0x00, 0x00, 0x00]
  let label15 := "WS12 preflight: pending input over maxPendingBytes with only a partial header is refused bufferLimit 3"
  let row15 ← expectPreflight label15 { maxPendingBytes := 3 } partialHeader (some (.bufferLimit 3))
  let label16 := "WS12 preflight: the same partial header at maxPendingBytes 5 is accepted as incomplete"
  let row16 ← expectPreflight label16 { maxPendingBytes := 5 } partialHeader none
  pure (row1 && row2 && row3 && row4 && row5 && row6 && row7 && row8 && row9 && row10
    && row11 && row12 && row13 && row14 && row15 && row16)

/-! ## WS12 masked decoding -/

def checkWS12Decode : IO Bool := do
  let frame : Frame := { fin := true, opcode := .text, payload := "hello".toUTF8 }
  let wire := maskedWire frame
  let label1 := "WS12 decodeReadyFrame?: a complete masked client frame decodes to the original frame and drains the pending input"
  let row1 ← match decodeReadyFrame? (pendingState wire).pending with
    | .error error => failRow label1 s!"expected a decoded frame, got the error {reprStr error}"
    | .ok none => failRow label1 "expected a decoded frame, got no complete frame"
    | .ok (some (decoded, rest)) =>
      if decoded == frame && rest.bytes == 0 then passRow label1
      else failRow label1 s!"decoded frame {describeFrame decoded} (expected {describeFrame frame}) with {rest.bytes} unconsumed octets"
  let label2 := "WS12 decodeReadyFrame?: a truncated masked frame reports no complete frame yet"
  let truncated := wire.extract 0 (wire.size - 1)
  let row2 ← match decodeReadyFrame? (pendingState truncated).pending with
    | .ok none => passRow label2
    | .error error => failRow label2 s!"expected no complete frame, got the error {reprStr error}"
    | .ok (some (decoded, _)) => failRow label2 s!"expected no complete frame, got {describeFrame decoded}"
  let label3 := "WS12 decodeReadyFrame?: an unmasked frame is refused frame unmaskedFrame"
  -- An unmasked empty-payload text frame, padded to the length the masked-frame completeness
  -- check expects so the decoder reaches the mask-bit rule.
  let unmasked := rawBytes [0x81, 0x00, 0x00, 0x00, 0x00, 0x00]
  let row3 ← match decodeReadyFrame? (pendingState unmasked).pending with
    | .error error => checkEq label3 (.unmaskedFrame : FrameError) error
    | .ok _ => failRow label3 "expected the error unmaskedFrame, got a frame outcome"
  pure (row1 && row2 && row3)

/-! ## WS12 reassembly and message bounds -/

def checkWS12StepFrame : IO Bool := do
  let textFrames : List Frame :=
    [{ fin := false, opcode := .text, payload := "he".toUTF8 },
     { fin := false, opcode := .continuation, payload := ByteArray.empty },
     { fin := true, opcode := .continuation, payload := "llo".toUTF8 }]
  let label1 := "WS12 stepFrame: a three-frame text message including an empty continuation delivers the joined text when maxMessageFragments is 3"
  let row1 ← match runFrames { bounds := { maxMessageFragments := 3 } } State.empty textFrames with
    | .error failure => failRow label1 s!"expected delivery of hello, got the failure {reprStr failure}"
    | .ok (_, actions) =>
      match actions with
      | [.continue, .continue, .deliverText "hello"] => passRow label1
      | _ => failRow label1 s!"expected continue, continue, deliverText hello, got {reprStr actions}"
  let label2 := "WS12 stepFrame: the same three-frame message including an empty continuation is refused fragmentLimit 2 when maxMessageFragments is 2"
  let row2 ← match runFrames { bounds := { maxMessageFragments := 2 } } State.empty textFrames with
    | .error failure => checkEq label2 (.fragmentLimit 2 : Failure) failure
    | .ok (_, actions) => failRow label2 s!"expected the refusal fragmentLimit 2, got actions {reprStr actions}"
  let label3 := "WS12 stepFrame: fragmented binary messages reassemble to the joined bytes"
  let binaryFrames : List Frame :=
    [{ fin := false, opcode := .binary, payload := "ab".toUTF8 },
     { fin := true, opcode := .continuation, payload := "cd".toUTF8 }]
  let row3 ← match runFrames {} State.empty binaryFrames with
    | .error failure => failRow label3 s!"expected delivery of abcd, got the failure {reprStr failure}"
    | .ok (_, actions) =>
      match actions with
      | [.continue, .deliverBinary value] =>
        if value == "abcd".toUTF8 then passRow label3
        else failRow label3 s!"expected binary abcd, got {describeBytes value}"
      | _ => failRow label3 s!"expected continue then deliverBinary, got {reprStr actions}"
  let label4 := "WS12 stepFrame: a final text payload over maxMessageBytes is refused messageLimit 50 with no delivery"
  let overBound : Frame := { fin := true, opcode := .text, payload := (repeatAscii 51).toUTF8 }
  let row4 ← expectStepFailure label4
    (stepFrame { bounds := { maxMessageBytes := 50 } } State.empty overBound)
    (.messageLimit 50)
  let label5 := "WS12 stepFrame: an empty text message delivers the empty string and an empty binary message delivers empty bytes"
  let emptyText : Frame := { fin := true, opcode := .text, payload := ByteArray.empty }
  let emptyBinary : Frame := { fin := true, opcode := .binary, payload := ByteArray.empty }
  let row5 ← match stepFrame {} State.empty emptyText, stepFrame {} State.empty emptyBinary with
    | .ok (_, .deliverText ""), .ok (_, .deliverBinary bytes) =>
      if bytes == ByteArray.empty then passRow label5
      else failRow label5 s!"expected empty bytes, got {describeBytes bytes}"
    | .ok (_, action1), .ok (_, action2) =>
      failRow label5 s!"expected empty deliveries, got {reprStr action1} and {reprStr action2}"
    | .error failure, _ => failRow label5 s!"the empty text message failed: {reprStr failure}"
    | _, .error failure => failRow label5 s!"the empty binary message failed: {reprStr failure}"
  let label6 := "WS12 stepFrame: a text message split across fragments with invalid UTF-8 only in the joined payload is refused protocol with close code 1007"
  let firstFragment : Frame := { fin := false, opcode := .text, payload := rawBytes [0xC3] }
  let finalFragment : Frame := { fin := true, opcode := .continuation, payload := rawBytes [0x28] }
  let row6 ← match stepFrame {} State.empty firstFragment with
    | .error failure => failRow label6 s!"the valid first fragment failed: {reprStr failure}"
    | .ok (partialState, _) =>
      match Message.step {} partialState.reassembly finalFragment with
      | .ok _ => failRow label6 "the shared message layer accepted the joined payload"
      | .error refusal =>
        let expected := Failure.ofMessageRefusal refusal
        match stepFrame {} partialState finalFragment with
        | .error actual =>
          if actual == expected && actual.closeCode == some 1007 then passRow label6
          else failRow label6 s!"expected {reprStr expected} with close code some 1007, got {reprStr actual} with close code {reprStr actual.closeCode}"
        | .ok (_, action) => failRow label6 s!"expected the refusal {reprStr expected}, got the action {reprStr action}"
  let label7 := "WS12 stepFrame: a valid text message at the byte bound delivers in full"
  let atBound : Frame := { fin := true, opcode := .text, payload := (repeatAscii 50).toUTF8 }
  let row7 ← match stepFrame { bounds := { maxMessageBytes := 50 } } State.empty atBound with
    | .ok (_, .deliverText value) =>
      if value == repeatAscii 50 then passRow label7
      else failRow label7 s!"expected the 50-octet text, got {reprStr value}"
    | .error failure => failRow label7 s!"expected delivery, got the failure {reprStr failure}"
    | .ok (_, action) => failRow label7 s!"expected deliverText, got {reprStr action}"
  pure (row1 && row2 && row3 && row4 && row5 && row6 && row7)

/-! ## WS12 close-code mapping -/

/-- The failure produced by the preflight fixture for `frame` under `config`. -/
def preflightFailureOf (config : Config) (frame : Frame) (headerLength : Nat) :
    Option Failure :=
  checkLeadingHeader config (pendingState (headerPrefix frame headerLength))

def checkWS12CloseCodes : IO Bool := do
  let label1 := "WS12 close code: unmasked, reserved-bits, reserved-opcode, non-canonical-length, fragmented-control and control-length-form frame errors map to 1002"
  let errors : List FrameError :=
    [.unmaskedFrame, .reservedBits 0x70, .reservedOpcode 3,
     .nonCanonicalLength .extended16 100, .fragmentedControl .ping, .controlLengthForm .ping]
  let ok1 := errors.all fun error => (Failure.frame error).closeCode == some 1002
  let row1 ← if ok1 then passRow label1
    else failRow label1 "a frame error did not map to 1002"
  let label2 := "WS12 close code: an invalid client close code error maps to 1002"
  let row2 ← checkEq label2 (some 1002) ((Failure.frame (.invalidCloseCode 1005)).closeCode)
  let label3 := "WS12 close code: an invalid close reason frame error maps to 1007"
  let row3 ← checkEq label3 (some 1007) ((Failure.frame (.invalidCloseReason 1)).closeCode)
  let label4 := "WS12 close code: a text UTF-8 refusal maps to 1007"
  let invalidText : Frame := { fin := true, opcode := .text, payload := rawBytes [0xC3, 0x28] }
  let row4 ← match stepFrame {} State.empty invalidText with
    | .error failure => checkEq label4 (some 1007) failure.closeCode
    | .ok (_, action) => failRow label4 s!"expected the UTF-8 refusal, got the action {reprStr action}"
  let label5 := "WS12 close code: messageLimit, fragmentLimit and bufferLimit failures map to 1009"
  let messageFailure := preflightFailureOf { bounds := { maxMessageBytes := 50 } }
    { fin := true, opcode := .text, payload := repeatBytes 100 0 } 2
  let fragmentFailure := preflightFailureOf { bounds := { maxMessageFragments := 0 } }
    { fin := false, opcode := .text, payload := rawBytes [0x61] } 2
  let bufferFailure :=
    checkLeadingHeader { maxPendingBytes := 3 }
      (pendingState (rawBytes [0x81, 0xFF, 0x00, 0x00, 0x00]))
  let limitCodeOk (failure : Option Failure) : Bool :=
    match failure with
    | some value => value.closeCode == some 1009
    | none => false
  let row5 ← if limitCodeOk messageFailure && limitCodeOk fragmentFailure
      && limitCodeOk bufferFailure then passRow label5
    else failRow label5 s!"message={reprStr (messageFailure.map Failure.closeCode)} fragment={reprStr (fragmentFailure.map Failure.closeCode)} buffer={reprStr (bufferFailure.map Failure.closeCode)}"
  let label6 := "WS12 close code: cancelled, deadlineExpired and transport failures carry no close code"
  let row6 ← checkTrue label6
    ((Failure.cancelled).closeCode.isNone && (Failure.deadlineExpired).closeCode.isNone
      && (Failure.transport "closed").closeCode.isNone)
  let label7 := "WS12 close code: a non-UTF-8 protocol failure maps to 1002 and internalErrorCloseCode is 1011"
  let row7 ← checkTrue label7
    ((Failure.protocol "a framing rule was broken").closeCode == some 1002
      && internalErrorCloseCode == 1011)
  pure (row1 && row2 && row3 && row4 && row5 && row6 && row7)

/-! ## WS12 server close payload construction -/

def checkWS12ServerClose : IO Bool := do
  let label1 := "WS12 server close: code 1000 with reason \"bye\" builds an unfragmented close frame whose decoded info is code 1000 and reason \"bye\""
  let row1 ← match serverCloseFrame (some 1000) "bye" with
    | .error error => failRow label1 s!"expected a close frame, got the error {reprStr error}"
    | .ok frame =>
      match Http.WebSocket.closeInfo frame with
      | .error error => failRow label1 s!"the built frame did not decode: {reprStr error}"
      | .ok info =>
        let expectedInfo : CloseInfo := { code := some 1000, reason := "bye" }
        if frame.fin && frame.opcode == .close && info == expectedInfo
            && frame.payload.size == 2 + "bye".toUTF8.size then passRow label1
        else failRow label1 s!"frame fin={frame.fin} opcode={reprStr frame.opcode} info={reprStr info} payloadSize={frame.payload.size}"
  let label2 := "WS12 server close: code 1010 is refused invalidCloseCode 1010 with a 1011 control accepted"
  let refused ← expectServerCloseFailureSilently label2 (serverClosePayload (some 1010) "")
    (.invalidCloseCode 1010)
  let accepted ← match serverClosePayload (some 1011) "" with
    | .ok _ => pure true
    | .error error => do
      let _ ← failRow label2 s!"expected 1011 to be accepted, got the error {reprStr error}"
      pure false
  let row2 ← if refused && accepted then passRow label2 else pure false
  let label3 := "WS12 server close: a payload over 125 octets is refused controlPayloadTooLarge close 126 and a 125-octet payload is accepted"
  let refusedOver ← expectServerCloseFailureSilently label3 (serverClosePayload (some 1000) (repeatAscii 124))
    (.controlPayloadTooLarge .close 126)
  let acceptedAt ← expectServerCloseOkSilently label3 (serverClosePayload (some 1000) (repeatAscii 123)) 125
  let row3 ← if refusedOver && acceptedAt then passRow label3 else pure false
  let label4 := "WS12 server close: a multi-byte UTF-8 reason is measured in UTF-8 octets against the 125-octet bound"
  let twoByte (n : Nat) : String := String.ofList (List.replicate n 'é')
  let refusedMulti ← expectServerCloseFailureSilently label4 (serverClosePayload (some 1000) (twoByte 62))
    (.controlPayloadTooLarge .close 126)
  let acceptedMulti ← expectServerCloseOkSilently label4 (serverClosePayload (some 1000) (twoByte 61)) 124
  let row4 ← if refusedMulti && acceptedMulti then passRow label4 else pure false
  let label5 := "WS12 server close: a reason without a status code is refused closeReasonWithoutCode and an empty payload with no code is accepted"
  let refusedReason ← expectServerCloseFailureSilently label5 (serverClosePayload none "x") .closeReasonWithoutCode
  let acceptedEmpty ← match serverCloseFrame none "" with
    | .ok frame =>
      if frame.fin && frame.opcode == .close && frame.payload.size == 0 then pure true
      else do
        let _ ← failRow label5 s!"expected an empty close frame, got {describeBytes frame.payload}"
        pure false
    | .error error => do
      let _ ← failRow label5 s!"expected an empty close frame, got the error {reprStr error}"
      pure false
  let row5 ← if refusedReason && acceptedEmpty then passRow label5 else pure false
  let label6 := "WS12 server close: codes outside the server-sent set are refused invalidCloseCode and the server-sent set is accepted"
  let outside : List Nat := [999, 1004, 1005, 1006, 1010, 1015, 1016, 2999, 5000]
  let inside : List Nat := [1000, 1001, 1002, 1003, 1007, 1008, 1009, 1011, 1012, 1013, 1014, 3000, 4999]
  let outsideOk := outside.all fun code =>
    match serverClosePayload (some code) "" with
    | .error error => error == .invalidCloseCode code
    | .ok _ => false
  let insideOk := inside.all fun code =>
    match serverClosePayload (some code) "" with
    | .ok _ => true
    | .error _ => false
  let row6 ← if outsideOk && insideOk then passRow label6
    else failRow label6 s!"outsideRefused={outsideOk} insideAccepted={insideOk}"
  pure (row1 && row2 && row3 && row4 && row5 && row6)

/-! ## WS12 peer and local close transitions -/

/-- The wire payload of a client-direction close frame built through the shared client codec. -/
def clientClosePayload? (code : Option Nat) (reason : String) : ByteArray :=
  match Http.WebSocket.closeFrame code reason with
  | .ok frame => frame.payload
  | .error _ => ByteArray.empty

def peerCloseFrame (code : Option Nat) (reason : String) : Frame :=
  { fin := true, opcode := .close, payload := clientClosePayload? code reason }

def closeEntries (state : State) : Array QueueEntry := state.queue.closes

def checkWS12PeerLocalClose : IO Bool := do
  let label1 := "WS12 peer close: a first peer close with code 1000 and reason \"bye\" is observed and echoed once with the matching server close payload"
  let peerFrame := peerCloseFrame (some 1000) "bye"
  let row1 ← match stepFrame {} State.empty peerFrame with
    | .error failure => failRow label1 s!"expected a peer close observation, got the failure {reprStr failure}"
    | .ok (state, action) =>
      let info : CloseInfo := { code := some 1000, reason := "bye" }
      let expectedEcho :=
        match serverClosePayload (some 1000) "bye" with
        | .ok payload => payload
        | .error _ => ByteArray.empty
      let entries := closeEntries state
      let echoOk := entries.size == 1
        && entries[0]!.kind == .closeEcho
        && entries[0]!.payload == expectedEcho
        && entries[0]!.payload == peerFrame.payload
      let stateOk := state.peerClosed && state.peerCloseEchoed
        && state.peerCloseInfo == some info
        && state.queue.closeCommitted && state.queue.closeFence
      if action == .peerClose info && echoOk && stateOk then passRow label1
      else failRow label1 s!"action={reprStr action} entries={reprStr (entries.map fun e => (e.kind, e.payload.size))} stateClosed={state.peerClosed} echoed={state.peerCloseEchoed}"
  let label2 := "WS12 peer close: a peer close carrying 1010 is echoed once with an empty payload"
  let frame1010 := peerCloseFrame (some 1010) ""
  let row2 ← match stepFrame {} State.empty frame1010 with
    | .error failure => failRow label2 s!"expected a peer close observation, got the failure {reprStr failure}"
    | .ok (state, action) =>
      let info : CloseInfo := { code := some 1010, reason := "" }
      let entries := closeEntries state
      if action == .peerClose info && entries.size == 1
          && entries[0]!.kind == .closeEcho && entries[0]!.payload.size == 0 then passRow label2
      else failRow label2 s!"action={reprStr action} entries={reprStr (entries.map fun e => (e.kind, e.payload.size))}"
  let label3 := "WS12 peer close: a repeated peer close is ignored and never echoed twice"
  let row3 ← match stepFrame {} State.empty peerFrame with
    | .error failure => failRow label3 s!"the first peer close failed: {reprStr failure}"
    | .ok (first, _) =>
      match stepFrame {} first peerFrame with
      | .error failure => failRow label3 s!"expected the repeated close to be ignored, got {reprStr failure}"
      | .ok (second, action) =>
        if action == .continue && second == first && (closeEntries second).size == 1 then passRow label3
        else failRow label3 s!"action={reprStr action} entries={(closeEntries second).size} sameState={second == first}"
  let label4 := "WS12 peer close: a peer close after local close ends the session without a second close entry"
  let row4 ← match commitLocalClose State.empty (some 1000) "bye" with
    | .error error => failRow label4 s!"the local close failed: {reprStr error}"
    | .ok localState =>
      match stepFrame {} localState peerFrame with
      | .error failure => failRow label4 s!"expected the peer close to be observed, got {reprStr failure}"
      | .ok (state, action) =>
        let info : CloseInfo := { code := some 1000, reason := "bye" }
        let entries := closeEntries state
        if action == .peerClose info && state.ended && state.localClose
            && entries.size == 1 && entries[0]!.kind == .close then passRow label4
        else failRow label4 s!"action={reprStr action} ended={state.ended} localClose={state.localClose} entries={reprStr (entries.map fun e => e.kind)}"
  let label5 := "WS12 local close: committing after a peer close ends the handshake and keeps the single close echo"
  let row5 ← match stepFrame {} State.empty peerFrame with
    | .error failure => failRow label5 s!"the peer close failed: {reprStr failure}"
    | .ok (peerState, _) =>
      match commitLocalClose peerState (some 1000) "bye" with
      | .error error => failRow label5 s!"expected the local close to succeed, got {reprStr error}"
      | .ok state =>
        let entries := closeEntries state
        if state.localClose && state.ended && entries.size == 1
            && entries[0]!.kind == .closeEcho then passRow label5
        else failRow label5 s!"localClose={state.localClose} ended={state.ended} entries={reprStr (entries.map fun e => e.kind)}"
  let label6 := "WS12 local close: a first commit with code 1010 is refused invalidCloseCode 1010 and leaves the state unchanged"
  let row6 ← expectCommitFailure label6 (commitLocalClose State.empty (some 1010) "")
    (.invalidCloseCode 1010)
  let label7 := "WS12 local close: repeated commitLocalClose keeps the first close payload and reports no error"
  let row7 ← match commitLocalClose State.empty (some 1000) "bye" with
    | .error error => failRow label7 s!"the first commit failed: {reprStr error}"
    | .ok first =>
      match commitLocalClose first (some 1001) "other" with
      | .error error => failRow label7 s!"the repeated commit failed: {reprStr error}"
      | .ok second =>
        if second == first && (closeEntries second).size == 1 then passRow label7
        else failRow label7 s!"repeated commit changed the state: entries={(closeEntries second).size} same={second == first}"
  let label8 := "WS12 local close: a reason without a status code is refused closeReasonWithoutCode"
  let row8 ← expectCommitFailure label8 (commitLocalClose State.empty none "x") .closeReasonWithoutCode
  pure (row1 && row2 && row3 && row4 && row5 && row6 && row7 && row8)

def checkWS12CloseTerminal : IO Bool := do
  let localState? :=
    match commitLocalClose State.empty (some 1000) "bye" with
    | .ok state => some state
    | .error _ => none
  let label1 := "WS12 close terminal: a valid data frame after local close is validated but not delivered"
  match localState? with
  | none => failRow label1 "the local close fixture failed to commit"
  | some localState =>
    let lateFrame : Frame := { fin := true, opcode := .text, payload := "late".toUTF8 }
    let row1 ← match stepFrame {} localState lateFrame with
      | .error failure => failRow label1 s!"expected the data frame to be validated, got {reprStr failure}"
      | .ok (_, action) => checkEq label1 Action.continue action
    let label2 := "WS12 close terminal: invalid UTF-8 data after local close is still refused with close code 1007"
    let badFrame : Frame := { fin := true, opcode := .text, payload := rawBytes [0xC3, 0x28] }
    let row2 ← match Message.advance {} localState.reassembly badFrame with
      | .ok _ => failRow label2 "the shared message layer accepted invalid UTF-8 after close"
      | .error refusal =>
        let expected := Failure.ofMessageRefusal refusal
        match stepFrame {} localState badFrame with
        | .error actual =>
          if actual == expected && actual.closeCode == some 1007 then passRow label2
          else failRow label2 s!"expected {reprStr expected} with close code some 1007, got {reprStr actual} with close code {reprStr actual.closeCode}"
        | .ok (_, action) => failRow label2 s!"expected the refusal {reprStr expected}, got the action {reprStr action}"
    pure (row1 && row2)

/-! ## WS12 ping/pong -/

def checkWS12PingPong : IO Bool := do
  let label1 := "WS12 ping: a peer ping is observed and its pong with the identical payload is enqueued ahead of application writes"
  let queueConfig : SendQueueConfig := {}
  let (_, withApp) := enqueueText queueConfig State.empty "hi"
  let pingFrame : Frame := { fin := true, opcode := .ping, payload := "abc".toUTF8 }
  let row1 ← match stepFrame {} withApp pingFrame with
    | .error failure => failRow label1 s!"expected the ping observation, got {reprStr failure}"
    | .ok (state, action) =>
      let controls := state.queue.controls
      let (entries, _) := ServerSession.takeBatch queueConfig state
      let orderOk := entries.size ≥ 2
        && entries[0]!.kind == .pong
        && entries[0]!.payload == "abc".toUTF8
        && entries[1]!.kind == .text
      if action == .ping "abc".toUTF8 && controls.size == 1
          && controls[0]!.kind == .pong && controls[0]!.payload == "abc".toUTF8
          && orderOk then passRow label1
      else failRow label1 s!"action={reprStr action} controls={reprStr (controls.map fun e => (e.kind, e.payload.size))} entries={reprStr (entries.map fun e => e.kind)}"
  let label2 := "WS12 ping: a peer ping after local close is observed without enqueuing a pong"
  let row2 ← match commitLocalClose State.empty (some 1000) "bye" with
    | .error error => failRow label2 s!"the local close failed: {reprStr error}"
    | .ok localState =>
      match stepFrame {} localState pingFrame with
      | .error failure => failRow label2 s!"expected the ping observation, got {reprStr failure}"
      | .ok (state, action) =>
        if action == .ping "abc".toUTF8 && state.queue.controls.isEmpty then passRow label2
        else failRow label2 s!"action={reprStr action} controls={state.queue.controls.size}"
  let label3 := "WS12 pong: an unsolicited peer pong is observed with its payload and changes no state"
  let pongFrame : Frame := { fin := true, opcode := .pong, payload := "unsolicited".toUTF8 }
  let row3 ← match stepFrame {} State.empty pongFrame with
    | .error failure => failRow label3 s!"expected the pong observation, got {reprStr failure}"
    | .ok (state, action) =>
      if action == .pong "unsolicited".toUTF8 && state == State.empty then passRow label3
      else failRow label3 s!"action={reprStr action} stateChanged={!(state == State.empty)}"
  pure (row1 && row2 && row3)

/-! ## WS12 send queue -/

/-- Drain repeated `takeBatch` calls until the queue is empty, collecting the entries in order. -/
def drainBatches (config : SendQueueConfig) (state : State) (fuel : Nat) :
    Array QueueEntry × State :=
  match fuel with
  | 0 => (#[], state)
  | fuel + 1 =>
    let (entries, state') := ServerSession.takeBatch config state
    if entries.isEmpty then (#[], state)
    else
      let (rest, final) := drainBatches config state' fuel
      (entries ++ rest, final)

/-- The `(kind, payload)` shape of an entry list for compact failure messages. -/
def entryShapes (entries : Array QueueEntry) : List (QueueKind × Nat) :=
  entries.toList.map fun entry => (entry.kind, entry.payload.size)

def checkWS12SendQueue : IO Bool := do
  let queueConfig : SendQueueConfig := {}
  let label1 := "WS12 send queue: text, binary and control enqueues are accepted with monotone sequence numbers and refused closed after close commit"
  let (r1, s1) := enqueueText queueConfig State.empty "t"
  let (r2, s2) := enqueueBinary queueConfig s1 "b".toUTF8
  let (r3, s3) := enqueuePing s2 "p".toUTF8
  let closedState? := match commitLocalClose s3 (some 1000) "bye" with
    | .ok state => some state
    | .error _ => none
  let row1 ← match closedState? with
    | none => failRow label1 "the local close failed to commit"
    | some closedState =>
      let (r4, _) := enqueueText queueConfig closedState "x"
      let (r5, _) := enqueueBinary queueConfig closedState "x".toUTF8
      let (r6, _) := enqueuePing closedState "x".toUTF8
      let (r7, _) := enqueuePong closedState "x".toUTF8
      let ok := r1 == .accepted 1 && r2 == .accepted 2 && r3 == .accepted 0
        && r4 == .closed && r5 == .closed && r6 == .closed && r7 == .closed
        && s2.queue.application.size == 2
        && s2.queue.application[0]!.kind == .text
        && s2.queue.application[1]!.kind == .binary
      if ok then passRow label1
      else failRow label1 s!"enqueue results={reprStr [r1, r2, r3, r4, r5, r6, r7]} applications={s2.queue.application.size}"
  -- A state with a priority ping, admitted text and binary, and a committed close.
  let (_, sText) := enqueueText queueConfig State.empty "t"
  let (_, sBinary) := enqueueBinary queueConfig sText "b".toUTF8
  let (_, sPing) := enqueuePing sBinary "p".toUTF8
  let mixedState? := match commitLocalClose sPing (some 1000) "bye" with
    | .ok state => some state
    | .error _ => none
  let label2 := "WS12 send queue: takeBatch emits the priority ping, then admitted text and binary FIFO, then the close entry last with nothing after close"
  let row2 ← match mixedState? with
    | none => failRow label2 "the mixed fixture failed to build"
    | some mixedState =>
      let (entries, after) := ServerSession.takeBatch queueConfig mixedState
      let expectedKinds : List QueueKind := [.ping, .text, .binary, .close]
      let actualKinds := entries.toList.map fun entry => entry.kind
      let (postOutcome, _) := enqueueText queueConfig after "post"
      let ok := actualKinds == expectedKinds
        && entries.size == 4
        && entries[0]!.payload == "p".toUTF8
        && entries[1]!.payload == "t".toUTF8
        && entries[2]!.payload == "b".toUTF8
        && after.closeSent
        && postOutcome == .closed
      if ok then passRow label2
      else failRow label2 s!"kinds={reprStr actualKinds} shapes={reprStr (entryShapes entries)} closeSent={after.closeSent} post={reprStr postOutcome}"
  let label3 := "WS12 send queue: one-entry batches preserve the same flattened order and advance writtenSeq to the highest application sequence written"
  let row3 ← match mixedState? with
    | none => failRow label3 "the mixed fixture failed to build"
    | some mixedState =>
      let (singleEntries, _) := ServerSession.takeBatch queueConfig mixedState
      let (batchedEntries, finalState) :=
        drainBatches { queueConfig with maxBatchMessages := 1 } mixedState 10
      let sameOrder := singleEntries.toList.map (fun e => (e.kind, e.payload))
        == batchedEntries.toList.map (fun e => (e.kind, e.payload))
      if sameOrder && finalState.queue.writtenSeq == 2
          && batchedEntries.size == 4 then passRow label3
      else failRow label3 s!"sameOrder={sameOrder} writtenSeq={finalState.queue.writtenSeq} batchCount={batchedEntries.size} shapes={reprStr (entryShapes batchedEntries)}"
  let label4 := "WS12 send queue: a close committed while an application message is admitted drains that message before the close"
  let row4 ← match commitLocalClose sText (some 1000) "bye" with
    | .error error => failRow label4 s!"the local close failed: {reprStr error}"
    | .ok state =>
      let (entries, _) := ServerSession.takeBatch queueConfig state
      let kinds := entries.toList.map fun entry => entry.kind
      if kinds == [.text, .close] then passRow label4
      else failRow label4 s!"expected text then close, got {reprStr kinds}"
  let label5 := "WS12 send queue: an application message over maxQueuedBytes is refused tooLarge with the bound and leaves the state unchanged"
  let smallConfig : SendQueueConfig := { maxQueuedBytes := 4 }
  let (overOutcome, overState) := enqueueText smallConfig State.empty "hello"
  let row5 ← if overOutcome == .tooLarge 4 && overState == State.empty then passRow label5
    else failRow label5 s!"outcome={reprStr overOutcome} stateChanged={!(overState == State.empty)}"
  let label6 := "WS12 send queue: an enqueue over maxQueuedMessages or remaining maxQueuedBytes is refused full with the state unchanged"
  let countConfig : SendQueueConfig := { maxQueuedMessages := 1, maxQueuedBytes := 16 }
  let (_, countFirst) := enqueueText countConfig State.empty "ab"
  let (countOutcome, countState) := enqueueText countConfig countFirst "cd"
  let bytesConfig : SendQueueConfig := { maxQueuedMessages := 2, maxQueuedBytes := 4 }
  let (_, bytesFirst) := enqueueText bytesConfig State.empty "ab"
  let (bytesOutcome, bytesState) := enqueueText bytesConfig bytesFirst "cde"
  let row6 ← if countOutcome == .full && countState == countFirst
      && bytesOutcome == .full && bytesState == bytesFirst then passRow label6
    else failRow label6 s!"count={reprStr countOutcome} countSame={countState == countFirst} bytes={reprStr bytesOutcome} bytesSame={bytesState == bytesFirst}"
  let label7 := "WS12 send queue: a control payload over 125 octets is refused tooLarge 125 and a 125-octet control is accepted"
  let (overControl, overControlState) := enqueuePing State.empty (repeatBytes 126 0)
  let (atControl, atControlState) := enqueuePing State.empty (repeatBytes 125 0)
  let (pongOver, _) := enqueuePong State.empty (repeatBytes 126 0)
  let row7 ← if overControl == .tooLarge 125 && overControlState == State.empty
      && atControl == .accepted 0 && atControlState.queue.controls.size == 1
      && pongOver == .tooLarge 125 then passRow label7
    else failRow label7 s!"pingOver={reprStr overControl} pingAt={reprStr atControl} pongOver={reprStr pongOver}"
  pure (row1 && row2 && row3 && row4 && row5 && row6 && row7)

/-! ## WS12 state transitions -/

def checkWS12State : IO Bool := do
  let label1 := "WS12 state: initial prefetched bytes become pending input and appendPending and consumePending move the queue"
  let initial := State.initial "abc".toUTF8
  let appended := (State.empty.appendPending "abc".toUTF8).appendPending "de".toUTF8
  let consumed := appended.consumePending 2
  let prefixOk := consumed.pending.prefix? 3 == some "cde".toUTF8
  let row1 ← if initial.pending.bytes == 3 && (State.initial ByteArray.empty).pending.bytes == 0
      && appended.pending.bytes == 5 && consumed.pending.bytes == 3 && prefixOk then passRow label1
    else failRow label1 s!"initial={initial.pending.bytes} appended={appended.pending.bytes} consumed={consumed.pending.bytes} prefixOk={prefixOk}"
  let label2 := "WS12 state: markFailed ends the session, clears the fragmented reassembly, keeps pending input and fences outbound enqueues"
  let fragmented : State :=
    { initial with
      reassembly := { fragmented := some .text, fragments := #[rawBytes [0x61]], bytes := 1, count := 1 } }
  let failed := fragmented.markFailed
  let (postOutcome, _) := enqueueText {} failed "x"
  let row2 ← if failed.ended && failed.reassembly == Message.Reassembly.empty
      && failed.pending.bytes == 3 && failed.outboundFenced && postOutcome == .closed then passRow label2
    else failRow label2 s!"ended={failed.ended} reassemblyFragmented={failed.reassembly.fragmented.isSome} pending={failed.pending.bytes} fenced={failed.outboundFenced} post={reprStr postOutcome}"
  let label3 := "WS12 state: markEnded fences outbound enqueues"
  let ended := State.empty.markEnded
  let (endedOutcome, _) := enqueueText {} ended "x"
  let row3 ← if ended.ended? && ended.outboundFenced && endedOutcome == .closed then passRow label3
    else failRow label3 s!"ended={ended.ended?} fenced={ended.outboundFenced} post={reprStr endedOutcome}"
  pure (row1 && row2 && row3)

/-! ## Loopback route harness and client helpers

  The loopback rows run the real public `serveH1CarrierGroupPinnedStreamingUpgrade` route on
  `127.0.0.1` with check-owned handler closures and real `LeanIn.Net.Tcp` client sockets. The
  only doubles are check-owned registrations, gates, stop tasks and a recording wrapper around
  `LeanIn.Runtime.HarnessClock`. -/

/-- Run one synchronous non-blocking `IO` action from a pinned step on the connection's owner
lane. Every check action passed here only records into an `IO.Ref` or releases a check gate. -/
def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.liftIO action

/-- A one-shot condition-variable gate: release is idempotent, wait parks until released. -/
structure WsGate where
  state : Std.Mutex Bool
  cv : Std.Condvar

def WsGate.new : IO WsGate := do
  let state ← Std.Mutex.new false
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def WsGate.release (gate : WsGate) : IO Unit :=
  gate.state.atomically do
    set true
    gate.cv.notifyAll

def WsGate.wait (gate : WsGate) : IO Unit :=
  gate.state.atomicallyOnce gate.cv (pred := do pure (← get)) (k := pure ())

/-- A monotone counter of timers armed on a recording clock, with a wait for the next arm. -/
structure ArmCounter where
  state : Std.Mutex Nat
  cv : Std.Condvar

def ArmCounter.new : IO ArmCounter := do
  let state ← Std.Mutex.new 0
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def ArmCounter.bump (counter : ArmCounter) : IO Unit :=
  counter.state.atomically do
    set ((← get) + 1)
    counter.cv.notifyAll

def ArmCounter.current (counter : ArmCounter) : IO Nat :=
  counter.state.atomically do pure (← get)

def ArmCounter.waitAbove (counter : ArmCounter) (before : Nat) : IO Unit :=
  counter.state.atomicallyOnce counter.cv
    (pred := do return (← get) > before)
    (k := pure ())

/-- Wrap a harness clock so `schedule` and `scheduleCancel` bump the arm counter. -/
def recordingClock (base : LeanIn.Runtime.Clock) (arms : ArmCounter) :
    LeanIn.Runtime.Clock :=
  { base with
    schedule := fun delay cancel fire => do
      base.schedule delay cancel fire
      arms.bump
    scheduleCancel := fun delay cancel fire onCancel => do
      let retire ← base.scheduleCancel delay cancel fire onCancel
      arms.bump
      pure retire }

def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def fireStop (stop : LeanIn.Task.Task Unit) : IO Unit :=
  LeanIn.Task.Cancel.cancel stop.token

/-- The route's published bound address, or its terminal outcome if it stopped first. -/
structure RouteAnnounce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def RouteAnnounce.new : IO RouteAnnounce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def RouteAnnounce.publish (announce : RouteAnnounce)
    (address : Std.Net.SocketAddress) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def RouteAnnounce.fail (announce : RouteAnnounce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def routeAnnounceEarlyMessage : String :=
  "the route terminated before publishing its bound address"

def RouteAnnounce.watch (announce : RouteAnnounce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () => RouteAnnounce.fail announce (IO.userError routeAnnounceEarlyMessage)
      | .error error => RouteAnnounce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

def RouteAnnounce.wait (announce : RouteAnnounce) :
    IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
          return (Except.error (.userError "the route startup wait woke without a state")))

def portOfSocketAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

/-- Serve one upgrade route on `127.0.0.1` with the given handler and connection bound, run the
client on a separate executor and carrier loop, and return the client's result once the route has
returned. -/
def withUpgradeRoute {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256))
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (readControls : HttpServerLeanin.ReadControls := {})
    (executor? : Option (LeanIn.Runtime.Executor 256) := none) :
    IO (Except IO.Error α) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    match executor? with
    | some existing => pure existing
    | none => LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← RouteAnnounce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade executor () 1
          (LeanIn.Runtime.loopback 0) handler (fun _ => pure ())
          (count? := some connections)
          (announce := fun address _ => RouteAnnounce.publish announce address)
          (readControls := readControls)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  RouteAnnounce.watch announce server
  match ← RouteAnnounce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      pure (.error error)
  | .ok address => do
      let port := portOfSocketAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error error => do
          try executor.stop catch _ => pure ()
          let _ ← IO.wait server
          LeanIn.Runtime.Io.stop
          pure (.error error)
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          try executor.stop catch _ => pure ()
          LeanIn.Runtime.Io.stop
          match served with
          | .ok () => pure (.ok value)
          | .error error => pure (.error error)

/-! ## Client wire helpers -/

/-- Text for a transport-channel error. -/
def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Put a transport-channel client operation on this check's `IO.Error` channel. -/
def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-- Run one of this check's `IO` helpers inside the client carrier program. -/
def liftCheck {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α := monadLift action

/-- The client upgrade request head for `target`, optionally offering protocols. -/
def wsRequest (target : String) (offered : Option String := none) : ByteArray :=
  let base : Array (String × String) :=
    #[("Host", "127.0.0.1"), ("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Key", sampleKey), ("Sec-WebSocket-Version", "13")]
  let fields := match offered with
    | none => base
    | some protocols => base.push ("Sec-WebSocket-Protocol", protocols)
  rawRequest s!"GET {target} HTTP/1.1" fields

/-- The bytes a received response carries after its head's terminating CRLFCRLF. -/
def afterResponseHead (wire : ByteArray) : Option ByteArray :=
  Id.run do
    let mut index := 0
    while index + 4 <= wire.size do
      if wire[index]! == 13 && wire[index + 1]! == 10
          && wire[index + 2]! == 13 && wire[index + 3]! == 10 then
        return some (wire.extract (index + 4) wire.size)
      index := index + 1
    return none

/-- Read until a complete response head has arrived and parse it with the shared decoder. -/
partial def clientReadHead (client : LeanIn.Net.Tcp.Client) (buffer : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Http.Wire.ResponseHead × ByteArray) := do
  if (afterResponseHead buffer).isSome then
    match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) buffer with
    | .error error =>
        throw (.userError s!"the response head does not parse: {reprStr error}")
    | .ok pair => pure pair
  else
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => throw (.userError "the connection ended before a response head")
    | some bytes => clientReadHead client (buffer ++ bytes)

/-- Connect to the route's loopback port. -/
def clientConnect (port : Nat) : LeanIn.Task.EAsync IO.Error LeanIn.Net.Tcp.Client :=
  liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))

/-- Open one WebSocket connection: connect, send the handshake request, and parse the head. -/
def clientHandshake (port : Nat) (target : String) (offered : Option String := none) :
    LeanIn.Task.EAsync IO.Error
      (LeanIn.Net.Tcp.Client × Http.Wire.ResponseHead × ByteArray) := do
  let client ← clientConnect port
  LeanIn.Net.Tcp.send client (wsRequest target offered)
  let (head, rest) ← clientReadHead client ByteArray.empty
  pure (client, head, rest)

/-- Read one whole server frame, retaining unconsumed bytes. -/
partial def clientReadFrame (client : LeanIn.Net.Tcp.Client) (buffer : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Frame × ByteArray) := do
  match Http.WebSocket.decode buffer with
  | .error error => throw (.userError s!"the server frame does not decode: {reprStr error}")
  | .ok .incomplete =>
      match ← LeanIn.Net.Tcp.recv client 65536 with
      | none => throw (.userError "the connection ended before a frame")
      | some bytes => clientReadFrame client (buffer ++ bytes)
  | .ok (.complete frame rest) => pure (frame, rest)

/-- Read `count` whole server frames in order. -/
partial def clientReadFrames (client : LeanIn.Net.Tcp.Client) (buffer : ByteArray)
    (count : Nat) (acc : Array Frame := #[]) :
    LeanIn.Task.EAsync IO.Error (Array Frame × ByteArray) := do
  if count == 0 then pure (acc, buffer)
  else
    let (frame, rest) ← clientReadFrame client buffer
    clientReadFrames client rest (count - 1) (acc.push frame)

/-- Decode every complete frame in `bytes`, leaving any trailing partial frame unconsumed. -/
partial def decodeCompleteFrames (bytes : ByteArray) (acc : Array Frame := #[]) :
    Except String (Array Frame × ByteArray) := do
  if bytes.isEmpty then pure (acc, bytes)
  else
    match Http.WebSocket.decode bytes with
    | .error error => throw (reprStr error)
    | .ok .incomplete => pure (acc, bytes)
    | .ok (.complete frame rest) => decodeCompleteFrames rest (acc.push frame)

/-- Read bytes until the peer closes, starting with already-received bytes. -/
partial def clientReadToEnd (client : LeanIn.Net.Tcp.Client) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  match ← LeanIn.Net.Tcp.recv client 65536 with
  | none => pure acc
  | some bytes => clientReadToEnd client (acc ++ bytes)

/-- Read frames until EOF, returning decoded frames and any trailing partial bytes. -/
partial def clientReadFramesToEnd (client : LeanIn.Net.Tcp.Client)
    (buffer : ByteArray) (acc : Array Frame := #[]) :
    LeanIn.Task.EAsync IO.Error (Array Frame × ByteArray) := do
  match Http.WebSocket.decode buffer with
  | .error error => throw (.userError s!"a server frame does not decode: {reprStr error}")
  | .ok (.complete frame rest) => clientReadFramesToEnd client rest (acc.push frame)
  | .ok .incomplete =>
      match ← LeanIn.Net.Tcp.recv client 65536 with
      | none => pure (acc, buffer)
      | some bytes => clientReadFramesToEnd client (buffer ++ bytes) acc

/-- Encode one masked client frame, reporting a codec refusal as a client error. -/
def encodeMaskedFrame (frame : Frame) : Except String ByteArray :=
  match Http.WebSocket.encode maskKey frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

/-- Encode one masked client close frame, reporting a codec refusal as a client error. -/
def encodeMaskedClose (code : Option Nat) (reason : String) : Except String ByteArray :=
  match Http.WebSocket.closeFrame code reason with
  | .error error => .error (reprStr error)
  | .ok frame => encodeMaskedFrame frame

/-- Send one encoded client frame or fail the client with its codec refusal. -/
def clientSendFrame (client : LeanIn.Net.Tcp.Client) (frame : Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let bytes ← match encodeMaskedFrame frame with
    | .ok bytes => pure bytes
    | .error detail => throw (.userError detail)
  LeanIn.Net.Tcp.send client bytes

/-- Send one encoded masked close frame or fail the client with its codec refusal. -/
def clientSendClose (client : LeanIn.Net.Tcp.Client) (code : Option Nat)
    (reason : String) : LeanIn.Task.EAsync IO.Error Unit := do
  let bytes ← match encodeMaskedClose code reason with
    | .ok bytes => pure bytes
    | .error detail => throw (.userError detail)
  LeanIn.Net.Tcp.send client bytes

/-- The value of the named parsed header when it appears exactly once. -/
def uniqueHeaderValue? (headers : Array Header) (name : String) : Option String :=
  let matching := headers.filter fun header => header.name == name
  match matching[0]? with
  | some header => if matching.size == 1 then some header.value else none
  | none => none

/-- A default frame for indexed failure-rendering only; rows assert parsed frame equality. -/
instance : Inhabited Frame :=
  ⟨{ fin := false, opcode := .text, payload := ByteArray.empty }⟩

/-- Compare a parsed frame to an expected one. -/
def checkFrameEq (label : String) (expected actual : Frame) : IO Bool :=
  if expected == actual then passRow label
  else failRow label s!"expected {describeFrame expected}, got {describeFrame actual}"

/-- A readable list of frame shapes. -/
def describeFrames (frames : Array Frame) : String :=
  "[" ++ String.intercalate ", " (frames.toList.map describeFrame) ++ "]"

/-- Count frames carrying the given opcode. -/
def countOpcode (frames : Array Frame) (opcode : Opcode) : Nat :=
  frames.foldl (fun n frame => if frame.opcode == opcode then n + 1 else n) 0

/-- Record one keyed server event. -/
def recordKeyEvent (events : IO.Ref (Array (String × WebSocketEvent))) (key : String)
    (event : WebSocketEvent) : IO Unit :=
  events.modify fun arr => arr.push (key, event)

/-- The recorded events for one key, in arrival order. -/
def eventsForKey (events : IO.Ref (Array (String × WebSocketEvent))) (key : String) :
    IO (Array WebSocketEvent) := do
  let arr ← events.get
  pure (arr.filterMap fun pair => if pair.1 == key then some pair.2 else none)

/-- Record one keyed terminal outcome. -/
def recordKeyOutcome (outcomes : IO.Ref (Array (String × WebSocketOutcome))) (key : String)
    (outcome : WebSocketOutcome) : IO Unit :=
  outcomes.modify fun arr => arr.push (key, outcome)

/-- The recorded terminal outcome for one key. -/
def outcomeForKey (outcomes : IO.Ref (Array (String × WebSocketOutcome))) (key : String) :
    IO (Option WebSocketOutcome) := do
  let arr ← outcomes.get
  match (arr.filter fun pair => pair.1 == key).toList with
  | [] => pure none
  | pairs => pure ((pairs.reverse.head?).map fun pair => pair.2)

/-- Record one keyed next? failure. -/
def recordKeyFailure (failures : IO.Ref (Array (String × WebSocketFailure))) (key : String)
    (failure : WebSocketFailure) : IO Unit :=
  failures.modify fun arr => arr.push (key, failure)

/-- The recorded next? failure for one key. -/
def failureForKey (failures : IO.Ref (Array (String × WebSocketFailure))) (key : String) :
    IO (Option WebSocketFailure) := do
  let arr ← failures.get
  match (arr.filter fun pair => pair.1 == key).toList with
  | [] => pure none
  | pairs => pure ((pairs.reverse.head?).map fun pair => pair.2)

/-- Record a handler invocation. -/
def recordKeyCount (counts : IO.Ref (Array (String × Nat))) (key : String) : IO Unit :=
  counts.modify fun arr =>
    if arr.any (fun pair => pair.1 == key) then
      arr.map fun pair => if pair.1 == key then (pair.1, pair.2 + 1) else pair
    else
      arr.push (key, 1)

/-- The recorded invocation count for one key. -/
def countForKey (counts : IO.Ref (Array (String × Nat))) (key : String) : IO Nat := do
  let arr ← counts.get
  match arr.find? (fun pair => pair.1 == key) with
  | some pair => pure pair.2
  | none => pure 0

/-- An `onOutcome` callback recording the outcome for one target key and releasing an optional
gate and an optional fallback gate. -/
def onOutcomeFor (outcomes : IO.Ref (Array (String × WebSocketOutcome))) (key : String)
    (gate? : Option WsGate := none) (fallbackGate? : Option WsGate := none) :
    WebSocketOutcome → LeanIn.Runtime.Pinned Unit :=
  fun outcome => pinnedIO do
    recordKeyOutcome outcomes key outcome
    match gate? with
    | some gate => gate.release
    | none => pure ()
    match fallbackGate? with
    | some gate => gate.release
    | none => pure ()

/-- An `onRefusal` callback recording the refusal for one target key. -/
def onRefusalFor (refusals : IO.Ref (Array (String × HttpServerLeanin.WebSocketHandshakeRefusal)))
    (key : String) (gate? : Option WsGate := none) :
    HttpServerLeanin.WebSocketHandshakeRefusal → LeanIn.Runtime.Pinned Unit :=
  fun refusal => pinnedIO do
    refusals.modify fun arr => arr.push (key, refusal)
    match gate? with
    | some gate => gate.release
    | none => pure ()

/-- The recorded refusal for one key. -/
def refusalForKey (refusals : IO.Ref (Array (String × HttpServerLeanin.WebSocketHandshakeRefusal)))
    (key : String) : IO (Option HttpServerLeanin.WebSocketHandshakeRefusal) := do
  let arr ← refusals.get
  match (arr.filter fun pair => pair.1 == key).toList with
  | [] => pure none
  | pairs => pure ((pairs.reverse.head?).map fun pair => pair.2)

/-- A handler that waits for one event and returns. -/
def waitOneConnection (conn : HttpServerLeanin.WebSocketConnection) :
    LeanIn.Runtime.Pinned Unit := do
  let _ ← conn.next?
  pure ()

/-- A handler that records every event under `key` and echoes text and binary messages. -/
partial def eventEchoConnection (events : IO.Ref (Array (String × WebSocketEvent)))
    (key : String) (conn : HttpServerLeanin.WebSocketConnection) :
    LeanIn.Runtime.Pinned Unit := do
  match ← conn.next? with
  | .error _ => pure ()
  | .ok event => do
      pinnedIO (recordKeyEvent events key event)
      match event with
      | .text value => do
          let _ ← conn.sendText value
          eventEchoConnection events key conn
      | .binary payload => do
          let _ ← conn.sendBinary payload
          eventEchoConnection events key conn
      | _ => eventEchoConnection events key conn

/-- Convert a check-side `WebSocketFailure` to the shared session failure for close-code
comparison without naming private session constants. -/
def sessionFailureForCloseCode (failure : WebSocketFailure) :
    Http.WebSocket.ServerSession.Failure :=
  match failure with
  | .protocol message => .protocol message
  | .frame error => .frame error
  | .messageLimit bound => .messageLimit bound
  | .fragmentLimit bound => .fragmentLimit bound
  | .bufferLimit bound => .bufferLimit bound
  | .cancelled => .cancelled
  | .deadlineExpired => .deadlineExpired
  | .transport message => .transport message

/-- Whether a recorded outcome is `.protocolError code failure` matching the expected failure.
When `anyProtocol` is true the failure must be some `.protocol _`. -/
def outcomeIsProtocolError (outcome? : Option WebSocketOutcome) (code : Nat)
    (expectedFailure : WebSocketFailure) (anyProtocol : Bool) : Bool :=
  match outcome? with
  | some (.protocolError actualCode actualFailure) =>
      actualCode == code &&
        (if anyProtocol then
          match actualFailure with
          | .protocol _ => true
          | _ => false
        else actualFailure == expectedFailure)
  | _ => false

/-- Whether an optional terminal outcome equals the expected outcome. -/
def outcomeIs (outcome? : Option WebSocketOutcome) (expected : WebSocketOutcome) : Bool :=
  outcome? == some expected

/-- A readable rendering of a recorded optional outcome. -/
def describeOutcome? (outcome? : Option WebSocketOutcome) : String :=
  match outcome? with
  | some outcome => reprStr outcome
  | none => "none"

/-! ## WS1 accepted 101 and subprotocol selection over loopback -/

def checkWS1 : IO Bool := do
  let outcomes ← IO.mkRef (#[] : Array (String × WebSocketOutcome))
  let events ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let refusals ← IO.mkRef (#[] : Array (String × HttpServerLeanin.WebSocketHandshakeRefusal))
  let chatConfig : HttpServerLeanin.WebSocketConfig :=
    { subprotocols := #["chat", "superchat"] }
  let requireConfig : HttpServerLeanin.WebSocketConfig :=
    { subprotocols := #["chat"], requireSubprotocol := true }
  let handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
    fun _ request => do
      let target := request.head.target
      if target == "/ws1/select" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) chatConfig request
          waitOneConnection (onOutcome := onOutcomeFor outcomes "/ws1/select")
      else if target == "/ws1/nomatch" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) chatConfig request
          waitOneConnection (onOutcome := onOutcomeFor outcomes "/ws1/nomatch")
      else if target == "/ws1/nooffer" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) chatConfig request
          waitOneConnection (onOutcome := onOutcomeFor outcomes "/ws1/nooffer")
      else if target == "/ws1/require" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) requireConfig request
          waitOneConnection
          (onOutcome := onOutcomeFor outcomes "/ws1/require")
          (onRefusal := onRefusalFor refusals "/ws1/require")
      else if target == "/ws1/control" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) chatConfig request
          waitOneConnection (onOutcome := onOutcomeFor outcomes "/ws1/control")
      else if target == "/ws1/roundtrip" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) chatConfig request
          (eventEchoConnection events "/ws1/roundtrip")
          (onOutcome := onOutcomeFor outcomes "/ws1/roundtrip")
      else
        pure (.response { status := { code := 404 } })
  let client : Nat → LeanIn.Task.EAsync IO.Error Bool := fun port => do
    let expectedAccept := Http.WebSocket.Handshake.acceptKey sampleKey
    let label1 := "WS1 loopback: a valid request offering \"superchat, chat\" with supported [chat, superchat] yields a parsed 101 selecting chat"
    let label2 := "WS1 loopback: the 101 head is HTTP/1.1 status 101 with exactly Upgrade, Connection, Sec-WebSocket-Accept and Sec-WebSocket-Protocol in that order"
    let label3 := "WS1 loopback: the Sec-WebSocket-Accept value equals acceptKey of the sent key and the RFC 6455 sample value"
    let (cSelect, headSelect, _restSelect) ←
      clientHandshake port "/ws1/select" (some "superchat, chat")
    let row1 ← liftCheck do
      let ok := headSelect.version == Version.http11
        && headSelect.status.code == 101
        && uniqueHeaderValue? headSelect.headers "Sec-WebSocket-Protocol" == some "chat"
      if ok then passRow label1
      else failRow label1 s!"version={reprStr headSelect.version} status={headSelect.status.code} protocol={reprStr (uniqueHeaderValue? headSelect.headers "Sec-WebSocket-Protocol")}"
    let row2 ← liftCheck do
      let expected : Array (String × String) :=
        #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
          ("Sec-WebSocket-Accept", expectedAccept),
          ("Sec-WebSocket-Protocol", "chat")]
      let ok := headSelect.version == Version.http11
        && headSelect.status.code == 101
        && headerPairs headSelect.headers == expected
      if ok then passRow label2
      else failRow label2 s!"version={reprStr headSelect.version} status={headSelect.status.code} headers={describeHeaderPairs (headerPairs headSelect.headers)}"
    let row3 ← liftCheck do
      let sampleOk := expectedAccept == sampleAccept
      let headerOk := uniqueHeaderValue? headSelect.headers "Sec-WebSocket-Accept" == some expectedAccept
      let ok := sampleOk && headerOk
      if ok then passRow label3
      else failRow label3 s!"acceptKey={reprStr expectedAccept} sample={reprStr sampleAccept} header={reprStr (uniqueHeaderValue? headSelect.headers "Sec-WebSocket-Accept")}"
    LeanIn.Net.Tcp.close cSelect
    let label4 := "WS1 loopback: a valid request offering no supported protocol yields a 101 with no Sec-WebSocket-Protocol and selects none"
    let (cNoMatch, headNoMatch, _) ← clientHandshake port "/ws1/nomatch" (some "other")
    let row4 ← liftCheck do
      let expected : Array (String × String) :=
        #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
          ("Sec-WebSocket-Accept", expectedAccept)]
      let ok := headNoMatch.status.code == 101
        && uniqueHeaderValue? headNoMatch.headers "Sec-WebSocket-Protocol" == none
        && headerPairs headNoMatch.headers == expected
      if ok then passRow label4
      else failRow label4 s!"status={headNoMatch.status.code} protocol={reprStr (uniqueHeaderValue? headNoMatch.headers "Sec-WebSocket-Protocol")} headers={describeHeaderPairs (headerPairs headNoMatch.headers)}"
    LeanIn.Net.Tcp.close cNoMatch
    let label5 := "WS1 loopback: a valid request with no subprotocol offer yields a 101 with no Sec-WebSocket-Protocol and selects none"
    let (cNoOffer, headNoOffer, _) ← clientHandshake port "/ws1/nooffer" none
    let row5 ← liftCheck do
      let expected : Array (String × String) :=
        #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
          ("Sec-WebSocket-Accept", expectedAccept)]
      let ok := headNoOffer.status.code == 101
        && uniqueHeaderValue? headNoOffer.headers "Sec-WebSocket-Protocol" == none
        && headerPairs headNoOffer.headers == expected
      if ok then passRow label5
      else failRow label5 s!"status={headNoOffer.status.code} protocol={reprStr (uniqueHeaderValue? headNoOffer.headers "Sec-WebSocket-Protocol")} headers={describeHeaderPairs (headerPairs headNoOffer.headers)}"
    LeanIn.Net.Tcp.close cNoOffer
    let label6 := "WS1 loopback: requireSubprotocol true refuses a valid request selecting none with a parsed 426 carrying exactly one Upgrade: websocket, bodyless Content-Length 0 and no body"
    let (cRequire, headRequire, restRequire) ← clientHandshake port "/ws1/require" (some "other")
    let row6 ← liftCheck do
      let upgradeFields := Http.Wire.headerValues headRequire.headers "Upgrade"
      let contentLengthFields := Http.Wire.headerValues headRequire.headers "Content-Length"
      let refusal ← refusalForKey refusals "/ws1/require"
      let ok := headRequire.version == Version.http11
        && headRequire.status.code == 426
        && upgradeFields == #["websocket"]
        && contentLengthFields == #["0"]
        && restRequire.isEmpty
        && refusal == some .subprotocolRequired
      if ok then passRow label6
      else failRow label6 s!"version={reprStr headRequire.version} status={headRequire.status.code} upgrade={reprStr upgradeFields} contentLength={reprStr contentLengthFields} body={describeBytes restRequire} refusal={reprStr refusal}"
    LeanIn.Net.Tcp.close cRequire
    let label7 := "WS1 loopback: after the requireSubprotocol refusal the same listener serves an accepted 101 control connection"
    let (cControl, headControl, _) ← clientHandshake port "/ws1/control" (some "chat")
    let row7 ← liftCheck do
      let ok := headControl.version == Version.http11
        && headControl.status.code == 101
        && uniqueHeaderValue? headControl.headers "Sec-WebSocket-Protocol" == some "chat"
      if ok then passRow label7
      else failRow label7 s!"status={headControl.status.code} protocol={reprStr (uniqueHeaderValue? headControl.headers "Sec-WebSocket-Protocol")}"
    LeanIn.Net.Tcp.close cControl
    let label8 := "WS1 loopback: the accepted connection completes one masked-client/unmasked-server text frame round-trip"
    let (cRound, headRound, restRound) ←
      clientHandshake port "/ws1/roundtrip" (some "superchat, chat")
    let roundFrame : Frame := { fin := true, opcode := .text, payload := "ws1-frame".toUTF8 }
    let (frameOk, row8) ← do
      let encoded ← match encodeMaskedFrame roundFrame with
        | .ok bytes => pure bytes
        | .error detail => throw (.userError detail)
      LeanIn.Net.Tcp.send cRound encoded
      let (echoed, _restEcho) ← clientReadFrame cRound restRound
      let maskBit := encoded.size > 1 && (((encoded.get! 1) &&& 0x80) != 0)
      let ok ← liftCheck do
        let statusOk := headRound.status.code == 101
          && uniqueHeaderValue? headRound.headers "Sec-WebSocket-Protocol" == some "chat"
        if statusOk && maskBit && echoed == roundFrame then passRow label8
        else failRow label8 s!"status={headRound.status.code} maskBit={maskBit} echoed={describeFrame echoed}"
      pure (echoed == roundFrame, ok)
    LeanIn.Net.Tcp.close cRound
    pure (row1 && row2 && row3 && row4 && row5 && row6 && row7 && row8 && frameOk)
  match ← withUpgradeRoute 6 handler client with
  | .error error => do
      let _ ← failRow "WS1 loopback: the route and client exchanges complete"
        (toString error)
      pure false
  | .ok ok => pure ok

/-- A handler that records every event under `key`, releases `gate` on a ping event, and echoes
text and binary messages. -/
partial def eventEchoWithPingGate (events : IO.Ref (Array (String × WebSocketEvent)))
    (key : String) (gate : WsGate) (conn : HttpServerLeanin.WebSocketConnection) :
    LeanIn.Runtime.Pinned Unit := do
  match ← conn.next? with
  | .error _ => pure ()
  | .ok event => do
      pinnedIO (recordKeyEvent events key event)
      match event with
      | .ping _ => do
          pinnedIO gate.release
          eventEchoWithPingGate events key gate conn
      | .text value => do
          let _ ← conn.sendText value
          eventEchoWithPingGate events key gate conn
      | .binary payload => do
          let _ ← conn.sendBinary payload
          eventEchoWithPingGate events key gate conn
      | _ => eventEchoWithPingGate events key gate conn

/-! ## WS3 fragmented and empty messages -/

def checkWS3 : IO Bool := do
  let events ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let outcomes ← IO.mkRef (#[] : Array (String × WebSocketOutcome))
  let pingGate ← WsGate.new
  let handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
    fun _ request => do
      let target := request.head.target
      let config : HttpServerLeanin.WebSocketConfig := {}
      if target == "/ws3/interleave" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) config request
          (eventEchoWithPingGate events target pingGate)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws3/text" || target == "/ws3/binary"
          || target == "/ws3/emptytext" || target == "/ws3/emptybinary"
          || target == "/ws3/emptyfirst" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) config request
          (eventEchoConnection events target)
          (onOutcome := onOutcomeFor outcomes target)
      else
        pure (.response { status := { code := 404 } })
  let client : Nat → LeanIn.Task.EAsync IO.Error Bool := fun port => do
    let label1 := "WS3 fragments: a masked non-final \"he\" and final continuation \"llo\" deliver one text event \"hello\" and echo one unmasked text frame"
    let (c1, _, r1) ← clientHandshake port "/ws3/text"
    let f1a : Frame := { fin := false, opcode := .text, payload := "he".toUTF8 }
    let f1b : Frame := { fin := true, opcode := .continuation, payload := "llo".toUTF8 }
    let row1 ← do
      clientSendFrame c1 f1a
      clientSendFrame c1 f1b
      let (echo, _) ← clientReadFrame c1 r1
      let expected : Frame := { fin := true, opcode := .text, payload := "hello".toUTF8 }
      liftCheck do
        let evs ← eventsForKey events "/ws3/text"
        let ok := echo == expected && evs == #[WebSocketEvent.text "hello"]
        if ok then passRow label1
        else failRow label1 s!"echo={describeFrame echo} events={reprStr evs}"
    LeanIn.Net.Tcp.close c1
    let label2 := "WS3 fragments: a binary message split \"ab\", an empty continuation and \"cd\" delivers one binary event \"abcd\" and echoes one unmasked binary frame"
    let (c2, _, r2) ← clientHandshake port "/ws3/binary"
    let f2a : Frame := { fin := false, opcode := .binary, payload := "ab".toUTF8 }
    let f2b : Frame := { fin := false, opcode := .continuation, payload := ByteArray.empty }
    let f2c : Frame := { fin := true, opcode := .continuation, payload := "cd".toUTF8 }
    let row2 ← do
      for frame in #[f2a, f2b, f2c] do
        clientSendFrame c2 frame
      let (echo, _) ← clientReadFrame c2 r2
      let expected : Frame := { fin := true, opcode := .binary, payload := "abcd".toUTF8 }
      liftCheck do
        let evs ← eventsForKey events "/ws3/binary"
        let ok := echo == expected && evs == #[WebSocketEvent.binary "abcd".toUTF8]
        if ok then passRow label2
        else failRow label2 s!"echo={describeFrame echo} events={reprStr evs}"
    LeanIn.Net.Tcp.close c2
    let label3 := "WS3 fragments: a ping between text fragments is observed before the completed text event and its pong payload precedes the text echo on the wire"
    let label7 := "WS3 fragments: the handler event log contains the expected ping and text events in wire order and no message event before the final fragment"
    let (c3, _, r3) ← clientHandshake port "/ws3/interleave"
    let f3a : Frame := { fin := false, opcode := .text, payload := "he".toUTF8 }
    let f3b : Frame := { fin := true, opcode := .ping, payload := "p".toUTF8 }
    let f3c : Frame := { fin := true, opcode := .continuation, payload := "llo".toUTF8 }
    clientSendFrame c3 f3a
    clientSendFrame c3 f3b
    let beforeEvents ← liftCheck do
      pingGate.wait
      eventsForKey events "/ws3/interleave"
    clientSendFrame c3 f3c
    let (pongFrame, r3b) ← clientReadFrame c3 r3
    let (textFrame, _) ← clientReadFrame c3 r3b
    let row3 ← liftCheck do
      let afterEvents ← eventsForKey events "/ws3/interleave"
      let pongOk := pongFrame.opcode == .pong && pongFrame.payload == "p".toUTF8
        && pongFrame.fin
      let textOk := textFrame == { fin := true, opcode := .text, payload := "hello".toUTF8 }
      let eventsOk := afterEvents == #[WebSocketEvent.ping "p".toUTF8,
        WebSocketEvent.text "hello"]
      let beforePingOk := beforeEvents == #[WebSocketEvent.ping "p".toUTF8]
      let ok := pongOk && textOk && eventsOk && beforePingOk
      if ok then passRow label3
      else failRow label3 s!"pong={describeFrame pongFrame} text={describeFrame textFrame} before={reprStr beforeEvents} after={reprStr afterEvents}"
    let row7 ← liftCheck do
      let afterEvents ← eventsForKey events "/ws3/interleave"
      let beforeOk := beforeEvents == #[WebSocketEvent.ping "p".toUTF8]
      let afterOk := afterEvents == #[WebSocketEvent.ping "p".toUTF8,
        WebSocketEvent.text "hello"]
      let ok := beforeOk && afterOk
      if ok then passRow label7
      else failRow label7 s!"before={reprStr beforeEvents} after={reprStr afterEvents}"
    LeanIn.Net.Tcp.close c3
    let label4 := "WS3 fragments: an empty final text frame delivers an empty text event and echoes an empty unmasked text frame"
    let (c4, _, r4) ← clientHandshake port "/ws3/emptytext"
    let f4 : Frame := { fin := true, opcode := .text, payload := ByteArray.empty }
    let row4 ← do
      clientSendFrame c4 f4
      let (echo, _) ← clientReadFrame c4 r4
      liftCheck do
        let evs ← eventsForKey events "/ws3/emptytext"
        let ok := echo == { fin := true, opcode := .text, payload := ByteArray.empty }
          && evs == #[WebSocketEvent.text ""]
        if ok then passRow label4
        else failRow label4 s!"echo={describeFrame echo} events={reprStr evs}"
    LeanIn.Net.Tcp.close c4
    let label5 := "WS3 fragments: an empty final binary frame delivers an empty binary event and echoes an empty unmasked binary frame"
    let (c5, _, r5) ← clientHandshake port "/ws3/emptybinary"
    let f5 : Frame := { fin := true, opcode := .binary, payload := ByteArray.empty }
    let row5 ← do
      clientSendFrame c5 f5
      let (echo, _) ← clientReadFrame c5 r5
      liftCheck do
        let evs ← eventsForKey events "/ws3/emptybinary"
        let ok := echo == { fin := true, opcode := .binary, payload := ByteArray.empty }
          && evs == #[WebSocketEvent.binary ByteArray.empty]
        if ok then passRow label5
        else failRow label5 s!"echo={describeFrame echo} events={reprStr evs}"
    LeanIn.Net.Tcp.close c5
    let label6 := "WS3 fragments: a non-final empty text fragment followed by a final continuation \"hi\" delivers \"hi\""
    let (c6, _, r6) ← clientHandshake port "/ws3/emptyfirst"
    let f6a : Frame := { fin := false, opcode := .text, payload := ByteArray.empty }
    let f6b : Frame := { fin := true, opcode := .continuation, payload := "hi".toUTF8 }
    let row6 ← do
      clientSendFrame c6 f6a
      clientSendFrame c6 f6b
      let (echo, _) ← clientReadFrame c6 r6
      liftCheck do
        let evs ← eventsForKey events "/ws3/emptyfirst"
        let ok := echo == { fin := true, opcode := .text, payload := "hi".toUTF8 }
          && evs == #[WebSocketEvent.text "hi"]
        if ok then passRow label6
        else failRow label6 s!"echo={describeFrame echo} events={reprStr evs}"
    LeanIn.Net.Tcp.close c6
    pure (row1 && row2 && row3 && row4 && row5 && row6 && row7)
  match ← withUpgradeRoute 6 handler client with
  | .error error => do
      let _ ← failRow "WS3 loopback: the route and client exchanges complete" (toString error)
      pure false
  | .ok ok => pure ok

/-! ## WS4 ping and pong -/

/-- On the first client ping event, record it and send the given text reply; then return. -/
def pingReplyHandler (events : IO.Ref (Array (String × WebSocketEvent))) (key : String)
    (reply : String) (conn : HttpServerLeanin.WebSocketConnection) :
    LeanIn.Runtime.Pinned Unit := do
  match ← conn.next? with
  | .ok (.ping payload) => do
      pinnedIO (recordKeyEvent events key (.ping payload))
      let _ ← conn.sendText reply
      pure ()
  | .ok event => pinnedIO (recordKeyEvent events key event)
  | .error _ => pure ()

/-- Send one server ping and record the client's pong event, releasing `gate` once observed. -/
def serverPingHandler (events : IO.Ref (Array (String × WebSocketEvent))) (key : String)
    (gate : WsGate) (conn : HttpServerLeanin.WebSocketConnection) :
    LeanIn.Runtime.Pinned Unit := do
  let _ ← conn.sendPing "srv".toUTF8
  match ← conn.next? with
  | .ok event => do
      pinnedIO (recordKeyEvent events key event)
      match event with
      | .pong _ => pinnedIO gate.release
      | _ => pure ()
  | .error _ => pure ()
  pure ()

def checkWS4 : IO Bool := do
  let events ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let outcomes ← IO.mkRef (#[] : Array (String × WebSocketOutcome))
  let pongGate ← WsGate.new
  let handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
    fun _ request => do
      let target := request.head.target
      let config : HttpServerLeanin.WebSocketConfig := {}
      if target == "/ws4/ping" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) config request
          (pingReplyHandler events target "reply")
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws4/ping125" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) config request
          (pingReplyHandler events target "ack")
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws4/serverping" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) config request
          (serverPingHandler events target pongGate)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws4/unsolicited" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) config request
          (eventEchoConnection events target)
          (onOutcome := onOutcomeFor outcomes target)
      else
        pure (.response { status := { code := 404 } })
  let client : Nat → LeanIn.Task.EAsync IO.Error Bool := fun port => do
    let label1 := "WS4 ping: a client ping \"abc\" receives exactly one server pong \"abc\" before the handler's text reply \"reply\""
    let label2 := "WS4 ping: the handler observes the .ping event with payload \"abc\" before it sends its reply"
    let (c1, _, r1) ← clientHandshake port "/ws4/ping"
    let ping1 : Frame := { fin := true, opcode := .ping, payload := "abc".toUTF8 }
    clientSendFrame c1 ping1
    let (frames1, trailing1) ← clientReadFramesToEnd c1 r1
    let row1 ← liftCheck do
      let pongOk := frames1.size >= 2
        && frames1[0]!.opcode == .pong && frames1[0]!.payload == "abc".toUTF8
        && frames1[0]!.fin
        && frames1[1]!.opcode == .text && frames1[1]!.payload == "reply".toUTF8
      let exactlyOne := countOpcode frames1 .pong == 1
        && trailing1.isEmpty
      let ok := pongOk && exactlyOne
      if ok then passRow label1
      else failRow label1 s!"frames={describeFrames frames1} trailing={describeBytes trailing1}"
    let row2 ← liftCheck do
      let evs ← eventsForKey events "/ws4/ping"
      let ok := evs == #[WebSocketEvent.ping "abc".toUTF8]
        && frames1.size >= 2 && frames1[1]!.opcode == .text
      if ok then passRow label2
      else failRow label2 s!"events={reprStr evs}"
    LeanIn.Net.Tcp.close c1
    let label3 := "WS4 ping: a 125-octet client ping payload is answered by exactly one pong with the identical 125-octet payload"
    let (c3, _, r3) ← clientHandshake port "/ws4/ping125"
    let bigPayload := repeatBytes 125 0x61
    let ping3 : Frame := { fin := true, opcode := .ping, payload := bigPayload }
    clientSendFrame c3 ping3
    let (frames3, trailing3) ← clientReadFramesToEnd c3 r3
    let row3 ← liftCheck do
      let pongOk := frames3.size >= 2
        && frames3[0]!.opcode == .pong && frames3[0]!.payload == bigPayload
        && frames3[1]!.opcode == .text && frames3[1]!.payload == "ack".toUTF8
      let exactlyOne := countOpcode frames3 .pong == 1 && trailing3.isEmpty
      let ok := pongOk && exactlyOne
      if ok then passRow label3
      else failRow label3 s!"frames={describeFrames frames3} trailing={describeBytes trailing3}"
    LeanIn.Net.Tcp.close c3
    let label4 := "WS4 pong: a server ping \"srv\" reaches the client as an unmasked ping frame and the client pong \"srv\" is observed as a .pong event"
    let (c4, _, r4) ← clientHandshake port "/ws4/serverping"
    let (pingFrame, r4b) ← clientReadFrame c4 r4
    let pingOk := pingFrame.opcode == .ping && pingFrame.payload == "srv".toUTF8
      && pingFrame.fin
    let pongFrame : Frame := { fin := true, opcode := .pong, payload := "srv".toUTF8 }
    clientSendFrame c4 pongFrame
    let row4 ← do
      let evs ← liftCheck do
        pongGate.wait
        eventsForKey events "/ws4/serverping"
      liftCheck do
        let ok := pingOk && evs == #[WebSocketEvent.pong "srv".toUTF8]
        if ok then passRow label4
        else failRow label4 s!"ping={describeFrame pingFrame} events={reprStr evs}"
    let _ := r4b
    LeanIn.Net.Tcp.close c4
    let label5 := "WS4 pong: an unsolicited client pong \"u\" is observed as a .pong event without closing and a following text message round-trips"
    let (c5, _, r5) ← clientHandshake port "/ws4/unsolicited"
    let pong5 : Frame := { fin := true, opcode := .pong, payload := "u".toUTF8 }
    let text5 : Frame := { fin := true, opcode := .text, payload := "after-u".toUTF8 }
    let row5 ← do
      clientSendFrame c5 pong5
      clientSendFrame c5 text5
      let (echo, _) ← clientReadFrame c5 r5
      liftCheck do
        let evs ← eventsForKey events "/ws4/unsolicited"
        let ok := echo == text5
          && evs == #[WebSocketEvent.pong "u".toUTF8, WebSocketEvent.text "after-u"]
        if ok then passRow label5
        else failRow label5 s!"echo={describeFrame echo} events={reprStr evs}"
    LeanIn.Net.Tcp.close c5
    pure (row1 && row2 && row3 && row4 && row5)
  match ← withUpgradeRoute 4 handler client with
  | .error error => do
      let _ ← failRow "WS4 loopback: the route and client exchanges complete" (toString error)
      pure false
  | .ok ok => pure ok

/-! ## WS5 close handshake -/

/-- Record one keyed send/close result. -/
def recordKeySendResult
    (results : IO.Ref (Array (String × Except WebSocketSendFailure Unit))) (key : String)
    (result : Except WebSocketSendFailure Unit) : IO Unit :=
  results.modify fun arr => arr.push (key, result)

/-- The recorded send/close result for one key. -/
def sendResultForKey
    (results : IO.Ref (Array (String × Except WebSocketSendFailure Unit))) (key : String) :
    IO (Option (Except WebSocketSendFailure Unit)) := do
  let arr ← results.get
  match (arr.filter fun pair => pair.1 == key).toList with
  | [] => pure none
  | pairs => pure ((pairs.reverse.head?).map fun pair => pair.2)

/-- Whether a recorded send or close result is the `.ok ()` success. -/
def sendResultSucceeded : Option (Except WebSocketSendFailure Unit) → Bool
  | some (.ok ()) => true
  | _ => false

/-- Whether a recorded send or close result is the given `.error` failure. -/
def sendResultFailedWith (result : Option (Except WebSocketSendFailure Unit))
    (failure : WebSocketSendFailure) : Bool :=
  match result with
  | some (.error actual) => actual == failure
  | _ => false

/-- Record one keyed boolean observation. -/
def recordKeyBool (results : IO.Ref (Array (String × Bool))) (key : String)
    (value : Bool) : IO Unit :=
  results.modify fun arr => arr.push (key, value)

/-- The recorded boolean for one key. -/
def boolForKey (results : IO.Ref (Array (String × Bool))) (key : String) :
    IO (Option Bool) := do
  let arr ← results.get
  match (arr.filter fun pair => pair.1 == key).toList with
  | [] => pure none
  | pairs => pure ((pairs.reverse.head?).map fun pair => pair.2)

/-- Commit a server close and record its result, then return. -/
def serverCloseHandler
    (results : IO.Ref (Array (String × Except WebSocketSendFailure Unit))) (key : String)
    (code : Option Nat) (reason : String) (conn : HttpServerLeanin.WebSocketConnection) :
    LeanIn.Runtime.Pinned Unit := do
  let result ← conn.close code reason
  pinnedIO (recordKeySendResult results key result)
  pure ()

/-- Observe one next? event, commit a server close, then attempt one send after close. -/
def postCloseHandler (events : IO.Ref (Array (String × WebSocketEvent)))
    (results : IO.Ref (Array (String × Except WebSocketSendFailure Unit))) (key : String)
    (conn : HttpServerLeanin.WebSocketConnection) : LeanIn.Runtime.Pinned Unit := do
  let _listener ← LeanIn.Runtime.Pinned.spawn (show LeanIn.Runtime.Pinned Unit from do
    match ← conn.next? with
    | .ok event => pinnedIO (recordKeyEvent events key event)
    | .error _ => pure ())
  let closeResult ← conn.close (some 1000) "bye"
  pinnedIO (recordKeySendResult results (key ++ ":close") closeResult)
  let sendResult ← conn.sendText "after"
  pinnedIO (recordKeySendResult results (key ++ ":send") sendResult)
  pure ()

/-- Observe a peer close once, then observe the next? failure and the closed report. -/
def peerCloseHandler (events : IO.Ref (Array (String × WebSocketEvent)))
    (failures : IO.Ref (Array (String × WebSocketFailure)))
    (closedResults : IO.Ref (Array (String × Bool))) (key : String)
    (conn : HttpServerLeanin.WebSocketConnection) : LeanIn.Runtime.Pinned Unit := do
  match ← conn.next? with
  | .ok event => pinnedIO (recordKeyEvent events key event)
  | .error failure => pinnedIO (recordKeyFailure failures key failure)
  match ← conn.next? with
  | .ok event => pinnedIO (recordKeyEvent events key event)
  | .error failure => pinnedIO (recordKeyFailure failures (key ++ ":second") failure)
  let closed ← conn.isClosed?
  pinnedIO (recordKeyBool closedResults key closed)
  pure ()

def checkWS5 : IO Bool := do
  let events ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let outcomes ← IO.mkRef (#[] : Array (String × WebSocketOutcome))
  let failures ← IO.mkRef (#[] : Array (String × WebSocketFailure))
  let sendResults ← IO.mkRef (#[] : Array (String × Except WebSocketSendFailure Unit))
  let boolResults ← IO.mkRef (#[] : Array (String × Bool))
  let defaultConfig : HttpServerLeanin.WebSocketConfig := {}
  let noReplyConfig : HttpServerLeanin.WebSocketConfig := { closeReplyOnPeerClose := false }
  let handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
    fun _ request => do
      let target := request.head.target
      if target == "/ws5/serverclose" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (serverCloseHandler sendResults target (some 1000) "bye")
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws5/postclose" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (postCloseHandler events sendResults target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws5/control" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (eventEchoConnection events target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws5/peerclose" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (peerCloseHandler events failures boolResults target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws5/repeatclose" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (peerCloseHandler events failures boolResults target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws5/noreply" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) noReplyConfig request
          (eventEchoConnection events target)
          (onOutcome := onOutcomeFor outcomes target)
      else
        pure (.response { status := { code := 404 } })
  let client : Nat → LeanIn.Task.EAsync IO.Error Bool := fun port => do
    let labelA := "WS5 close: a server close 1000 \"bye\" reaches the client as one unmasked close frame with code 1000 and reason \"bye\""
    let labelB := "WS5 close: the client echo completes close with .ok and yields outcome .closed with close info code 1000 and reason \"bye\""
    let (cA, _, rA) ← clientHandshake port "/ws5/serverclose"
    let (closeAY, _) ← clientReadFrame cA rA
    let closeInfoA := Http.WebSocket.closeInfo closeAY
    clientSendClose cA (some 1000) "bye"
    let (extraA, trailingA) ← clientReadFramesToEnd cA ByteArray.empty
    let rowA ← liftCheck do
      let infoOk := match closeInfoA with
        | .ok info => info == { code := some 1000, reason := "bye" }
        | .error _ => false
      let ok := closeAY.opcode == .close && closeAY.fin && infoOk
        && extraA.isEmpty && trailingA.isEmpty
      if ok then passRow labelA
      else failRow labelA s!"close={describeFrame closeAY} info={reprStr closeInfoA} extra={describeFrames extraA} trailing={describeBytes trailingA}"
    let rowB ← liftCheck do
      let result ← sendResultForKey sendResults "/ws5/serverclose"
      let outcome ← outcomeForKey outcomes "/ws5/serverclose"
      let expectedInfo : CloseInfo := { code := some 1000, reason := "bye" }
      let ok := sendResultSucceeded result
        && outcome == some (.closed (some expectedInfo))
      if ok then passRow labelB
      else failRow labelB s!"result={reprStr result} outcome={describeOutcome? outcome}"
    LeanIn.Net.Tcp.close cA
    let labelC := "WS5 close: a client text frame sent after the server close frame is not delivered to the handler"
    let labelG := "WS5 close: post-close peer data is not delivered and a post-close send returns .error .closed with no frame after the close frame"
    let (cC, _, rC) ← clientHandshake port "/ws5/postclose"
    let (closeCY, _) ← clientReadFrame cC rC
    let lateFrame : Frame := { fin := true, opcode := .text, payload := "late".toUTF8 }
    clientSendFrame cC lateFrame
    clientSendClose cC (some 1000) "bye"
    let (extraC, trailingC) ← clientReadFramesToEnd cC ByteArray.empty
    let rowC ← liftCheck do
      let evs ← eventsForKey events "/ws5/postclose"
      let closeOk := closeCY.opcode == .close && closeCY.fin
      let ok := closeOk && evs.isEmpty
      if ok then passRow labelC
      else failRow labelC s!"close={describeFrame closeCY} events={reprStr evs}"
    let rowG ← liftCheck do
      let sendResult ← sendResultForKey sendResults "/ws5/postclose:send"
      let closedSendOk := match sendResult with
        | some (.error .closed) => true
        | _ => false
      let ok := closedSendOk && extraC.isEmpty && trailingC.isEmpty
      if ok then passRow labelG
      else failRow labelG s!"sendResult={reprStr sendResult} extra={describeFrames extraC} trailing={describeBytes trailingC}"
    LeanIn.Net.Tcp.close cC
    let (cCtl, _, rCtl) ← clientHandshake port "/ws5/control"
    clientSendFrame cCtl lateFrame
    let (echoCtl, _) ← clientReadFrame cCtl rCtl
    let controlOk ← liftCheck do
      let evs ← eventsForKey events "/ws5/control"
      pure (echoCtl == lateFrame && evs == #[WebSocketEvent.text "late"])
    LeanIn.Net.Tcp.close cCtl
    let labelD := "WS5 close: a client-initiated close 1001 \"away\" is observed once as a .close event and echoed exactly once with the matching close payload"
    let labelE := "WS5 close: the peer-initiated close yields outcome .peerClosed with code 1001 and reason \"away\""
    let labelI := "WS5 close: next? after the peer close returns a typed failure and the connection reports closed"
    let (cD, _, rD) ← clientHandshake port "/ws5/peerclose"
    let peerPayload : ByteArray := match Http.WebSocket.closeFrame (some 1001) "away" with
      | .ok frame => frame.payload
      | .error _ => ByteArray.empty
    clientSendClose cD (some 1001) "away"
    let (framesD, trailingD) ← clientReadFramesToEnd cD rD
    let expectedEcho : Frame :=
      { fin := true, opcode := .close, payload := peerPayload }
    let infoD : CloseInfo := { code := some 1001, reason := "away" }
    let rowD ← liftCheck do
      let evs ← eventsForKey events "/ws5/peerclose"
      let framesOk := framesD.size == 1 && framesD[0]! == expectedEcho
        && trailingD.isEmpty
      let evOk := evs == #[WebSocketEvent.close infoD]
      let ok := framesOk && evOk
      if ok then passRow labelD
      else failRow labelD s!"frames={describeFrames framesD} trailing={describeBytes trailingD} events={reprStr evs}"
    let rowE ← liftCheck do
      let outcome ← outcomeForKey outcomes "/ws5/peerclose"
      let ok := outcome == some (.peerClosed infoD)
      if ok then passRow labelE
      else failRow labelE s!"outcome={describeOutcome? outcome}"
    let rowI ← liftCheck do
      let second ← failureForKey failures "/ws5/peerclose:second"
      let closed ← boolForKey boolResults "/ws5/peerclose"
      let failureOk := match second with
        | some (.transport _) => true
        | _ => false
      let ok := failureOk && closed == some true
      if ok then passRow labelI
      else failRow labelI s!"second={reprStr second} closed={reprStr closed}"
    LeanIn.Net.Tcp.close cD
    let labelF := "WS5 close: a repeated client close after the first is ignored and writes no second close frame"
    let (cF, _, rF) ← clientHandshake port "/ws5/repeatclose"
    let firstCloseBytes ← match encodeMaskedClose (some 1001) "away" with
      | .ok bytes => pure bytes
      | .error detail => throw (IO.userError detail)
    let secondCloseBytes ← match encodeMaskedClose (some 1001) "again" with
      | .ok bytes => pure bytes
      | .error detail => throw (IO.userError detail)
    LeanIn.Net.Tcp.send cF (firstCloseBytes ++ secondCloseBytes)
    let (framesF, trailingF) ← clientReadFramesToEnd cF rF
    let rowF ← liftCheck do
      let evs ← eventsForKey events "/ws5/repeatclose"
      let closeEvents := evs.foldl (fun n ev => match ev with
        | .close _ => n + 1
        | _ => n) 0
      let closeFrames := countOpcode framesF .close
      let payloadOk := framesF.size == 1 && framesF[0]!.payload == peerPayload
      let ok := closeFrames == 1 && closeEvents == 1 && payloadOk
        && trailingF.isEmpty
      if ok then passRow labelF
      else failRow labelF s!"closeFrames={closeFrames} closeEvents={closeEvents} frames={describeFrames framesF} trailing={describeBytes trailingF} events={reprStr evs}"
    LeanIn.Net.Tcp.close cF
    let labelH := "WS5 close: with closeReplyOnPeerClose false a peer close is observed and no close echo frame is written"
    let (cH, _, rH) ← clientHandshake port "/ws5/noreply"
    clientSendClose cH (some 1001) "away"
    let (framesH, trailingH) ← clientReadFramesToEnd cH rH
    let rowH ← liftCheck do
      let evs ← eventsForKey events "/ws5/noreply"
      let ok := framesH.isEmpty && trailingH.isEmpty
        && evs == #[WebSocketEvent.close infoD]
      if ok then passRow labelH
      else failRow labelH s!"frames={describeFrames framesH} trailing={describeBytes trailingH} events={reprStr evs}"
    LeanIn.Net.Tcp.close cH
    pure (rowA && rowB && rowC && rowG && controlOk && rowD && rowE && rowI && rowF && rowH)
  match ← withUpgradeRoute 6 handler client with
  | .error error => do
      let _ ← failRow "WS5 loopback: the route and client exchanges complete" (toString error)
      pure false
  | .ok ok => pure ok

/-! ## WS6 invalid frames, UTF-8 and close validation -/

def serverTextWire (payload : String) : ByteArray :=
  match Http.WebSocket.encodeServer
      { fin := true, opcode := .text, payload := payload.toUTF8 } with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

structure Ws6Case where
  index : Nat
  label : String
  wire : ByteArray
  code : Nat
  failure : WebSocketFailure
  anyProtocol : Bool

def ws6Cases : Array Ws6Case := #[
  { index := 0
    label := "WS6 invalid: an unmasked client text frame closes with 1002, outcome .protocolError 1002 (.frame unmaskedFrame) and delivers no message"
    wire := serverTextWire "x"
    code := 1002
    failure := .frame .unmaskedFrame
    anyProtocol := false },
  { index := 1
    label := "WS6 invalid: a client frame with RSV bits 0x70 closes with 1002, outcome .protocolError 1002 (.frame reservedBits 0x70) and delivers no message"
    wire := rawBytes [0xF1, 0x80, 0x00, 0x00, 0x00, 0x00]
    code := 1002
    failure := .frame (.reservedBits 0x70)
    anyProtocol := false },
  { index := 2
    label := "WS6 invalid: a reserved opcode 0x3 closes with 1002, outcome .protocolError 1002 (.frame reservedOpcode 3) and delivers no message"
    wire := rawBytes [0x83, 0x80, 0x00, 0x00, 0x00, 0x00]
    code := 1002
    failure := .frame (.reservedOpcode 3)
    anyProtocol := false },
  { index := 3
    label := "WS6 invalid: a non-canonical 16-bit length closes with 1002, outcome .protocolError 1002 (.frame nonCanonicalLength extended16 100) and delivers no message"
    wire := rawBytes [0x81, 0xFE, 0x00, 0x64]
    code := 1002
    failure := .frame (.nonCanonicalLength .extended16 100)
    anyProtocol := false },
  { index := 4
    label := "WS6 invalid: a fragmented ping control frame closes with 1002, outcome .protocolError 1002 (.frame fragmentedControl ping) and delivers no message"
    wire := rawBytes [0x09, 0x80, 0x11, 0x22, 0x33, 0x44]
    code := 1002
    failure := .frame (.fragmentedControl .ping)
    anyProtocol := false },
  { index := 5
    label := "WS6 invalid: a ping control frame with the 16-bit length form closes with 1002, outcome .protocolError 1002 (.frame controlLengthForm ping) and delivers no message"
    wire := rawBytes [0x89, 0xFE]
    code := 1002
    failure := .frame (.controlLengthForm .ping)
    anyProtocol := false },
  { index := 6
    label := "WS6 invalid: a text frame with invalid UTF-8 closes with 1007, outcome .protocolError 1007 (.protocol _) and delivers no message"
    wire := maskedWire { fin := true, opcode := .text, payload := rawBytes [0xC3, 0x28] }
    code := 1007
    failure := .protocol ""
    anyProtocol := true },
  { index := 7
    label := "WS6 invalid: a continuation frame with no fragmented start closes with 1002, outcome .protocolError 1002 (.protocol _) and delivers no message"
    wire := maskedWire { fin := true, opcode := .continuation, payload := "x".toUTF8 }
    code := 1002
    failure := .protocol ""
    anyProtocol := true },
  { index := 8
    label := "WS6 invalid: a new text frame during fragmentation closes with 1002, outcome .protocolError 1002 (.protocol _) and delivers no message"
    wire := maskedWire { fin := false, opcode := .text, payload := "a".toUTF8 }
      ++ maskedWire { fin := true, opcode := .text, payload := "b".toUTF8 }
    code := 1002
    failure := .protocol ""
    anyProtocol := true },
  { index := 9
    label := "WS6 invalid: a close frame with status code 1005 closes with 1002, outcome .protocolError 1002 (.frame invalidCloseCode 1005) and delivers no message"
    wire := rawBytes [0x88, 0x82, 0x00, 0x00, 0x00, 0x00, 0x03, 0xED]
    code := 1002
    failure := .frame (.invalidCloseCode 1005)
    anyProtocol := false },
  { index := 10
    label := "WS6 invalid: a close frame with a non-UTF-8 2-octet reason closes with 1007, outcome .protocolError 1007 (.frame invalidCloseReason 2) and delivers no message"
    wire := rawBytes [0x88, 0x84, 0x00, 0x00, 0x00, 0x00, 0x03, 0xE8, 0xFF, 0xFE]
    code := 1007
    failure := .frame (.invalidCloseReason 2)
    anyProtocol := false },
  { index := 11
    label := "WS6 invalid: a close frame with a 1-octet payload closes with 1002, outcome .protocolError 1002 (.frame closePayloadTooShort 1) and delivers no message"
    wire := rawBytes [0x88, 0x81, 0x00, 0x00, 0x00, 0x00, 0x03]
    code := 1002
    failure := .frame (.closePayloadTooShort 1)
    anyProtocol := false }
]

def failureMatches (expected actual : WebSocketFailure) (anyProtocol : Bool) : Bool :=
  if anyProtocol then
    match actual with
    | .protocol _ => true
    | _ => false
  else expected == actual

def checkWS6 : IO Bool := do
  let events ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let controlEvents ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let outcomes ← IO.mkRef (#[] : Array (String × WebSocketOutcome))
  let failures ← IO.mkRef (#[] : Array (String × WebSocketFailure))
  let invalidKeys : Array String := ws6Cases.map fun c => s!"/ws6/invalid/{c.index}"
  let mut gatesArr : Array WsGate := #[]
  for _ in [0:ws6Cases.size] do
    gatesArr := gatesArr.push (← WsGate.new)
  let handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
    fun _ request => do
      let target := request.head.target
      let config : HttpServerLeanin.WebSocketConfig := {}
      if target.startsWith "/ws6/invalid/" then
        let gate? : Option WsGate :=
          match invalidKeys.findIdx? (fun key => key == target) with
          | some index => gatesArr[index]?
          | none => none
        HttpServerLeanin.webSocketUpgrade (cap := 256) config request
          (fun conn => do
            match ← conn.next? with
            | .ok event => pinnedIO do
                recordKeyEvent events target event
                match gate? with
                | some gate => gate.release
                | none => pure ()
            | .error failure => pinnedIO do
                recordKeyFailure failures target failure
                match gate? with
                | some gate => gate.release
                | none => pure ())
          (onOutcome := onOutcomeFor outcomes target none gate?)
      else if target.startsWith "/ws6/control/" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) config request
          (fun conn => do
            match ← conn.next? with
            | .ok event => do
                pinnedIO (recordKeyEvent controlEvents target event)
                match event with
                | .text value => do
                    let _ ← conn.sendText value
                    pure ()
                | .binary payload => do
                    let _ ← conn.sendBinary payload
                    pure ()
                | _ => pure ()
            | .error failure => pinnedIO (recordKeyFailure failures (target ++ ":control") failure))
          (onOutcome := onOutcomeFor outcomes target)
      else
        pure (.response { status := { code := 404 } })
  let client : Nat → LeanIn.Task.EAsync IO.Error Bool := fun port => do
    let mut allOk := true
    for c in ws6Cases do
      let invKey := s!"/ws6/invalid/{c.index}"
      let ctlKey := s!"/ws6/control/{c.index}"
      let (cInv, headInv, restInv) ← clientHandshake port invKey
      LeanIn.Net.Tcp.send cInv c.wire
      let (framesInv, trailingInv) ← clientReadFramesToEnd cInv restInv
      let (cCtl, headCtl, restCtl) ← clientHandshake port ctlKey
      let ctrlFrame : Frame := { fin := true, opcode := .text, payload := "control".toUTF8 }
      clientSendFrame cCtl ctrlFrame
      let (echoCtl, _) ← clientReadFrame cCtl restCtl
      let (invOk, invDetail) ← liftCheck do
        match gatesArr[c.index]? with
        | some gate => gate.wait
        | none => pure ()
        let evs ← eventsForKey events invKey
        let outcome ← outcomeForKey outcomes invKey
        let nextFailure ← failureForKey failures invKey
        let framesOk := framesInv.size == 1 && framesInv[0]!.opcode == .close
          && framesInv[0]!.fin && trailingInv.isEmpty
        let wireCodeOk := match framesInv[0]? with
          | some closeFrame =>
              match Http.WebSocket.closeInfo closeFrame with
              | .ok info => info.code == some c.code
              | .error _ => false
          | none => false
        let outcomeOk := outcomeIsProtocolError outcome c.code c.failure c.anyProtocol
        let failureCloseCodeOk := match outcome with
          | some (.protocolError actualCode actualFailure) =>
              (sessionFailureForCloseCode actualFailure).closeCode == some actualCode
                && actualCode == c.code
          | _ => false
        let nextOk := match nextFailure with
          | some actual => failureMatches c.failure actual c.anyProtocol
          | none => false
        let headOk := headInv.status.code == 101
        let ok := headOk && framesOk && wireCodeOk && outcomeOk
          && failureCloseCodeOk && nextOk && evs.isEmpty
        let detail := s!"head={headInv.status.code} frames={describeFrames framesInv} trailing={describeBytes trailingInv} outcome={describeOutcome? outcome} next={reprStr nextFailure} events={reprStr evs}"
        pure (ok, detail)
      let ctlOk ← liftCheck do
        let evs ← eventsForKey controlEvents ctlKey
        let ok := headCtl.status.code == 101 && echoCtl == ctrlFrame
          && evs == #[WebSocketEvent.text "control"]
        pure ok
      let row ← liftCheck do
        if invOk && ctlOk then passRow c.label
        else failRow c.label s!"invalidOk={invOk} controlOk={ctlOk} {invDetail}"
      allOk := row && allOk
      LeanIn.Net.Tcp.close cInv
      LeanIn.Net.Tcp.close cCtl
    pure allOk
  match ← withUpgradeRoute 24 handler client with
  | .error error => do
      let _ ← failRow "WS6 loopback: the route and client exchanges complete" (toString error)
      pure false
  | .ok ok => pure ok

/-! ## WS7 configured bounds -/

/-- Observe the first next? result, recording an event or a typed failure. -/
def recordFirstNext (events : IO.Ref (Array (String × WebSocketEvent)))
    (failures : IO.Ref (Array (String × WebSocketFailure))) (key : String)
    (conn : HttpServerLeanin.WebSocketConnection) : LeanIn.Runtime.Pinned Unit := do
  match ← conn.next? with
  | .ok event => pinnedIO (recordKeyEvent events key event)
  | .error failure => pinnedIO (recordKeyFailure failures key failure)

/-- Run one over-bound row: send the bytes, read the server close, and assert the typed bound
outcome, close code, and empty handler event log. -/
def runBoundRefusal (label : String) (port : Nat) (target : String) (wire : ByteArray)
    (outcomes : IO.Ref (Array (String × WebSocketOutcome)))
    (events : IO.Ref (Array (String × WebSocketEvent)))
    (expectedFailure : WebSocketFailure) (closeCode : Nat) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let (client, head, rest) ← clientHandshake port target
  LeanIn.Net.Tcp.send client wire
  let (frames, trailing) ← clientReadFramesToEnd client rest
  let row ← liftCheck do
    let evs ← eventsForKey events target
    let outcome ← outcomeForKey outcomes target
    let wireOk := frames.size == 1 && frames[0]!.opcode == .close
      && frames[0]!.fin && trailing.isEmpty
    let codeOk := match frames[0]? with
      | some closeFrame =>
          match Http.WebSocket.closeInfo closeFrame with
          | .ok info => info.code == some closeCode
          | .error _ => false
      | none => false
    let ok := head.status.code == 101 && wireOk && codeOk
      && outcome == some (.limitExceeded expectedFailure) && evs.isEmpty
    let _ ← (if ok then passRow label
      else failRow label
        s!"head={head.status.code} frames={describeFrames frames} trailing={describeBytes trailing} outcome={describeOutcome? outcome} events={reprStr evs}")
    pure ok
  LeanIn.Net.Tcp.close client
  pure row

/-- Run one accepted-message row: send the bytes, read one echoed frame, and assert both the
echo and the handler's event log. -/
def runEchoRow (label : String) (port : Nat) (target : String) (wire : ByteArray)
    (expectedFrame : Frame) (expectedEvents : Array WebSocketEvent)
    (events : IO.Ref (Array (String × WebSocketEvent))) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let (client, head, rest) ← clientHandshake port target
  LeanIn.Net.Tcp.send client wire
  let (frame, _) ← clientReadFrame client rest
  let row ← liftCheck do
    let evs ← eventsForKey events target
    let ok := head.status.code == 101 && frame == expectedFrame
      && evs == expectedEvents
    let _ ← (if ok then passRow label
      else failRow label
        s!"head={head.status.code} frame={describeFrame frame} events={reprStr evs}")
    pure ok
  LeanIn.Net.Tcp.close client
  pure row

/-- Run one batch row: send three text messages and assert the parsed wire order and close. -/
def runBatchRow (label : String) (port : Nat) (target : String)
    (expected : Array String) : LeanIn.Task.EAsync IO.Error Bool := do
  let (client, head, rest) ← clientHandshake port target
  let (frames, trailing) ← clientReadFramesToEnd client rest
  let row ← liftCheck do
    let textFrames := frames.filter fun frame => frame.opcode == .text
    let payloads := textFrames.map fun frame =>
      match String.fromUTF8? frame.payload with
      | some text => text
      | none => ""
    let expectedArr := expected
    let orderOk := payloads == expectedArr
      && textFrames.size == expected.size
    let closeOk := frames.size == expected.size + 1
      && frames[expected.size]!.opcode == .close
    let ok := head.status.code == 101 && orderOk && closeOk && trailing.isEmpty
    let _ ← (if ok then passRow label
      else failRow label
        s!"head={head.status.code} frames={describeFrames frames} payloads={reprStr payloads} trailing={describeBytes trailing}")
    pure ok
  LeanIn.Net.Tcp.close client
  pure row

def checkWS7 : IO Bool := do
  let events ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let outcomes ← IO.mkRef (#[] : Array (String × WebSocketOutcome))
  let failures ← IO.mkRef (#[] : Array (String × WebSocketFailure))
  let sendResults ← IO.mkRef (#[] : Array (String × Except WebSocketSendFailure Unit))
  let overMsgConfig : HttpServerLeanin.WebSocketConfig :=
    { bounds := { maxMessageBytes := 5 } }
  let underMsgConfig : HttpServerLeanin.WebSocketConfig :=
    { bounds := { maxMessageBytes := 10 } }
  let overFragConfig : HttpServerLeanin.WebSocketConfig :=
    { bounds := { maxMessageFragments := 2 } }
  let underFragConfig : HttpServerLeanin.WebSocketConfig :=
    { bounds := { maxMessageFragments := 3 } }
  let overPendingConfig : HttpServerLeanin.WebSocketConfig := { maxPendingBytes := 3 }
  let overCompletePendingConfig : HttpServerLeanin.WebSocketConfig := { maxPendingBytes := 5 }
  let underPendingConfig : HttpServerLeanin.WebSocketConfig := { maxPendingBytes := 11 }
  let queueConfig : HttpServerLeanin.WebSocketConfig :=
    { sendQueue := { maxQueuedBytes := 4 } }
  let batchMsgConfig : HttpServerLeanin.WebSocketConfig :=
    { sendQueue := { maxBatchMessages := 1 } }
  let batchBytesConfig : HttpServerLeanin.WebSocketConfig :=
    { sendQueue := { maxBatchBytes := 1 } }
  let handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
    fun _ request => do
      let target := request.head.target
      if target == "/ws7/overmsg" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) overMsgConfig request
          (recordFirstNext events failures target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws7/overfrag" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) overFragConfig request
          (recordFirstNext events failures target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws7/overpending" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) overPendingConfig request
          (recordFirstNext events failures target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws7/overcompletepending" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) overCompletePendingConfig request
          (recordFirstNext events failures target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws7/under10" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) underMsgConfig request
          (eventEchoConnection events target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws7/underfrag" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) underFragConfig request
          (eventEchoConnection events target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws7/underpending" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) underPendingConfig request
          (eventEchoConnection events target)
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws7/queue" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) queueConfig request
          (fun conn => do
            let over ← conn.sendText "hello"
            pinnedIO (recordKeySendResult sendResults "queue:over" over)
            let atResult ← conn.sendText "abcd"
            pinnedIO (recordKeySendResult sendResults "queue:at" atResult)
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws7/batchmsg" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) batchMsgConfig request
          (fun conn => do
            let _ ← conn.sendText "m1"
            let _ ← conn.sendText "m2"
            let _ ← conn.sendText "m3"
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws7/batchbytes" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) batchBytesConfig request
          (fun conn => do
            let _ ← conn.sendText "m1"
            let _ ← conn.sendText "m2"
            let _ ← conn.sendText "m3"
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else
        pure (.response { status := { code := 404 } })
  let client : Nat → LeanIn.Task.EAsync IO.Error Bool := fun port => do
    let overMsgFrame : Frame :=
      { fin := true, opcode := .text, payload := (repeatAscii 10).toUTF8 }
    let row1 ← runBoundRefusal
      "WS7 bounds: a masked text header announcing 10 octets over maxMessageBytes 5 is refused with close 1009 and outcome .limitExceeded (.messageLimit 5) before any payload octet is sent"
      port "/ws7/overmsg" (headerPrefix overMsgFrame 6) outcomes events
      (.messageLimit 5) 1009
    let tenText := repeatAscii 10
    let frame10 : Frame := { fin := true, opcode := .text, payload := tenText.toUTF8 }
    let row2 ← runEchoRow
      "WS7 bounds: the same 10-octet text message under maxMessageBytes 10 is delivered and echoed"
      port "/ws7/under10" (maskedWire frame10) frame10 #[WebSocketEvent.text tenText]
      events
    let fragA : Frame := { fin := false, opcode := .text, payload := "a".toUTF8 }
    let fragB : Frame := { fin := false, opcode := .continuation, payload := "b".toUTF8 }
    let fragC : Frame := { fin := true, opcode := .continuation, payload := "c".toUTF8 }
    let row3 ← runBoundRefusal
      "WS7 bounds: a 3-frame fragmented text message over maxMessageFragments 2 closes 1009 with outcome .limitExceeded (.fragmentLimit 2) and delivers no message"
      port "/ws7/overfrag"
      (maskedWire fragA ++ maskedWire fragB ++ maskedWire fragC)
      outcomes events (.fragmentLimit 2) 1009
    let echoFrag : Frame := { fin := true, opcode := .text, payload := "abc".toUTF8 }
    let row4 ← runEchoRow
      "WS7 bounds: a 3-frame fragmented text message under maxMessageFragments 3 delivers the joined text"
      port "/ws7/underfrag"
      (maskedWire fragA ++ maskedWire fragB ++ maskedWire fragC)
      echoFrag #[WebSocketEvent.text "abc"] events
    let pendingFrame : Frame :=
      { fin := true, opcode := .text, payload := "hello".toUTF8 }
    let pendingWire := maskedWire pendingFrame
    let row5 ← runBoundRefusal
      "WS7 bounds: a 5-octet partial masked header over maxPendingBytes 3 closes 1009 with outcome .limitExceeded (.bufferLimit 3)"
      port "/ws7/overpending" (pendingWire.extract 0 5)
      outcomes events (.bufferLimit 3) 1009
    let row6 ← runBoundRefusal
      "WS7 bounds: a complete 11-octet masked text frame with a 5-octet payload over maxPendingBytes 5 closes 1009 with outcome .limitExceeded (.bufferLimit 5) and delivers no message"
      port "/ws7/overcompletepending" pendingWire
      outcomes events (.bufferLimit 5) 1009
    let row6b ← runEchoRow
      "WS7 bounds: the same complete 11-octet masked text frame at maxPendingBytes 11 is delivered and echoed"
      port "/ws7/underpending" pendingWire
      { fin := true, opcode := .text, payload := "hello".toUTF8 }
      #[WebSocketEvent.text "hello"] events
    let (cQueue, headQueue, restQueue) ← clientHandshake port "/ws7/queue"
    let (framesQueue, trailingQueue) ← clientReadFramesToEnd cQueue restQueue
    let row7 ← liftCheck do
      let over ← sendResultForKey sendResults "queue:over"
      let atResult ← sendResultForKey sendResults "queue:at"
      let overOk := sendResultFailedWith over (.messageTooLarge 4)
      let atOk := sendResultSucceeded atResult
      let frameOk := framesQueue.size == 2
        && framesQueue[0]! == { fin := true, opcode := .text, payload := "abcd".toUTF8 }
        && framesQueue[1]!.opcode == .close
        && trailingQueue.isEmpty
      let ok := headQueue.status.code == 101 && overOk && frameOk
      let _ ← (if ok then
        passRow "WS7 bounds: a single text message over maxQueuedBytes returns .messageTooLarge with the bound and writes no frame"
      else
        failRow "WS7 bounds: a single text message over maxQueuedBytes returns .messageTooLarge with the bound and writes no frame"
          s!"over={reprStr over} frames={describeFrames framesQueue} trailing={describeBytes trailingQueue}")
      pure ok
    let row8 ← liftCheck do
      let over ← sendResultForKey sendResults "queue:over"
      let atResult ← sendResultForKey sendResults "queue:at"
      let frameOk := framesQueue.size == 2
        && framesQueue[0]! == { fin := true, opcode := .text, payload := "abcd".toUTF8 }
        && framesQueue[1]!.opcode == .close
      let ok := sendResultFailedWith over (.messageTooLarge 4)
        && sendResultSucceeded atResult && frameOk
      let _ ← (if ok then
        passRow "WS7 bounds: a text message at maxQueuedBytes is accepted and written"
      else
        failRow "WS7 bounds: a text message at maxQueuedBytes is accepted and written"
          s!"over={reprStr over} at={reprStr atResult} frames={describeFrames framesQueue}")
      pure ok
    LeanIn.Net.Tcp.close cQueue
    let row9 ← runBatchRow
      "WS7 bounds: maxBatchMessages 1 still writes every admitted message once in order"
      port "/ws7/batchmsg" #["m1", "m2", "m3"]
    let row10 ← runBatchRow
      "WS7 bounds: maxBatchBytes 1 still writes every admitted message once in order"
      port "/ws7/batchbytes" #["m1", "m2", "m3"]
    pure (row1 && row2 && row3 && row4 && row5 && row6 && row6b && row7 && row8 && row9 && row10)
  match ← withUpgradeRoute 10 handler client with
  | .error error => do
      let _ ← failRow "WS7 loopback: the route and client exchanges complete" (toString error)
      pure false
  | .ok ok => pure ok

/-! ## WS8 ordered writes and backpressure -/

/-- Send the given messages sequentially, awaiting each send. -/
def sendSequenceHandler (messages : Array String)
    (conn : HttpServerLeanin.WebSocketConnection) : LeanIn.Runtime.Pinned Unit := do
  for message in messages do
    let _ ← conn.sendText message
    pure ()

/-- Spawn five independent text sends, each recording its result keyed by its payload,
then await every child. -/
def spawnFiveSendsHandler
    (results : IO.Ref (Array (String × Except WebSocketSendFailure Unit)))
    (key : String) (conn : HttpServerLeanin.WebSocketConnection) :
    LeanIn.Runtime.Pinned Unit := do
  let mut tasks : Array (LeanIn.Runtime.PinnedTask Unit) := #[]
  for index in [0:5] do
    let payload := s!"spawn-{index}"
    let task ← LeanIn.Runtime.Pinned.spawn (show LeanIn.Runtime.Pinned Unit from do
      let result ← conn.sendText payload
      pinnedIO (recordKeySendResult results s!"{key}:{payload}" result))
    tasks := tasks.push task
  for task in tasks do
    let _ ← LeanIn.Runtime.Pinned.await task
  pure ()

/-- Extract the text payloads of a frame array in order. -/
def textPayloads (frames : Array Frame) : Array String :=
  (frames.filter fun frame => frame.opcode == .text).map fun frame =>
    match String.fromUTF8? frame.payload with
    | some text => text
    | none => ""

def checkWS8 : IO Bool := do
  let events ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let outcomes ← IO.mkRef (#[] : Array (String × WebSocketOutcome))
  let sendResults ← IO.mkRef (#[] : Array (String × Except WebSocketSendFailure Unit))
  let spawnConfig : HttpServerLeanin.WebSocketConfig :=
    { sendQueue := { maxQueuedMessages := 2 } }
  let coalesceTrueConfig : HttpServerLeanin.WebSocketConfig :=
    { sendQueue := { coalesce := true } }
  let coalesceFalseConfig : HttpServerLeanin.WebSocketConfig :=
    { sendQueue := { coalesce := false } }
  let queueConfig : HttpServerLeanin.WebSocketConfig :=
    { sendQueue := { maxQueuedBytes := 4 } }
  let stopToken ← newStop
  let stopEnter ← WsGate.new
  let stopConfig : HttpServerLeanin.WebSocketConfig :=
    { sendQueue := { maxQueuedMessages := 0 },
      readControls := { stop := some stopToken } }
  let deadlineGate ← WsGate.new
  let executor : LeanIn.Runtime.Executor 256 ←
    LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let harnessClock ← LeanIn.Runtime.HarnessClock.new
  let baseClock := LeanIn.Runtime.HarnessClock.clockWithWake harnessClock
    (LeanIn.Runtime.sharedPush executor)
  let arms ← ArmCounter.new
  let clock := recordingClock baseClock arms
  let deadlineConfig : HttpServerLeanin.WebSocketConfig :=
    { sendQueue := { maxQueuedMessages := 0 },
      readControls := { deadline := some (Std.Time.Millisecond.Offset.ofNat 50) },
      clock? := some clock }
  let defaultConfig : HttpServerLeanin.WebSocketConfig := {}
  let handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
    fun _ request => do
      let target := request.head.target
      if target == "/ws8/seq" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (fun conn => do
            let _ ← conn.sendText "seq-a"
            let _ ← conn.sendBinary "seq-b".toUTF8
            let _ ← conn.sendText "seq-c"
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws8/spawn5" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) spawnConfig request
          (spawnFiveSendsHandler sendResults "spawn5")
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws8/coalesce-true" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) coalesceTrueConfig request
          (sendSequenceHandler #["x1", "x2", "x3"])
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws8/coalesce-false" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) coalesceFalseConfig request
          (sendSequenceHandler #["x1", "x2", "x3"])
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws8/queue" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) queueConfig request
          (fun conn => do
            let over ← conn.sendText "hello"
            pinnedIO (recordKeySendResult sendResults "ws8queue:over" over)
            let atResult ← conn.sendText "abcd"
            pinnedIO (recordKeySendResult sendResults "ws8queue:at" atResult)
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws8/parkstop" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) stopConfig request
          (fun conn => do
            let sender ← LeanIn.Runtime.Pinned.spawn (show LeanIn.Runtime.Pinned Unit from do
              let result ← conn.sendText "parked"
              pinnedIO (recordKeySendResult sendResults "parkstop" result))
            let _signal ← LeanIn.Runtime.Pinned.spawn
              (show LeanIn.Runtime.Pinned Unit from pinnedIO stopEnter.release)
            let _ ← LeanIn.Runtime.Pinned.await sender
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws8/parkdeadline" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) deadlineConfig request
          (fun conn => do
            pinnedIO deadlineGate.release
            let result ← conn.sendText "parked"
            pinnedIO (recordKeySendResult sendResults "parkdeadline" result)
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws8/afterclose" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (fun conn => do
            let _ ← conn.sendText "before"
            let closeResult ← conn.close (some 1000) ""
            pinnedIO (recordKeySendResult sendResults "afterclose:close" closeResult)
            let after ← conn.sendText "after"
            pinnedIO (recordKeySendResult sendResults "afterclose:after" after)
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else
        pure (.response { status := { code := 404 } })
  let client : Nat → LeanIn.Task.EAsync IO.Error Bool := fun port => do
    let label1 := "WS8 writes: sequential awaited text and binary sends appear on the wire as the same unmasked frames in call order"
    let (c1, _, r1) ← clientHandshake port "/ws8/seq"
    let (frames1, trailing1) ← clientReadFramesToEnd c1 r1
    let row1 ← liftCheck do
      let expected : Array Frame := #[
        { fin := true, opcode := .text, payload := "seq-a".toUTF8 },
        { fin := true, opcode := .binary, payload := "seq-b".toUTF8 },
        { fin := true, opcode := .text, payload := "seq-c".toUTF8 },
        { fin := true, opcode := .close, payload := ByteArray.empty }]
      let ok := frames1.size == 4 && frames1[0]! == expected[0]!
        && frames1[1]! == expected[1]!
        && frames1[2]! == expected[2]!
        && frames1[3]!.opcode == .close && trailing1.isEmpty
      let _ ← (if ok then passRow label1
        else failRow label1 s!"frames={describeFrames frames1} trailing={describeBytes trailing1}")
      pure ok
    LeanIn.Net.Tcp.close c1
    let label2 := "WS8 writes: five concurrently spawned sends with maxQueuedMessages 2 all complete .ok and their five payloads appear on the wire exactly once each as unmasked text frames followed by the close frame"
    let (c2, _, r2) ← clientHandshake port "/ws8/spawn5"
    let (frames2, trailing2) ← clientReadFramesToEnd c2 r2
    let row2 ← liftCheck do
      let expectedPayloads : Array String := #["spawn-0", "spawn-1", "spawn-2", "spawn-3", "spawn-4"]
      let mut resultsOk := true
      for payload in expectedPayloads do
        let result ← sendResultForKey sendResults s!"spawn5:{payload}"
        resultsOk := resultsOk && sendResultSucceeded result
      let appFrames := frames2.extract 0 (frames2.size - 1)
      let payloads := textPayloads frames2
      let appFramesOk := appFrames.size == 5
        && appFrames.all (fun frame => frame.fin && frame.opcode == .text)
      let multisetOk := payloads.size == 5
        && expectedPayloads.all (fun payload =>
          (payloads.filter (· == payload)).size == 1)
      let closeOk := frames2.size == 6
        && frames2[5]!.opcode == .close && frames2[5]!.fin
        && trailing2.isEmpty
      let ok := resultsOk && appFramesOk && multisetOk && closeOk
      let _ ← (if ok then passRow label2
        else failRow label2 s!"resultsOk={resultsOk} frames={describeFrames frames2} trailing={describeBytes trailing2}")
      pure ok
    LeanIn.Net.Tcp.close c2
    let label3 := "WS8 writes: coalesce true produces the same parsed frame sequence as coalesce false for the same admitted messages"
    let (c3t, _, r3t) ← clientHandshake port "/ws8/coalesce-true"
    let (frames3t, _) ← clientReadFramesToEnd c3t r3t
    LeanIn.Net.Tcp.close c3t
    let (c3f, _, r3f) ← clientHandshake port "/ws8/coalesce-false"
    let (frames3f, _) ← clientReadFramesToEnd c3f r3f
    LeanIn.Net.Tcp.close c3f
    let row3 ← liftCheck do
      let payloadsTrue := textPayloads frames3t
      let payloadsFalse := textPayloads frames3f
      let closeTrue := frames3t.size == 4 && frames3t[3]!.opcode == .close
      let closeFalse := frames3f.size == 4 && frames3f[3]!.opcode == .close
      let ok := payloadsTrue == #["x1", "x2", "x3"]
        && payloadsTrue == payloadsFalse && closeTrue && closeFalse
      let _ ← (if ok then passRow label3
        else failRow label3 s!"true={describeFrames frames3t} false={describeFrames frames3f}")
      pure ok
    let label4 := "WS8 writes: a single text message over maxQueuedBytes returns .error .messageTooLarge with the bound and writes no frame"
    let label5 := "WS8 writes: a text message at maxQueuedBytes is accepted and written"
    let (c4, _, r4) ← clientHandshake port "/ws8/queue"
    let (frames4, trailing4) ← clientReadFramesToEnd c4 r4
    let row4 ← liftCheck do
      let over ← sendResultForKey sendResults "ws8queue:over"
      let overOk := sendResultFailedWith over (.messageTooLarge 4)
      let framesOk := frames4.size == 2
        && frames4[0]! == { fin := true, opcode := .text, payload := "abcd".toUTF8 }
        && frames4[1]!.opcode == .close && trailing4.isEmpty
      let ok := overOk && framesOk
      let _ ← (if ok then passRow label4
        else failRow label4 s!"over={reprStr over} frames={describeFrames frames4} trailing={describeBytes trailing4}")
      pure ok
    let row5 ← liftCheck do
      let over ← sendResultForKey sendResults "ws8queue:over"
      let atResult ← sendResultForKey sendResults "ws8queue:at"
      let framesOk := frames4.size == 2
        && frames4[0]! == { fin := true, opcode := .text, payload := "abcd".toUTF8 }
        && frames4[1]!.opcode == .close
      let ok := sendResultFailedWith over (.messageTooLarge 4)
        && sendResultSucceeded atResult && framesOk
      let _ ← (if ok then passRow label5
        else failRow label5 s!"over={reprStr over} at={reprStr atResult} frames={describeFrames frames4}")
      pure ok
    LeanIn.Net.Tcp.close c4
    let label6 := "WS8 writes: a send parked on maxQueuedMessages 0 returns .error .cancelled when the caller stop arm fires and the outcome is .cancelled with no application frame written"
    let (c6, _, r6) ← clientHandshake port "/ws8/parkstop"
    liftCheck stopEnter.wait
    liftCheck (fireStop stopToken)
    let (frames6, trailing6) ← clientReadFramesToEnd c6 r6
    let row6 ← liftCheck do
      let result ← sendResultForKey sendResults "parkstop"
      let outcome ← outcomeForKey outcomes "/ws8/parkstop"
      let ok := sendResultFailedWith result .cancelled
        && outcome == some .cancelled
        && frames6.isEmpty && trailing6.isEmpty
      let _ ← (if ok then passRow label6
        else failRow label6 s!"result={reprStr result} outcome={describeOutcome? outcome} frames={describeFrames frames6} trailing={describeBytes trailing6}")
      pure ok
    LeanIn.Net.Tcp.close c6
    let label7 := "WS8 writes: a send parked on maxQueuedMessages 0 returns .error .deadlineExpired when the harness-clock deadline expires and the outcome is .deadlineExpired with no application frame written"
    let baseline ← liftCheck arms.current
    let (c7, _, r7) ← clientHandshake port "/ws8/parkdeadline"
    liftCheck deadlineGate.wait
    let advanceTask ← liftCheck do
      IO.asTask (do
        deadlineGate.wait
        arms.waitAbove baseline
        let _ ← LeanIn.Runtime.HarnessClock.advance harnessClock
        pure ()) _root_.Task.Priority.dedicated
    let (frames7, trailing7) ← clientReadFramesToEnd c7 r7
    let _ ← liftCheck (IO.wait advanceTask)
    let row7 ← liftCheck do
      let result ← sendResultForKey sendResults "parkdeadline"
      let outcome ← outcomeForKey outcomes "/ws8/parkdeadline"
      let ok := sendResultFailedWith result .deadlineExpired
        && outcome == some .deadlineExpired
        && frames7.isEmpty && trailing7.isEmpty
      let _ ← (if ok then passRow label7
        else failRow label7 s!"result={reprStr result} outcome={describeOutcome? outcome} frames={describeFrames frames7} trailing={describeBytes trailing7}")
      pure ok
    LeanIn.Net.Tcp.close c7
    let label8 := "WS8 writes: a send after close returns .error .closed and no application frame appears after the close frame"
    let (c8, _, r8) ← clientHandshake port "/ws8/afterclose"
    let (beforeFrame, r8b) ← clientReadFrame c8 r8
    let (closeFrame8, _) ← clientReadFrame c8 r8b
    clientSendClose c8 (some 1000) ""
    let (afterFrames, trailing8) ← clientReadFramesToEnd c8 ByteArray.empty
    let row8 ← liftCheck do
      let after ← sendResultForKey sendResults "afterclose:after"
      let afterOk := sendResultFailedWith after .closed
      let framesOk := beforeFrame == { fin := true, opcode := .text, payload := "before".toUTF8 }
        && closeFrame8.opcode == .close && closeFrame8.fin
        && afterFrames.isEmpty && trailing8.isEmpty
      let ok := afterOk && framesOk
      let _ ← (if ok then passRow label8
        else failRow label8 s!"after={reprStr after} before={describeFrame beforeFrame} close={describeFrame closeFrame8} afterFrames={describeFrames afterFrames} trailing={describeBytes trailing8}")
      pure ok
    LeanIn.Net.Tcp.close c8
    pure (row1 && row2 && row3 && row4 && row5 && row6 && row7 && row8)
  match ← withUpgradeRoute 8 handler client (executor? := some executor) with
  | .error error => do
      let _ ← failRow "WS8 loopback: the route and client exchanges complete" (toString error)
      pure false
  | .ok ok => pure ok

/-! ## WS9 stop, deadline and teardown -/

/-- Echo the first text message once, recording it, then return. -/
def echoOnceConnection (events : IO.Ref (Array (String × WebSocketEvent)))
    (key : String) (conn : HttpServerLeanin.WebSocketConnection) :
    LeanIn.Runtime.Pinned Unit := do
  match ← conn.next? with
  | .ok event => do
      pinnedIO (recordKeyEvent events key event)
      match event with
      | .text value => do
          let _ ← conn.sendText value
          pure ()
      | _ => pure ()
  | .error _ => pure ()

/-- Whether raw bytes-after-101 decode as exactly `expectedFrames` complete frames with no
trailing partial bytes. -/
def bytesCompleteOk (bytes : ByteArray) (expectedFrames : Nat) : Bool :=
  match decodeCompleteFrames bytes with
  | .error _ => false
  | .ok (frames, trailing) => frames.size == expectedFrames && trailing.isEmpty

def checkWS9 : IO Bool := do
  let events ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let outcomes ← IO.mkRef (#[] : Array (String × WebSocketOutcome))
  let failures ← IO.mkRef (#[] : Array (String × WebSocketFailure))
  let sendResults ← IO.mkRef (#[] : Array (String × Except WebSocketSendFailure Unit))
  let handlerCounts ← IO.mkRef (#[] : Array (String × Nat))
  let preStopToken ← newStop
  fireStop preStopToken
  let afterStopToken ← newStop
  let stopEnter ← WsGate.new
  let recvEnter ← WsGate.new
  let executor : LeanIn.Runtime.Executor 256 ←
    LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let harnessClock ← LeanIn.Runtime.HarnessClock.new
  let baseClock := LeanIn.Runtime.HarnessClock.clockWithWake harnessClock
    (LeanIn.Runtime.sharedPush executor)
  let arms ← ArmCounter.new
  let clock := recordingClock baseClock arms
  let deadlineOffset : Std.Time.Millisecond.Offset :=
    Std.Time.Millisecond.Offset.ofNat 50
  let preStopConfig : HttpServerLeanin.WebSocketConfig :=
    { readControls := { stop := some preStopToken } }
  let afterStopConfig : HttpServerLeanin.WebSocketConfig :=
    { readControls := { stop := some afterStopToken } }
  let recvDeadlineConfig : HttpServerLeanin.WebSocketConfig :=
    { readControls := { deadline := some deadlineOffset } }
  let closeDeadlineConfig : HttpServerLeanin.WebSocketConfig :=
    { readControls := { deadline := some deadlineOffset },
      clock? := some clock }
  let defaultConfig : HttpServerLeanin.WebSocketConfig := {}
  let handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
    fun _ request => do
      let target := request.head.target
      if target == "/ws9/prestop" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) preStopConfig request
          (fun conn => do pinnedIO (recordKeyCount handlerCounts target); pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws9/stopafter" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) afterStopConfig request
          (fun conn => do
            let waiter ← LeanIn.Runtime.Pinned.spawn (show LeanIn.Runtime.Pinned Unit from do
              match ← conn.next? with
              | .ok event => pinnedIO (recordKeyEvent events target event)
              | .error failure => pinnedIO (recordKeyFailure failures target failure))
            let _signal ← LeanIn.Runtime.Pinned.spawn
              (show LeanIn.Runtime.Pinned Unit from pinnedIO stopEnter.release)
            let _ ← LeanIn.Runtime.Pinned.await waiter
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws9/recvdeadline" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) recvDeadlineConfig request
          (fun conn => do
            pinnedIO recvEnter.release
            match ← conn.next? with
            | .ok event => pinnedIO (recordKeyEvent events target event)
            | .error failure => pinnedIO (recordKeyFailure failures target failure)
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws9/closend" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) closeDeadlineConfig request
          (fun conn => do
            let result ← conn.close (some 1000) "bye"
            pinnedIO (recordKeySendResult sendResults target result)
            pure ())
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws9/controlstop" || target == "/ws9/controldeadline" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (echoOnceConnection events target)
          (onOutcome := onOutcomeFor outcomes target)
      else
        pure (.response { status := { code := 404 } })
  let client : Nat → LeanIn.Task.EAsync IO.Error Bool := fun port => do
    let label1 := "WS9 stop: a pre-fired caller stop arm yields outcome .cancelled, invokes no handler and writes no frame after the 101 head"
    let (c1, head1, rest1) ← clientHandshake port "/ws9/prestop"
    let raw1 ← clientReadToEnd c1 rest1
    let row1 ← liftCheck do
      let outcome ← outcomeForKey outcomes "/ws9/prestop"
      let invocations ← countForKey handlerCounts "/ws9/prestop"
      let bytesOk := bytesCompleteOk raw1 0
      let ok := head1.status.code == 101 && outcome == some .cancelled
        && invocations == 0 && bytesOk
      let _ ← (if ok then passRow label1
        else failRow label1 s!"head={head1.status.code} outcome={describeOutcome? outcome} invocations={invocations} raw={describeBytes raw1}")
      pure ok
    LeanIn.Net.Tcp.close c1
    let label2 := "WS9 stop: a stop arm fired after the 101 while the handler awaits next? returns .error .cancelled and yields outcome .cancelled"
    let (c2, head2, rest2) ← clientHandshake port "/ws9/stopafter"
    liftCheck stopEnter.wait
    liftCheck (fireStop afterStopToken)
    let raw2 ← clientReadToEnd c2 rest2
    let row2 ← liftCheck do
      let outcome ← outcomeForKey outcomes "/ws9/stopafter"
      let failure ← failureForKey failures "/ws9/stopafter"
      let bytesOk := bytesCompleteOk raw2 0
      let ok := head2.status.code == 101 && failure == some .cancelled
        && outcome == some .cancelled && bytesOk
      let _ ← (if ok then passRow label2
        else failRow label2 s!"head={head2.status.code} failure={reprStr failure} outcome={describeOutcome? outcome} raw={describeBytes raw2}")
      pure ok
    LeanIn.Net.Tcp.close c2
    let label5 := "WS9 teardown: after a stop teardown the same listener serves a valid 101 control connection with a frame round-trip"
    let (c5, head5, rest5) ← clientHandshake port "/ws9/controlstop"
    let ctrlFrame5 : Frame := { fin := true, opcode := .text, payload := "ctrl-stop".toUTF8 }
    clientSendFrame c5 ctrlFrame5
    let raw5 ← clientReadToEnd c5 rest5
    let ctrlFrames5 := match decodeCompleteFrames raw5 with
      | .ok (frames, _) => frames
      | .error _ => #[]
    let row5 ← liftCheck do
      let ok := head5.status.code == 101 && ctrlFrames5.size >= 1
        && ctrlFrames5[0]! == ctrlFrame5
      let _ ← (if ok then passRow label5
        else failRow label5 s!"head={head5.status.code} raw={describeBytes raw5} frames={describeFrames ctrlFrames5}")
      pure ok
    LeanIn.Net.Tcp.close c5
    let label3 := "WS9 deadline: a receive deadline expired on the harness clock yields outcome .deadlineExpired, fails the pending next? with .deadlineExpired and writes no frame"
    let baseline3 ← liftCheck arms.current
    let (c3, head3, rest3) ← clientHandshake port "/ws9/recvdeadline"
    liftCheck recvEnter.wait
    let advance3 ← liftCheck do
      IO.asTask (do
        arms.waitAbove baseline3
        let _ ← LeanIn.Runtime.HarnessClock.advance harnessClock
        pure ()) _root_.Task.Priority.dedicated
    let raw3 ← clientReadToEnd c3 rest3
    let _ ← liftCheck (IO.wait advance3)
    let row3 ← liftCheck do
      let outcome ← outcomeForKey outcomes "/ws9/recvdeadline"
      let failure ← failureForKey failures "/ws9/recvdeadline"
      let bytesOk := bytesCompleteOk raw3 0
      let ok := head3.status.code == 101 && failure == some .deadlineExpired
        && outcome == some .deadlineExpired && bytesOk
      let _ ← (if ok then passRow label3
        else failRow label3 s!"head={head3.status.code} failure={reprStr failure} outcome={describeOutcome? outcome} raw={describeBytes raw3}")
      pure ok
    LeanIn.Net.Tcp.close c3
    let label4 := "WS9 deadline: a close-wait deadline expired on the harness clock returns close .error .deadlineExpired and yields outcome .deadlineExpired after the close frame"
    let baseline4 ← liftCheck arms.current
    let (c4, head4, rest4) ← clientHandshake port "/ws9/closend"
    let (closeFrame4, _) ← clientReadFrame c4 rest4
    let advance4 ← liftCheck do
      IO.asTask (do
        arms.waitAbove baseline4
        let _ ← LeanIn.Runtime.HarnessClock.advance harnessClock
        pure ()) _root_.Task.Priority.dedicated
    let (extra4, trailing4) ← clientReadFramesToEnd c4 ByteArray.empty
    let _ ← liftCheck (IO.wait advance4)
    let row4 ← liftCheck do
      let closeResult ← sendResultForKey sendResults "/ws9/closend"
      let outcome ← outcomeForKey outcomes "/ws9/closend"
      let closeInfoOk := match Http.WebSocket.closeInfo closeFrame4 with
        | .ok info => info.code == some 1000
        | .error _ => false
      let ok := head4.status.code == 101 && closeFrame4.opcode == .close
        && closeFrame4.fin && closeInfoOk
        && sendResultFailedWith closeResult .deadlineExpired
        && outcome == some .deadlineExpired
        && extra4.isEmpty && trailing4.isEmpty
      let _ ← (if ok then passRow label4
        else failRow label4 s!"head={head4.status.code} close={describeFrame closeFrame4} closeResult={reprStr closeResult} outcome={describeOutcome? outcome} extra={describeFrames extra4} trailing={describeBytes trailing4}")
      pure ok
    LeanIn.Net.Tcp.close c4
    let label6 := "WS9 teardown: after a deadline teardown the same listener serves a valid 101 control connection with a frame round-trip"
    let (c6, head6, rest6) ← clientHandshake port "/ws9/controldeadline"
    let ctrlFrame6 : Frame := { fin := true, opcode := .text, payload := "ctrl-deadline".toUTF8 }
    clientSendFrame c6 ctrlFrame6
    let raw6 ← clientReadToEnd c6 rest6
    let ctrlDecoded6 := decodeCompleteFrames raw6
    let row6 ← liftCheck do
      let ok ← match ctrlDecoded6 with
        | .ok (frames, trailing) =>
            pure (head6.status.code == 101 && frames.size >= 1
              && frames[0]! == ctrlFrame6 && trailing.isEmpty)
        | .error _ => pure false
      let _ ← (if ok then passRow label6
        else failRow label6 s!"head={head6.status.code} raw={describeBytes raw6}")
      pure ok
    LeanIn.Net.Tcp.close c6
    let label7 := "WS9 teardown: the stopped or timed-out connection's bytes after the 101 parse as complete frames or EOF with no partial frame"
    let row7 ← liftCheck do
      let decoded2 := decodeCompleteFrames raw2
      let decoded3 := decodeCompleteFrames raw3
      let parseOk (decoded : Except String (Array Frame × ByteArray)) : Bool :=
        match decoded with
        | .error _ => false
        | .ok (frames, trailing) => frames.isEmpty && trailing.isEmpty
      let stoppedOk := parseOk decoded2 && parseOk decoded3
      let controlOk := match ctrlDecoded6 with
        | .ok (frames, trailing) => frames.size >= 1 && trailing.isEmpty
        | .error _ => false
      let ok := stoppedOk && controlOk
      let _ ← (if ok then passRow label7
        else failRow label7 s!"stopTrailing={describeBytes raw2} deadlineTrailing={describeBytes raw3} controlRaw={describeBytes raw6}")
      pure ok
    pure (row1 && row2 && row3 && row4 && row5 && row6 && row7)
  match ← withUpgradeRoute 6 handler client
      (readControls := { clock? := some clock }) (executor? := some executor) with
  | .error error => do
      let _ ← failRow "WS9 loopback: the route and client exchanges complete" (toString error)
      pure false
  | .ok ok => pure ok

/-! ## WS10 failure containment -/

/-- Whether a failure is a `.transport _` failure. -/
def isTransportFailure : WebSocketFailure → Bool
  | .transport _ => true
  | _ => false

/-- Whether an outcome is a `.transportFailure _` outcome. -/
def isTransportOutcome : WebSocketOutcome → Bool
  | .transportFailure _ => true
  | _ => false

/-- The large text payload the post-close send loop writes. -/
def postClosePayload : String := repeatAscii 60000

/-- Send bounded large messages until the first send failure, recording each result and releasing
`gate` when the loop ends. -/
partial def postCloseSendLoop (conn : HttpServerLeanin.WebSocketConnection)
    (results : IO.Ref (Array (Except WebSocketSendFailure Unit))) (gate : WsGate)
    (remaining : Nat) : LeanIn.Runtime.Pinned Unit := do
  if remaining == 0 then
    pinnedIO gate.release
  else
    match ← conn.sendText postClosePayload with
    | .ok () => do
        pinnedIO (results.modify fun arr => arr.push (.ok ()))
        postCloseSendLoop conn results gate (remaining - 1)
    | .error failure => do
        pinnedIO do
          results.modify fun arr => arr.push (.error failure)
          gate.release

def checkWS10 : IO Bool := do
  let events ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let outcomes ← IO.mkRef (#[] : Array (String × WebSocketOutcome))
  let failures ← IO.mkRef (#[] : Array (String × WebSocketFailure))
  let postResults ← IO.mkRef (#[] : Array (Except WebSocketSendFailure Unit))
  let midNextGate ← WsGate.new
  let midOutcomeGate ← WsGate.new
  let cleanNextGate ← WsGate.new
  let cleanOutcomeGate ← WsGate.new
  let postDoneGate ← WsGate.new
  let postOutcomeGate ← WsGate.new
  let defaultConfig : HttpServerLeanin.WebSocketConfig := {}
  let handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
    fun _ request => do
      let target := request.head.target
      if target == "/ws10/midframe" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (fun conn => do
            match ← conn.next? with
            | .ok event => pinnedIO (recordKeyEvent events target event)
            | .error failure => pinnedIO do
                recordKeyFailure failures target failure
                midNextGate.release
            pure ())
          (onOutcome := onOutcomeFor outcomes target (some midOutcomeGate) (some midNextGate))
      else if target == "/ws10/cleaneof" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (fun conn => do
            match ← conn.next? with
            | .ok event => pinnedIO (recordKeyEvent events target event)
            | .error failure => pinnedIO do
                recordKeyFailure failures target failure
                cleanNextGate.release
            pure ())
          (onOutcome := onOutcomeFor outcomes target (some cleanOutcomeGate) (some cleanNextGate))
      else if target == "/ws10/boom" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (fun _ => throw (IO.userError "boom"))
          (onOutcome := onOutcomeFor outcomes target)
      else if target == "/ws10/postclose" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (fun conn => do
            postCloseSendLoop conn postResults postDoneGate 256)
          (onOutcome := onOutcomeFor outcomes target (some postOutcomeGate) (some postDoneGate))
      else if target == "/ws10/unrelated" || target == "/ws10/control" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) defaultConfig request
          (eventEchoConnection events target)
          (onOutcome := onOutcomeFor outcomes target)
      else
        pure (.response { status := { code := 404 } })
  let client : Nat → LeanIn.Task.EAsync IO.Error Bool := fun port => do
    let runControl (index : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
      let (cCtl, headCtl, restCtl) ← clientHandshake port "/ws10/control"
      let frame : Frame := { fin := true, opcode := .text, payload := s!"ctrl-{index}".toUTF8 }
      clientSendFrame cCtl frame
      let (echo, _) ← clientReadFrame cCtl restCtl
      let ok ← liftCheck do
        let ok := headCtl.status.code == 101 && echo == frame
        pure ok
      LeanIn.Net.Tcp.close cCtl
      pure ok
    let labelA := "WS10 failure: an abrupt peer EOF mid-frame yields outcome .transportFailure and fails next? with .transport while closing only that connection"
    let (cU, _, rU) ← clientHandshake port "/ws10/unrelated"
    let (cF, headF, restF) ← clientHandshake port "/ws10/midframe"
    let partialWire := (maskedWire { fin := true, opcode := .text, payload := "partial".toUTF8 }).extract 0 5
    LeanIn.Net.Tcp.send cF partialWire
    LeanIn.Net.Tcp.close cF
    let rowA ← liftCheck do
      midNextGate.wait
      midOutcomeGate.wait
      let outcome ← outcomeForKey outcomes "/ws10/midframe"
      let failure ← failureForKey failures "/ws10/midframe"
      let evs ← eventsForKey events "/ws10/midframe"
      let outcomeOk := match outcome with
        | some out => isTransportOutcome out
        | none => false
      let failureOk := match failure with
        | some f => isTransportFailure f
        | none => false
      let ok := headF.status.code == 101 && outcomeOk && failureOk && evs.isEmpty
      let _ ← (if ok then passRow labelA
        else failRow labelA s!"head={headF.status.code} outcome={describeOutcome? outcome} failure={reprStr failure} events={reprStr evs}")
      pure ok
    let labelF := "WS10 failure: an unrelated open WebSocket connection on the same listener round-trips a text frame after the other connection fails"
    let aliveFrame : Frame := { fin := true, opcode := .text, payload := "still-alive".toUTF8 }
    clientSendFrame cU aliveFrame
    let (aliveEcho, _) ← clientReadFrame cU rU
    let rowF ← liftCheck do
      let ok := aliveEcho == aliveFrame
      let _ ← (if ok then passRow labelF
        else failRow labelF s!"echo={describeFrame aliveEcho}")
      pure ok
    LeanIn.Net.Tcp.close cU
    let ctl1 ← runControl 1
    let labelB := "WS10 failure: a clean peer EOF after the handshake yields outcome .closed none and fails a pending next? with .transport"
    let (cClean, headClean, _) ← clientHandshake port "/ws10/cleaneof"
    LeanIn.Net.Tcp.close cClean
    let rowB ← liftCheck do
      cleanNextGate.wait
      cleanOutcomeGate.wait
      let outcome ← outcomeForKey outcomes "/ws10/cleaneof"
      let failure ← failureForKey failures "/ws10/cleaneof"
      let failureOk := match failure with
        | some f => isTransportFailure f
        | none => false
      let ok := headClean.status.code == 101
        && outcome == some (.closed none) && failureOk
      let _ ← (if ok then passRow labelB
        else failRow labelB s!"head={headClean.status.code} outcome={describeOutcome? outcome} failure={reprStr failure}")
      pure ok
    let ctl2 ← runControl 2
    let labelC := "WS10 failure: a handler error yields outcome .handlerFailure with the handler's error and writes a best-effort 1011 close frame"
    let (cBoom, headBoom, restBoom) ← clientHandshake port "/ws10/boom"
    let (boomFrames, boomTrailing) ← clientReadFramesToEnd cBoom restBoom
    let rowC ← liftCheck do
      let outcome ← outcomeForKey outcomes "/ws10/boom"
      let expectedMessage := toString (IO.userError "boom")
      let expectedOutcome := WebSocketOutcome.handlerFailure expectedMessage
      let closeOk := boomFrames.size == 1 && boomFrames[0]!.opcode == .close
        && boomTrailing.isEmpty
      let closeCodeOk := match boomFrames[0]? with
        | some closeFrame => match Http.WebSocket.closeInfo closeFrame with
            | .ok info => info.code == some 1011
            | .error _ => false
        | none => false
      let ok := headBoom.status.code == 101 && closeOk && closeCodeOk
        && outcome == some expectedOutcome
      let _ ← (if ok then passRow labelC
        else failRow labelC s!"head={headBoom.status.code} frames={describeFrames boomFrames} trailing={describeBytes boomTrailing} outcome={describeOutcome? outcome} expected={reprStr expectedOutcome}")
      pure ok
    LeanIn.Net.Tcp.close cBoom
    let ctl3 ← runControl 3
    let labelD := "WS10 failure: a send loop after the peer closes returns .error .transport and yields outcome .transportFailure"
    let (cPost, headPost, restPost) ← clientHandshake port "/ws10/postclose"
    LeanIn.Net.Tcp.send cPost (rawBytes [0x81])
    let (firstLarge, _) ← clientReadFrame cPost restPost
    LeanIn.Net.Tcp.close cPost
    let rowD ← liftCheck do
      postDoneGate.wait
      postOutcomeGate.wait
      let results ← postResults.get
      let anyTransportError := results.any fun result =>
        match result with
        | .error (.transport _) => true
        | _ => false
      let outcome ← outcomeForKey outcomes "/ws10/postclose"
      let outcomeOk := match outcome with
        | some out => isTransportOutcome out
        | none => false
      let firstOk := firstLarge.opcode == .text && firstLarge.fin
      let ok := headPost.status.code == 101 && firstOk
        && anyTransportError && outcomeOk
      let _ ← (if ok then passRow labelD
        else failRow labelD s!"head={headPost.status.code} first={describeFrame firstLarge} anyTransportError={anyTransportError} results={reprStr results} outcome={describeOutcome? outcome}")
      pure ok
    let ctl4 ← runControl 4
    let labelE := "WS10 failure: after each contained failure the same listener serves a valid 101 control connection with a frame round-trip"
    let rowE ← liftCheck do
      let ok := ctl1 && ctl2 && ctl3 && ctl4
      let _ ← (if ok then passRow labelE
        else failRow labelE s!"controls={reprStr [ctl1, ctl2, ctl3, ctl4]}")
      pure ok
    pure (rowA && rowB && rowC && rowD && rowE && rowF)
  match ← withUpgradeRoute 9 handler client with
  | .error error => do
      let _ ← failRow "WS10 loopback: the route and client exchanges complete" (toString error)
      pure false
  | .ok ok => pure ok

/-! ## WS11 HTTP interleaving -/

/-- Parse one complete wire response into its head and body bytes. -/
def parseRestWire (wire : ByteArray) :
    Except String (Http.Wire.ResponseHead × ByteArray) :=
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => .error s!"the served response does not parse: {reprStr error}"
  | .needMore _ => .error "the served response did not deliver a complete response"
  | .terminal _ => .error "the served response ended before a status line"
  | .data body next =>
      match next.head? with
      | none => .error "the served response did not deliver a parsed head"
      | some head =>
          match Http.Wire.Decoder.endOfInput next with
          | .terminal _ => .ok (head, body)
          | .error error => .error s!"the served response body does not complete: {reprStr error}"
          | _ => .error "the served response body did not reach its terminal state"

def httpRestRequest (target : String) : ByteArray :=
  s!"GET {target} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

def checkWS11 : IO Bool := do
  let events ← IO.mkRef (#[] : Array (String × WebSocketEvent))
  let outcomes ← IO.mkRef (#[] : Array (String × WebSocketOutcome))
  let restBody : ByteArray := "ws11-rest-body".toUTF8
  let restResponse : Http.Server.Response :=
    { status := { code := 200 },
      body := some { length := some restBody.size, openReader := do
        let consumed ← IO.mkRef false
        pure { next := do
          let already ← consumed.modifyGet fun done => (done, true)
          if already || restBody.isEmpty then pure .end
          else pure (.piece restBody) } } }
  let config : HttpServerLeanin.WebSocketConfig := { subprotocols := #["ws11"] }
  let handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
    fun _ request => do
      let target := request.head.target
      if target == "/rest" then
        pure (.response restResponse)
      else if target == "/ws" then
        HttpServerLeanin.webSocketUpgrade (cap := 256) config request
          (eventEchoConnection events "/ws")
          (onOutcome := onOutcomeFor outcomes "/ws")
      else
        pure (.response { status := { code := 404 } })
  let client : Nat → LeanIn.Task.EAsync IO.Error Bool := fun port => do
    let labelA := "WS11 interleaving: an ordinary HTTP GET /rest on the same listener completes 200 with its exact body while a WebSocket connection is open"
    let labelB := "WS11 interleaving: the open WebSocket completes a masked-client/unmasked-server text round-trip after the HTTP response"
    let labelC := "WS11 interleaving: the 101 head and frame echo on /ws come from the component with the configured subprotocol"
    let labelD := "WS11 interleaving: after the WebSocket close handshake a second HTTP GET /rest on the same listener still completes 200"
    let (cWs, headWs, restWs) ← clientHandshake port "/ws" (some "ws11")
    let expectedAccept := Http.WebSocket.Handshake.acceptKey sampleKey
    let headOk ← liftCheck do
      let expectedFields : Array (String × String) :=
        #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
          ("Sec-WebSocket-Accept", expectedAccept),
          ("Sec-WebSocket-Protocol", "ws11")]
      pure (headWs.version == Version.http11 && headWs.status.code == 101
        && headerPairs headWs.headers == expectedFields)
    let restFetch : Unit → LeanIn.Task.EAsync IO.Error
        (Except String (Http.Wire.ResponseHead × ByteArray)) := fun () => do
      let c ← clientConnect port
      LeanIn.Net.Tcp.send c (httpRestRequest "/rest")
      let wire ← clientReadToEnd c ByteArray.empty
      LeanIn.Net.Tcp.close c
      pure (parseRestWire wire)
    let rest1 ← restFetch ()
    let rowA ← liftCheck do
      match rest1 with
      | .error detail => failRow labelA detail
      | .ok (head, body) =>
          let lengthValues := Http.Wire.headerValues head.headers "content-length"
          let ok := headWs.status.code == 101 && head.status.code == 200
            && body == restBody
            && lengthValues.size == 1 && lengthValues[0]! == toString restBody.size
          if ok then passRow labelA
          else failRow labelA s!"wsHead={headWs.status.code} status={head.status.code} body={describeBytes body} lengths={lengthValues.toList}"
    let frameWs : Frame := { fin := true, opcode := .text, payload := "ws11-hello".toUTF8 }
    clientSendFrame cWs frameWs
    let (echoWs, _) ← clientReadFrame cWs restWs
    let rowB ← liftCheck do
      let ok := echoWs == frameWs
      if ok then passRow labelB
      else failRow labelB s!"echo={describeFrame echoWs}"
    let rowC ← liftCheck do
      let ok := headOk && echoWs == frameWs
        && uniqueHeaderValue? headWs.headers "Sec-WebSocket-Protocol" == some "ws11"
      if ok then passRow labelC
      else failRow labelC s!"headOk={headOk} echo={describeFrame echoWs} protocol={reprStr (uniqueHeaderValue? headWs.headers "Sec-WebSocket-Protocol")}"
    clientSendClose cWs (some 1000) "bye"
    let (closeWs, restClose) ← clientReadFrame cWs ByteArray.empty
    let (extraWs, _) ← clientReadFramesToEnd cWs restClose
    let closeOk := closeWs.opcode == .close && closeWs.fin && extraWs.isEmpty
    LeanIn.Net.Tcp.close cWs
    let rest2 ← restFetch ()
    let rowD ← liftCheck do
      match rest2 with
      | .error detail => failRow labelD detail
      | .ok (head, body) =>
          let lengthValues := Http.Wire.headerValues head.headers "content-length"
          let ok := closeOk && head.status.code == 200 && body == restBody
            && lengthValues.size == 1 && lengthValues[0]! == toString restBody.size
          if ok then passRow labelD
          else failRow labelD s!"closeOk={closeOk} status={head.status.code} body={describeBytes body}"
    pure (rowA && rowB && rowC && rowD)
  match ← withUpgradeRoute 3 handler client with
  | .error error => do
      let _ ← failRow "WS11 loopback: the route and client exchanges complete" (toString error)
      pure false
  | .ok ok => pure ok

end WebSocketServerContract

open WebSocketServerContract

def main : IO UInt32 := do
  let mut ok := true
  ok := (← checkWS2Acceptance) && ok
  ok := (← checkWS2SubprotocolPolicy) && ok
  ok := (← checkWS2Malformed) && ok
  ok := (← checkWS2AcceptedResponse) && ok
  ok := (← checkWS2RefusalResponses) && ok
  ok := (← checkWS12Preflight) && ok
  ok := (← checkWS12Decode) && ok
  ok := (← checkWS12StepFrame) && ok
  ok := (← checkWS12CloseCodes) && ok
  ok := (← checkWS12ServerClose) && ok
  ok := (← checkWS12PeerLocalClose) && ok
  ok := (← checkWS12CloseTerminal) && ok
  ok := (← checkWS12PingPong) && ok
  ok := (← checkWS12SendQueue) && ok
  ok := (← checkWS12State) && ok
  ok := (← checkWS1) && ok
  ok := (← checkWS3) && ok
  ok := (← checkWS4) && ok
  ok := (← checkWS5) && ok
  ok := (← checkWS6) && ok
  ok := (← checkWS7) && ok
  ok := (← checkWS8) && ok
  ok := (← checkWS9) && ok
  ok := (← checkWS10) && ok
  ok := (← checkWS11) && ok
  if ok then do
    IO.println "WebSocket server contract: all assertions passed"
    pure 0
  else do
    IO.println "WebSocket server contract: at least one assertion failed"
    pure 1

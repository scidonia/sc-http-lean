/-
  WebSocket handshake behavior checks through the public `Http.WebSocket.Handshake` and
  `Http.WebSocket.Sha1` entry points only.

  Actor: an HTTP library consumer that renders one upgrade request and decides whether a peer's
  response completes the handshake. The request checks bind the rendered head to the URL's
  origin-form GET target and `Host` authority, to `Upgrade`, `Connection` and version 13, and to
  the caller's key and selected protocol. The response checks bind acceptance to exactly one
  `Upgrade: websocket`, exactly one `Connection` field carrying the `Upgrade` token, exactly one
  `Sec-WebSocket-Accept` equal to `base64(SHA-1(key ++ GUID))`, and an exact echo of the
  selected protocol. A missing, duplicated or wrong-valued field, a wrong status, and a peer
  protocol the caller did not request are each the specific typed refusal. Every refusal runs
  beside a response differing only by correction of the refused condition, which must be
  accepted in the same invocation. The accept comparison trims only optional whitespace, so a
  directly constructed value and a parser-produced one are judged identically; the parser case
  reads a raw `101` head through `Http.Wire.parseResponseHead`, then validates its status and
  fields through the same public validator. The SHA-1 checks use NIST's vectors.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/websocket/HandshakeCheck.lean
-/
import Http.Value
import Http.Wire.Head
import Http.WebSocket.Sha1
import Http.WebSocket.Handshake

open Http
open Http.WebSocket
open Http.WebSocket.Handshake

namespace WebSocketCheck

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion in this invocation
reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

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
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- Whether `haystack` contains `needle` as a byte subsequence. The same detector is used for an
affirmative field check and for the assertion that the field is absent. -/
def containsBytes (haystack needle : ByteArray) : Bool :=
  if needle.size == 0 then
    true
  else if haystack.size < needle.size then
    false
  else
    (List.range (haystack.size - needle.size + 1)).any fun start =>
      (List.range needle.size).all fun i =>
        haystack.get! (start + i) == needle.get! i

def utf8 (text : String) : ByteArray := text.toUTF8

/-- Whether the head carries a complete field line `name: value` with that exact value. -/
def hasField (bytes : ByteArray) (name value : String) : Bool :=
  containsBytes bytes (utf8 s!"{name}: {value}\r\n")

/-- The marker for a `Sec-WebSocket-Protocol` field line, used by both the affirmative control
and the absent-field assertion. -/
def protocolFieldMarker : ByteArray := utf8 "\r\nSec-WebSocket-Protocol:"

/-! ## Fixtures -/

/-- RFC 6455 §1.3's sample key. -/
def sampleKey : String := "dGhlIHNhbXBsZSBub25jZQ=="

/-- The accept value RFC 6455 §1.3 fixes for `sampleKey`. -/
def sampleAccept : String := "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="

/-- The subprotocol the caller selects. -/
def sampleProtocol : String := "chat"

/-- The URL the upgrade request names: an origin-form path with a raw query and an authority
that carries an explicit port. -/
def handshakeUrl : Url :=
  { scheme := "https", host := "api.example.com", port := some 8443
    path := "/chat/room", query := Query.raw "room=7" }

/-- The complete upgrade head the request renderer must write for `handshakeUrl`, `sampleKey`
and the optional selected protocol. -/
def requestHead (protocol : Option String) : ByteArray :=
  let protocolLine :=
    match protocol with
    | some p => s!"Sec-WebSocket-Protocol: {p}\r\n"
    | none => ""
  utf8 s!"GET /chat/room?room=7 HTTP/1.1\r\n\
    Host: api.example.com:8443\r\n\
    Upgrade: websocket\r\n\
    Connection: Upgrade\r\n\
    Sec-WebSocket-Key: {sampleKey}\r\n\
    Sec-WebSocket-Version: 13\r\n\
    {protocolLine}\r\n"

/-- The fields of an accepted response, in the order the response check reads them. -/
def acceptedFields (protocol : Option String) : Array (String × String) :=
  #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
    ("Sec-WebSocket-Accept", sampleAccept)]
  ++ (match protocol with
      | some p => #[("Sec-WebSocket-Protocol", p)]
      | none => #[])

/-- Construct a response from a status code and field pairs. A refused fixture header is
reported here, so a check that expects a verdict cannot pass because the fixture field was
silently dropped. -/
def responseOf? (label : String) (code : Nat) (pairs : Array (String × String)) :
    IO (Option Response) :=
  match pairs.toList.mapM (fun (name, value) => Header.of? name value) with
  | .error error => do
    reportFailure label s!"a fixture header was refused: {repr error}"
    pure none
  | .ok headers => pure (some { status := { code := code }, headers := headers.toArray })

/-- Require the exact typed refusal, distinguishing it from acceptance and from any other
refusal. -/
def checkRefusal (label : String) (requested : Option String) (response : Response)
    (expected : HandshakeError) : IO Bool :=
  match validateResponse sampleKey requested response with
  | .error actual => checkEq label expected actual
  | .ok () => do
    reportFailure label s!"expected the refusal {repr expected}, but the response was accepted"
    pure false

/-- Require some typed refusal, distinguishing it from acceptance. -/
def checkRefused (label : String) (requested : Option String) (response : Response) : IO Bool :=
  match validateResponse sampleKey requested response with
  | .error _ => do
    IO.println s!"PASS {label}"
    pure true
  | .ok () => do
    reportFailure label "expected a typed refusal, but the response was accepted"
    pure false

/-- Require acceptance, distinguishing it from any typed refusal. -/
def checkAccepted (label : String) (requested : Option String) (response : Response) : IO Bool :=
  match validateResponse sampleKey requested response with
  | .ok () => do
    IO.println s!"PASS {label}"
    pure true
  | .error error => do
    reportFailure label s!"expected the response to be accepted, got {repr error}"
    pure false

/-- Run one refusal and its accepted control: both responses carry the same status and fields
except for the refused condition, which only the control corrects. Returns the refusal assertion
and the control assertion separately so the run can also report that every refusal has a control.

-/
def refusalCase (label controlLabel : String) (requested : Option String)
    (code : Nat) (pairs : Array (String × String)) (expected : HandshakeError)
    (controlCode : Nat) (controlPairs : Array (String × String)) : IO (Bool × Bool) := do
  let refused ←
    match (← responseOf? label code pairs) with
    | some response => checkRefusal label requested response expected
    | none => pure false
  let control ←
    match (← responseOf? controlLabel controlCode controlPairs) with
    | some response => checkAccepted controlLabel requested response
    | none => pure false
  pure (refused, control)

/-! ## Upgrade request -/

/-- The complete upgrade head binds the URL-derived target and authority, the upgrade fields and
version, the caller's key, and the selected protocol; the protocol-field detector also matches
in this run, which is the affirmative control for the absent-field assertion below. -/
def checkRenderWithProtocol : IO Bool := do
  match renderRequest handshakeUrl sampleKey (some sampleProtocol) with
  | .error error => do
    reportFailure "WH1a: renderRequest with a URL, key and selected protocol renders a head"
      s!"expected a request head, got the refusal {repr error}"
    pure false
  | .ok bytes => do
    let complete ← checkEqBytes
      "WH1a: the complete request head binds the URL target, authority, key and selected protocol"
      (requestHead (some sampleProtocol)) bytes
    let target ← checkTrue
      "WH1a: the request line carries the URL's origin-form path and query"
      (containsBytes bytes (utf8 "GET /chat/room?room=7 HTTP/1.1\r\n"))
    let host ← checkTrue
      "WH1a: the Host field is the URL authority including its port"
      (containsBytes bytes (utf8 "Host: api.example.com:8443\r\n"))
    let upgrade ← checkTrue
      "WH1a: the upgrade and version fields carry their required values"
      (containsBytes bytes (utf8 "Upgrade: websocket\r\n")
        && containsBytes bytes (utf8 "Connection: Upgrade\r\n")
        && containsBytes bytes (utf8 "Sec-WebSocket-Version: 13\r\n"))
    let key ← checkTrue
      "WH1a: the caller's key is bound exactly to Sec-WebSocket-Key"
      (hasField bytes "Sec-WebSocket-Key" sampleKey)
    let protocol ← checkTrue
      "WH1a: the selected protocol is bound exactly to Sec-WebSocket-Protocol"
      (hasField bytes "Sec-WebSocket-Protocol" sampleProtocol)
    let detector ← checkTrue
      "WH1a control: the protocol-field detector matches when the field is present"
      (containsBytes bytes protocolFieldMarker)
    pure (complete && target && host && upgrade && key && protocol && detector)

/-- Without a selected protocol the complete head still carries every required field and no
`Sec-WebSocket-Protocol` field, which is asserted with the same detector the affirmative control
above exercises. -/
def checkRenderWithoutProtocol : IO Bool := do
  match renderRequest handshakeUrl sampleKey with
  | .error error => do
    reportFailure "WH1b: renderRequest without a selected protocol renders a head"
      s!"expected a request head, got the refusal {repr error}"
    pure false
  | .ok bytes => do
    let complete ← checkEqBytes
      "WH1b: the complete request head without a selected protocol binds the URL, authority and key"
      (requestHead none) bytes
    let required ← checkTrue
      "WH1b: the request still carries Upgrade, Connection, the key and version 13"
      (containsBytes bytes (utf8 "Upgrade: websocket\r\n")
        && containsBytes bytes (utf8 "Connection: Upgrade\r\n")
        && hasField bytes "Sec-WebSocket-Key" sampleKey
        && containsBytes bytes (utf8 "Sec-WebSocket-Version: 13\r\n"))
    let absent ← checkTrue
      "WH1b: the request carries no Sec-WebSocket-Protocol field"
      (!containsBytes bytes protocolFieldMarker)
    pure (complete && required && absent)

/-! ## Accepted response -/

/-- A correct `101`, using RFC 6455's sample key and accept value with an exact protocol echo, is
accepted. -/
def checkAcceptedHandshake : IO Bool := do
  match (← responseOf? "WH2: the accepted 101 fixture is constructible" 101
      (acceptedFields (some sampleProtocol))) with
  | some response =>
    checkAccepted
      "WH2: a correct 101 with the RFC 6455 sample key and accept value is accepted"
      (some sampleProtocol) response
  | none => pure false

/-! ## Accept value mismatch -/

/-- A wrong accept value is exactly `acceptMismatch`, with the correct accepted response beside
it as its control. -/
def checkWrongAccept : IO (Bool × Bool) :=
  refusalCase
    "WH3: a wrong Sec-WebSocket-Accept value is exactly acceptMismatch"
    "WH3 control: the correct accept value beside it is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", "AAAAAAAAAAAAAAAAAAAAAAAAAAA="),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    (.acceptMismatch sampleAccept "AAAAAAAAAAAAAAAAAAAAAAAAAAA=")
    101 (acceptedFields (some sampleProtocol))

/-! ## Missing fields -/

def checkMissingUpgrade : IO (Bool × Bool) :=
  refusalCase
    "WH4a: omitting Upgrade is exactly missingUpgrade"
    "WH4a control: the same response with Upgrade present is accepted"
    (some sampleProtocol) 101
    #[("Connection", "Upgrade"), ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    .missingUpgrade 101 (acceptedFields (some sampleProtocol))

def checkMissingConnection : IO (Bool × Bool) :=
  refusalCase
    "WH4b: omitting Connection is exactly missingConnection"
    "WH4b control: the same response with Connection present is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocket"), ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    .missingConnection 101 (acceptedFields (some sampleProtocol))

def checkMissingAccept : IO (Bool × Bool) :=
  refusalCase
    "WH4c: omitting Sec-WebSocket-Accept is exactly missingAccept"
    "WH4c control: the same response with Sec-WebSocket-Accept present is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    .missingAccept 101 (acceptedFields (some sampleProtocol))

def checkMissingSubprotocol : IO (Bool × Bool) :=
  refusalCase
    "WH4d: omitting the selected Sec-WebSocket-Protocol is exactly missingSubprotocol"
    "WH4d control: the same response with the selected protocol present is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", sampleAccept)]
    .missingSubprotocol 101 (acceptedFields (some sampleProtocol))

/-! ## Duplicated fields -/

def checkDuplicateUpgrade : IO (Bool × Bool) :=
  refusalCase
    "WH5a: two Upgrade fields are exactly duplicateUpgrade 2"
    "WH5a control: a single Upgrade field is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocket"), ("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    (.duplicateUpgrade 2) 101 (acceptedFields (some sampleProtocol))

def checkDuplicateConnection : IO (Bool × Bool) :=
  refusalCase
    "WH5b: two Connection fields are exactly duplicateConnection 2"
    "WH5b control: a single Connection field is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocket"), ("Connection", "Upgrade"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    (.duplicateConnection 2) 101 (acceptedFields (some sampleProtocol))

def checkDuplicateAccept : IO (Bool × Bool) :=
  refusalCase
    "WH5c: two Sec-WebSocket-Accept fields are exactly duplicateAccept 2"
    "WH5c control: a single Sec-WebSocket-Accept field is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", sampleAccept), ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    (.duplicateAccept 2) 101 (acceptedFields (some sampleProtocol))

def checkDuplicateSubprotocol : IO (Bool × Bool) :=
  refusalCase
    "WH5d: two selected Sec-WebSocket-Protocol fields are exactly duplicateSubprotocol 2"
    "WH5d control: a single selected protocol field is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", sampleProtocol),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    (.duplicateSubprotocol 2) 101 (acceptedFields (some sampleProtocol))

/-! ## Status and protocol selection -/

def checkWrongStatus : IO (Bool × Bool) :=
  refusalCase
    "WH6: a non-101 status with otherwise valid fields is exactly wrongStatus 200"
    "WH6 control: the same fields with a 101 status are accepted"
    (some sampleProtocol) 200 (acceptedFields (some sampleProtocol))
    (.wrongStatus { code := 200 }) 101 (acceptedFields (some sampleProtocol))

def checkSubprotocolMismatch : IO (Bool × Bool) :=
  refusalCase
    "WH7: a peer-selected protocol other than the requested one is exactly subprotocolMismatch"
    "WH7 control: an exact chat echo is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", "superchat")]
    (.subprotocolMismatch sampleProtocol "superchat")
    101 (acceptedFields (some sampleProtocol))

/-! ## SHA-1 vectors -/

def hexUpper (bytes : ByteArray) : String :=
  let digits := "0123456789ABCDEF".toList.toArray
  String.ofList (bytes.toList.flatMap fun byte =>
    let n := byte.toNat
    [digits[n / 16]!, digits[n % 16]!])

/-- The public digest matches NIST's `abc` and 56-byte samples. -/
def checkSha1Vectors : IO Bool := do
  let abc ← checkEq
    "WH8a: SHA-1 of abc is A9993E364706816ABA3E25717850C26C9CD0D89D"
    "A9993E364706816ABA3E25717850C26C9CD0D89D"
    (hexUpper (Http.WebSocket.Sha1.sha1 (utf8 "abc")))
  let long ← checkEq
    "WH8b: SHA-1 of the 56-byte NIST sample is 84983E441C3BD26EBAAE4AA1F95129E5E54670F1"
    "84983E441C3BD26EBAAE4AA1F95129E5E54670F1"
    (hexUpper (Http.WebSocket.Sha1.sha1
      (utf8 "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq")))
  pure (abc && long)

/-! ## Other upgrade and connection values -/

def checkUpgradeNotWebsocket : IO (Bool × Bool) :=
  refusalCase
    "WH15: an Upgrade value other than websocket is exactly upgradeNotWebsocket"
    "WH15 control: Upgrade: websocket is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocketx"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    (.upgradeNotWebsocket "websocketx") 101 (acceptedFields (some sampleProtocol))

def checkConnectionNotUpgrade : IO (Bool × Bool) :=
  refusalCase
    "WH16: a Connection value without the Upgrade token is exactly connectionNotUpgrade"
    "WH16 control: Connection: keep-alive, Upgrade is accepted"
    (some sampleProtocol) 101
    #[("Upgrade", "websocket"), ("Connection", "keep-alive, upgradeish"),
      ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    (.connectionNotUpgrade "keep-alive, upgradeish")
    101
    #[("Upgrade", "websocket"), ("Connection", "keep-alive, Upgrade"),
      ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", sampleProtocol)]

def checkUnexpectedSubprotocol : IO (Bool × Bool) :=
  refusalCase
    "WH17: a protocol field when the caller requested none is exactly unexpectedSubprotocol"
    "WH17 control: a response with no protocol field is accepted when the caller requested none"
    none 101
    #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", sampleAccept),
      ("Sec-WebSocket-Protocol", sampleProtocol)]
    (.unexpectedSubprotocol sampleProtocol) 101 (acceptedFields none)

/-! ## Optional whitespace around the accept value -/

/-- A directly constructed accept value with surrounding SP/HTAB is accepted: the comparison
trims only HTTP optional whitespace. -/
def checkDirectOwsAccept : IO Bool := do
  let owsAccept := " \t" ++ sampleAccept ++ "\t "
  match (← responseOf? "WH18: the OWS accept fixture is constructible" 101
      #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
        ("Sec-WebSocket-Accept", owsAccept)]) with
  | some response =>
    checkAccepted
      "WH18: a directly constructed accept value with surrounding SP/HTAB is accepted after trimming only optional whitespace"
      none response
  | none => pure false

/-- The raw head the parser case reads: a valid `101` whose accept value carries surrounding
SP/HTAB. -/
def owsAcceptHead : ByteArray :=
  utf8 s!"HTTP/1.1 101 Switching Protocols\r\n\
    Upgrade: websocket\r\n\
    Connection: Upgrade\r\n\
    Sec-WebSocket-Accept: \t{sampleAccept} \t\r\n\r\n"

/-- The parser and the validator agree: a raw head parsed by `Http.Wire.parseResponseHead` whose
accept value carries surrounding optional whitespace is accepted for the same computed value. -/
def checkParsedOwsAccept : IO Bool := do
  match Http.Wire.parseResponseHead {} owsAcceptHead with
  | .error error => do
    reportFailure "WH19: a raw 101 head with an OWS-wrapped accept value parses"
      s!"expected a parsed head, got {repr error}"
    pure false
  | .ok (head, rest) => do
    let remainder ← checkEqBytes
      "WH19: the raw 101 head ends at its terminating empty line"
      ByteArray.empty rest
    let accepted ← checkAccepted
      "WH19: the parsed status and fields are accepted for the same computed accept value"
      none { version := head.version, status := head.status, headers := head.headers }
    pure (remainder && accepted)

/-- A response constructed at a chosen HTTP version from a status code and field pairs, using the
same fixture-header reporting as `responseOf?`. -/
def responseAtVersionOf? (label : String) (version : Version) (code : Nat)
    (pairs : Array (String × String)) : IO (Option Response) := do
  match pairs.toList.mapM (fun (name, value) => Header.of? name value) with
  | .error error => do
    reportFailure label s!"a fixture header was refused: {repr error}"
    pure none
  | .ok headers =>
    pure (some { version := version, status := { code := code }, headers := headers.toArray })

/-! ## Response version -/

/-- A response whose status, handshake fields and accept value are exactly the accepted fixture's,
but whose HTTP version is 1.0, is refused before acceptance; the HTTP/1.1 variant differing only
by version is accepted in the same invocation. -/
def checkHttp10ResponseRefused : IO (Bool × Bool) := do
  let http10 : Version := { major := 1, minor := some 0 }
  let refused ←
    match (← responseAtVersionOf?
        "WH20: the HTTP/1.0 refusal fixture is constructible" http10 101
        (acceptedFields (some sampleProtocol))) with
    | some response =>
      checkRefused
        "WH20: a valid 101 with every handshake field correct but an HTTP/1.0 response version is refused"
        (some sampleProtocol) response
    | none => pure false
  let control ←
    match (← responseAtVersionOf?
        "WH20 control: the HTTP/1.1 acceptance fixture is constructible" Version.http11 101
        (acceptedFields (some sampleProtocol))) with
    | some response =>
      checkAccepted
        "WH20 control: the same valid 101 at HTTP/1.1 is accepted"
        (some sampleProtocol) response
    | none => pure false
  pure (refused, control)

end WebSocketCheck

open WebSocketCheck

def main : IO Unit := do
  let mut allOk := true
  let mut controlsOk := true

  allOk := (← checkRenderWithProtocol) && allOk
  allOk := (← checkRenderWithoutProtocol) && allOk
  allOk := (← checkAcceptedHandshake) && allOk

  let wh3 ← checkWrongAccept
  allOk := wh3.1 && allOk
  controlsOk := wh3.2 && controlsOk

  let wh4a ← checkMissingUpgrade
  allOk := wh4a.1 && allOk
  controlsOk := wh4a.2 && controlsOk

  let wh4b ← checkMissingConnection
  allOk := wh4b.1 && allOk
  controlsOk := wh4b.2 && controlsOk

  let wh4c ← checkMissingAccept
  allOk := wh4c.1 && allOk
  controlsOk := wh4c.2 && controlsOk

  let wh4d ← checkMissingSubprotocol
  allOk := wh4d.1 && allOk
  controlsOk := wh4d.2 && controlsOk

  let wh5a ← checkDuplicateUpgrade
  allOk := wh5a.1 && allOk
  controlsOk := wh5a.2 && controlsOk

  let wh5b ← checkDuplicateConnection
  allOk := wh5b.1 && allOk
  controlsOk := wh5b.2 && controlsOk

  let wh5c ← checkDuplicateAccept
  allOk := wh5c.1 && allOk
  controlsOk := wh5c.2 && controlsOk

  let wh5d ← checkDuplicateSubprotocol
  allOk := wh5d.1 && allOk
  controlsOk := wh5d.2 && controlsOk

  let wh6 ← checkWrongStatus
  allOk := wh6.1 && allOk
  controlsOk := wh6.2 && controlsOk

  let wh7 ← checkSubprotocolMismatch
  allOk := wh7.1 && allOk
  controlsOk := wh7.2 && controlsOk

  allOk := (← checkSha1Vectors) && allOk

  let wh15 ← checkUpgradeNotWebsocket
  allOk := wh15.1 && allOk
  controlsOk := wh15.2 && controlsOk

  let wh16 ← checkConnectionNotUpgrade
  allOk := wh16.1 && allOk
  controlsOk := wh16.2 && controlsOk

  let wh17 ← checkUnexpectedSubprotocol
  allOk := wh17.1 && allOk
  controlsOk := wh17.2 && controlsOk

  allOk := (← checkDirectOwsAccept) && allOk
  allOk := (← checkParsedOwsAccept) && allOk

  let wh20 ← checkHttp10ResponseRefused
  allOk := wh20.1 && allOk
  controlsOk := wh20.2 && controlsOk

  let controls ←
    if controlsOk then do
      IO.println "PASS WH9: every refusal has a valid accepted response beside it, using the same detector"
      pure true
    else do
      reportFailure "WH9: every refusal has a valid accepted response beside it"
        "at least one refusal's accepted control was refused"
      pure false
  allOk := controls && allOk

  if allOk then
    IO.println "websocket handshake check: all assertions passed"
  else
    throw (IO.userError "websocket handshake check: at least one assertion failed")

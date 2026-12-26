/-
  Behavior contract for the TLS server-name override on the TransportStd parity surface.

  Actor: a Lean caller using the public `TransportStd` direct routes (`exchange`, `openExchange`,
  `connect`, `Connection.start`, `H2Carrier.connect`, `Negotiation.configure`/`open`), the
  documented `TransportStd.InternalTesting.exchangeWith`/`connectWith` setup seam for resolver
  observation, and the public `TransportStd.Client` facade, against a check-owned loopback TLS
  peer (`TlsServerNamePeer.c`) bound only to `127.0.0.1`.

  Boundary: public call return values and exact typed errors (`TransportStd.Error`, `Tls.Error`,
  `TransportStd.H2Carrier.ConnectError`, `TransportStd.Negotiation.Error`,
  `TransportStd.ConnectionError`, `Http.Session.Failure`, `TransportStd.Client.Error`), the
  peer's accepted-connection count, parsed request-head octets and `Host` header, observed SNI,
  ALPN and client-certificate subject, and the seam resolver's recorded lookup hosts.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; nonzero exit on any FAIL):
   1. direct-exchange-override-success (with companion seam resolver record)
   2. direct-open-exchange-override-success
   3. direct-connect-override-success (with companion seam connectWith resolver record)
   4. direct-h2carrier-connect-override-success
   5. direct-negotiation-preserves-override
   6. direct-no-override-hostname-mismatch
   7. direct-wrong-override-hostname-mismatch
   8. direct-untrusted-ca-refusal
   9. direct-invalid-override-setup
  10. direct-mtls-identity-preserved
  11. direct-default-none-preserved
  12. client-negotiate-override-success
  13. client-http1-override-success
  14. client-no-override-hostname-mismatch
  15. client-wrong-override-hostname-mismatch
  16. client-untrusted-ca-refusal
  17. client-invalid-override-setup
  18. client-mtls-preserved
  19. client-default-none-preserved

  Run from the package directory after generating the runtime certificates and compiling the
  peer into a temporary artifact directory:
    TRANSPORT_STD_TLS_SERVER_NAME_PEER=<peer> \
    TRANSPORT_STD_TLS_SERVER_NAME_CERTS=<certs> \
    lake exe transport-std-tls-server-name-contract
-/
import Std.Async
import Http.Client.Config
import Http.Protocol
import Http.Session
import Http.Value
import Tls
import TransportStd
import TransportStd.Client
import TransportStd.Error
import TransportStd.Negotiation

open Http

namespace TlsServerNameContract

/-! ## Reporting helpers -/

def finishRow (label : String) (failures : List String) : IO Bool := do
  match failures with
  | [] => do
      IO.println s!"PASS {label}"
      pure true
  | fs => do
      IO.println s!"FAIL {label}: {String.intercalate "; " fs}"
      pure false

def checkEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α)
    (failures : List String) : List String :=
  if expected == actual then failures
  else failures ++ [s!"{label}: expected {repr expected}, got {repr actual}"]

def checkTrue (label : String) (condition : Bool) (failures : List String) : List String :=
  if condition then failures
  else failures ++ [s!"{label}: condition was false"]

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none => s!"<{bytes.size} octets>"

def checkBytesEq (label : String) (expected actual : ByteArray) (failures : List String) :
    List String :=
  if expected == actual then failures
  else failures ++ [s!"{label}: expected {describeBytes expected}, got {describeBytes actual}"]

def utf8 (text : String) : ByteArray := text.toUTF8

/-- The body the peer answers for `path`: the request target without its leading `/`. -/
def pathBody (path : String) : ByteArray :=
  match path.dropPrefix? "/" with
  | some rest => utf8 rest.toString
  | none => utf8 path

/-! ## Loopback peer -/

structure Peer where
  port : Nat
  nextLine : IO String
  sendLine : String → IO Unit
  stop : IO Unit

def readLineFrom (handle : IO.FS.Handle) (limit : Nat) : IO String := do
  let mut bytes : Array UInt8 := #[]
  let mut go := true
  while go && bytes.size < limit do
    let chunk ← handle.read 1
    if chunk.size == 0 then
      go := false
    else if chunk.get! 0 == 10 then
      go := false
    else
      bytes := bytes.push (chunk.get! 0)
  pure (String.fromUTF8? (ByteArray.mk bytes) |>.getD "")

def startPeer (executable : String) (args : Array String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := args
    stdin := .piped
    stdout := .piped
    stderr := .inherit }
  let line ← readLineFrom child.stdout 128
  let text := line.trimAscii.toString
  let port? : Option Nat :=
    if text.startsWith "PORT " then (text.drop 5).toString.toNat? else none
  match port? with
  | some port => do
      let readyLine ← readLineFrom child.stdout 128
      let readyText := readyLine.trimAscii.toString
      unless readyText == "LISTENING" do
        try child.kill catch _ => pure ()
        throw (IO.userError s!"peer printed {reprStr readyText} instead of LISTENING")
      let stopped ← Std.Mutex.new false
      let nextLine : IO String := do
        let line ← readLineFrom child.stdout 131072
        pure line.trimAscii.toString
      let sendLine : String → IO Unit := fun text => do
        child.stdin.putStr (text ++ "\n")
        child.stdin.flush
      let stop : IO Unit := do
        let first ← stopped.atomically do
          let already ← get
          if already then pure false else do
            set true
            pure true
        if first then do
          try child.kill catch _ => pure ()
          try
            let _ ← child.wait
            pure ()
          catch _ => pure ()
      pure { port, nextLine, sendLine, stop }
  | none => do
      try child.kill catch _ => pure ()
      throw (IO.userError s!"peer printed {reprStr text} instead of PORT")

def withPeer (executable certsDir : String) (extraArgs : Array String := #[])
    (body : Peer → IO (List String)) : IO (List String) := do
  let args := #["--cert", certsDir ++ "/server.crt", "--key", certsDir ++ "/server.key"]
    ++ extraArgs
  try
    let peer ← startPeer executable args
    let result ←
      try body peer
      catch error => pure [s!"peer body threw: {error}"]
    peer.stop
    pure result
  catch error => pure [s!"peer start failed: {error}"]

structure Snapshot where
  accepts : Nat := 0
  requests : Nat := 0
  requestBytes : Nat := 0
  lines : List String := []

def parseNatAfter (line : String) (tag : String) : Option Nat :=
  match line.dropPrefix? tag with
  | some rest => rest.toString.trimAscii.toString.toNat?
  | none => none

partial def snapshotLoop (peer : Peer) (accepts requests bytes : Option Nat)
    (lines : List String) (fuel : Nat) : IO (Except String Snapshot) := do
  if fuel == 0 then pure (.error "no COUNT_END line from peer")
  else
    let line ← peer.nextLine
    if line == "COUNT_END" then
      match accepts, requests, bytes with
      | some accepts, some requests, some bytes =>
          pure (.ok { accepts, requests, requestBytes := bytes, lines := lines })
      | _, _, _ => pure (.error "incomplete COUNT response from peer")
    else
      let accepts :=
        match parseNatAfter line "ACCEPT_COUNT " with
        | some value => some value
        | none => accepts
      let requests :=
        match parseNatAfter line "REQUEST_COUNT " with
        | some value => some value
        | none => requests
      let bytes :=
        match parseNatAfter line "REQUEST_BYTES " with
        | some value => some value
        | none => bytes
      snapshotLoop peer accepts requests bytes (lines ++ [line]) (fuel - 1)

def peerSnapshot (peer : Peer) : IO (Except String Snapshot) := do
  peer.sendLine "COUNT"
  snapshotLoop peer none none none [] 256

def linesWithPrefix (lines : List String) (tag : String) : List String :=
  lines.filterMap fun line =>
    match line.dropPrefix? tag with
    | some rest => some rest.toString
    | none => none

def hexValue? (character : Char) : Option UInt8 :=
  let value := character.toNat
  if 48 ≤ value && value ≤ 57 then some (UInt8.ofNat (value - 48))
  else if 97 ≤ value && value ≤ 102 then some (UInt8.ofNat (value - 87))
  else if 65 ≤ value && value ≤ 70 then some (UInt8.ofNat (value - 55))
  else none

def decodeHex (text : String) : Option ByteArray :=
  let rec go (characters : List Char) (bytes : ByteArray) : Option ByteArray :=
    match characters with
    | [] => some bytes
    | high :: low :: rest => do
        let high ← hexValue? high
        let low ← hexValue? low
        go rest (bytes.push (high * 16 + low))
    | _ => none
  go text.toList ByteArray.empty

def headBlobs (snapshot : Snapshot) : List ByteArray :=
  (linesWithPrefix snapshot.lines "HEAD ").filterMap decodeHex

def headFieldValues (head : ByteArray) (name : String) : List String :=
  let text := String.fromUTF8? head |>.getD ""
  (text.splitOn "\r\n").filterMap fun line =>
    match line.splitOn ":" with
    | field :: value :: rest =>
        if field.trimAscii.toString.toLower == name.toLower then
          some (String.intercalate ":" (value :: rest)).trimAscii.toString
        else none
    | _ => none

def headRequestLine (head : ByteArray) : String :=
  let text := String.fromUTF8? head |>.getD ""
  (text.splitOn "\r\n").head?.getD ""

def checkHead (head : ByteArray) (path : String) (expectedHost : String)
    (failures : List String) : List String :=
  let failures := checkEq "request line" (s!"GET {path} HTTP/1.1") (headRequestLine head) failures
  checkEq "Host header" [expectedHost] (headFieldValues head "host") failures

def checkPeerHead (snapshot : Snapshot) (path : String) (expectedHost : String)
    (failures : List String) : List String :=
  match headBlobs snapshot with
  | [] => failures ++ ["peer observed no request head"]
  | [head] => checkHead head path expectedHost failures
  | heads =>
      failures ++ [s!"peer observed {heads.length} request heads instead of one"]

def sniLines (snapshot : Snapshot) : List String := linesWithPrefix snapshot.lines "SNI "

def alpnLines (snapshot : Snapshot) : List String := linesWithPrefix snapshot.lines "ALPN "

def subjectLines (snapshot : Snapshot) : List String := linesWithPrefix snapshot.lines "SUBJECT "

/-! ## Exchange draining -/

structure Drain where
  status : Option Nat := none
  body : ByteArray := ByteArray.empty
  complete : Bool := false
  failure : Option TransportStd.Error := none

partial def drainExchange (exchange : TransportStd.Exchange) (fuel : Nat)
    (acc : Drain) : IO Drain := do
  if fuel == 0 then pure acc
  else
    match ← TransportStd.nextEvent exchange with
    | .error error => pure { acc with failure := some error }
    | .ok none => pure acc
    | .ok (some event) =>
        match event with
        | .head head =>
            drainExchange exchange (fuel - 1) { acc with status := some head.status.code }
        | .body bytes =>
            drainExchange exchange (fuel - 1) { acc with body := acc.body ++ bytes }
        | .trailers _ => drainExchange exchange (fuel - 1) acc
        | .complete =>
            let acc := { acc with complete := true }
            drainExchange exchange (fuel - 1) acc

def checkDrained (drained : Drain) (path : String) (failures : List String) :
    List String :=
  let failures :=
    match drained.failure with
    | some error => failures ++ [s!"response ended as {reprStr error}"]
    | none => failures
  let failures :=
    match drained.status with
    | some 200 => failures
    | some code => failures ++ [s!"status: expected 200, got {code}"]
    | none => failures ++ ["no response head arrived"]
  let failures := checkBytesEq "body" (pathBody path) drained.body failures
  checkTrue "response completed" drained.complete failures

def closeExchangeChecked (exchange : TransportStd.Exchange) (failures : List String) :
    IO (List String) := do
  match ← TransportStd.Exchange.close exchange with
  | .ok none => pure failures
  | .ok (some error) => pure (failures ++ [s!"exchange close note: {reprStr error}"])
  | .error error => pure (failures ++ [s!"exchange close refused: {reprStr error}"])

def closeConnectionChecked (connection : TransportStd.Connection) (failures : List String) :
    IO (List String) := do
  match ← TransportStd.Connection.close connection with
  | .ok none => pure failures
  | .ok (some error) => pure (failures ++ [s!"connection close note: {reprStr error}"])
  | .error error => pure (failures ++ [s!"connection close refused: {reprStr error}"])

/-! ## Shared values and the setup seam -/

def httpsRequest (host : String) (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "https", host, port := some port, path } }

def configFor (certsDir : String) (override : Option String)
    (caFile : Option String := none) : TransportStd.Config :=
  { tlsCaFile := caFile.getD (certsDir ++ "/ca.crt")
    tlsServerName := override }

def loopbackAddress (port : UInt16) : Std.Net.SocketAddress :=
  .v4 { addr := .ofParts 127 0 0 1, port }

def recordingHooks (hosts : IO.Ref (Array String)) :
    TransportStd.InternalTesting.SetupHooks where
  now := pure 0
  resolve := fun host _service port => do
    hosts.modify fun current => current.push host
    pure (.ok #[loopbackAddress port])
  connect := fun address => do
    try
      let socket ← Std.Async.TCP.Socket.Client.mk
      Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect socket address)
      pure (.ok socket)
    catch error =>
      pure (.error (.connectFailed s!"the loopback connect refused: {error}"))
  waitUntil := fun _instant =>
    throw (IO.userError "the seam wait selector is unused without a setup bound")

def refusingResolverHooks (hosts : IO.Ref (Array String)) :
    TransportStd.InternalTesting.SetupHooks where
  now := pure 0
  resolve := fun host _service _port => do
    hosts.modify fun current => current.push host
    pure (.error (.resolveFailed "the resolver was reached"))
  connect := fun _address =>
    pure (.error (.connectFailed "the connector was reached"))
  waitUntil := fun _instant =>
    throw (IO.userError "the seam wait selector is unused without a setup bound")

def recordedHosts (hosts : IO.Ref (Array String)) : IO (List String) := do
  pure (← hosts.get).toList

def expectExactError {α β : Type} [BEq α] [Repr α] (label : String)
    (expected : α) (result : Except α β) : List String :=
  match result with
  | .error actual => checkEq s!"{label} exact error" expected actual []
  | .ok _ => [s!"{label}: returned a value instead of {reprStr expected}"]

def invalidNames : List (String × String) :=
  let repeatChar (c : Char) (n : Nat) : String := String.ofList (List.replicate n c)
  let overlong : String :=
    String.ofList (List.replicate 63 'a' ++ ['.'] ++ List.replicate 63 'a' ++ ['.']
      ++ List.replicate 63 'a' ++ ['.'] ++ List.replicate 62 'a')
  [ ("empty", "")
  , ("space", " ")
  , ("nul", "a\u0000b")
  , ("non-ascii", "é")
  , ("leading-hyphen", "-bad")
  , ("trailing-hyphen", "bad-")
  , ("empty-label", "a..b")
  , ("trailing-dot", "a.b.")
  , ("label-64", repeatChar 'a' 64)
  , ("overlong-254", overlong)
  , ("ipv6", "::1")
  , ("slash", "a/b")
  , ("underscore", "a_b")
  ]

def opensslSubject (certPath : String) : IO String := do
  let output ← IO.Process.output {
    cmd := "openssl"
    args := #["x509", "-in", certPath, "-noout", "-subject", "-nameopt", "RFC2253"] }
  if output.exitCode != 0 then
    throw (IO.userError s!"openssl subject failed: {output.stderr.trimAscii.toString}")
  let text := output.stdout.trimAscii.toString
  match text.dropPrefix? "subject=" with
  | some subject => pure subject.toString
  | none => throw (IO.userError s!"openssl printed {reprStr text}")

/-! ## Row 1 - direct exchange override success and resolver seam -/

def exchangeSuccessRow (executable certsDir : String) : IO (List String) := do
  let production ← withPeer executable certsDir #[] fun peer => do
    let config := configFor certsDir (some "service.example.test")
    let request := httpsRequest "127.0.0.1" peer.port "/exchange-override"
    let mut failures : List String := []
    match ← TransportStd.exchange config request with
    | .error error => failures := failures ++ [s!"exchange ended as {reprStr error}"]
    | .ok exchange =>
        failures := checkDrained (← drainExchange exchange 4096 {}) request.url.path failures
        failures ← closeExchangeChecked exchange failures
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot "/exchange-override"
          s!"127.0.0.1:{peer.port}" failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
    pure failures
  let seam ← withPeer executable certsDir #[] fun peer => do
    let hosts ← IO.mkRef (#[] : Array String)
    let config := configFor certsDir (some "service.example.test")
    let request := httpsRequest "127.0.0.1" peer.port "/exchange-resolver"
    let mut failures : List String := []
    match ← TransportStd.InternalTesting.exchangeWith (recordingHooks hosts) config request with
    | .error error => failures := failures ++ [s!"seam exchange ended as {reprStr error}"]
    | .ok exchange =>
        failures := checkDrained (← drainExchange exchange 4096 {}) request.url.path failures
        failures ← closeExchangeChecked exchange failures
    failures := checkEq "seam resolver hosts" ["127.0.0.1"] (← recordedHosts hosts) failures
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot "/exchange-resolver"
          s!"127.0.0.1:{peer.port}" failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
    pure failures
  pure (production ++ seam)

/-! ## Row 2 - direct openExchange override success -/

def openExchangeSuccessRow (executable certsDir : String) : IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let config := configFor certsDir (some "service.example.test")
    let path := "/open-exchange-override"
    let request := httpsRequest "127.0.0.1" peer.port path
    let mut failures : List String := []
    match ← TransportStd.openExchange config request with
    | .error error => failures := failures ++ [s!"openExchange ended as {reprStr error}"]
    | .ok exchange =>
        failures := checkDrained (← drainExchange exchange 4096 {}) path failures
        failures ← closeExchangeChecked exchange failures
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot path s!"127.0.0.1:{peer.port}" failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
    pure failures

/-! ## Row 3 - direct connect override success and connectWith seam -/

def connectSuccessRow (executable certsDir : String) : IO (List String) := do
  let oneShot (make : Unit → IO (Except TransportStd.Error TransportStd.Connection))
      (path : String) (peer : Peer) : IO (List String) := do
    let request := httpsRequest "127.0.0.1" peer.port path
    let mut failures : List String := []
    match ← make () with
    | .error error => failures := failures ++ [s!"connect ended as {reprStr error}"]
    | .ok connection =>
        match ← TransportStd.Connection.start connection request with
        | .error error => failures := failures ++ [s!"start refused: {reprStr error}"]
        | .ok exchange =>
            failures := checkDrained (← drainExchange exchange 4096 {}) path failures
            failures ← closeExchangeChecked exchange failures
        failures ← closeConnectionChecked connection failures
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot path s!"127.0.0.1:{peer.port}" failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
    pure failures
  let production ← withPeer executable certsDir #[] fun peer =>
    oneShot (fun _ => TransportStd.connect (configFor certsDir (some "service.example.test"))
      (httpsRequest "127.0.0.1" peer.port "/connect-override")) "/connect-override" peer
  let seam ← withPeer executable certsDir #[] fun peer => do
    let hosts ← IO.mkRef (#[] : Array String)
    let path := "/connect-resolver"
    let failures ← oneShot (fun _ =>
        TransportStd.InternalTesting.connectWith (recordingHooks hosts)
          (configFor certsDir (some "service.example.test"))
          (httpsRequest "127.0.0.1" peer.port path)) path peer
    pure (failures ++
      checkEq "seam resolver hosts" ["127.0.0.1"] (← recordedHosts hosts) [])
  pure (production ++ seam)

/-! ## Row 4 - H2Carrier override success and refusals -/

def h2CarrierRow (executable certsDir : String) : IO (List String) := do
  let success ← withPeer executable certsDir #["--alpn", "h2"] fun peer => do
    let config := configFor certsDir (some "service.example.test")
    let request := httpsRequest "127.0.0.1" peer.port "/h2"
    let mut failures : List String := []
    match ← TransportStd.H2Carrier.connect config request with
    | .error error => failures := failures ++ [s!"H2Carrier.connect refused: {reprStr error}"]
    | .ok carrier =>
        match ← TransportStd.H2Carrier.close carrier with
        | .ok () => pure ()
        | .error error => failures := failures ++ [s!"H2Carrier.close refused: {reprStr error}"]
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkEq "peer SNI" ["service.example.test"] (sniLines snapshot) failures
        failures := checkEq "peer ALPN" ["h2"] (alpnLines snapshot) failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
    pure failures
  let noOverride ← withPeer executable certsDir #["--alpn", "h2"] fun peer => do
    let config := configFor certsDir none
    let request := httpsRequest "127.0.0.1" peer.port "/h2"
    let failures := expectExactError "H2Carrier no-override"
      (TransportStd.H2Carrier.ConnectError.setup (.tls .hostnameMismatch))
      (← TransportStd.H2Carrier.connect config request)
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "observed request bytes" 0 snapshot.requestBytes
          (checkEq "accepted connections" 1 snapshot.accepts failures))
  let invalid ← withPeer executable certsDir #["--alpn", "h2"] fun peer => do
    let config := configFor certsDir (some "a..b")
    let request := httpsRequest "127.0.0.1" peer.port "/h2"
    let failures := expectExactError "H2Carrier invalid-override"
      (TransportStd.H2Carrier.ConnectError.setup (.tls .setup))
      (← TransportStd.H2Carrier.connect config request)
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "observed request bytes" 0 snapshot.requestBytes
          (checkEq "observed requests" 0 snapshot.requests
            (checkEq "accepted connections" 0 snapshot.accepts failures)))
  pure (success ++ noOverride ++ invalid)

/-! ## Row 5 - Negotiation preserves the override -/

def negotiationRow (executable certsDir : String) : IO (List String) := do
  let http1Failures ← withPeer executable certsDir #[] fun peer => do
    let baseConfig := configFor certsDir (some "service.example.test")
    let path := "/negotiation-http1"
    let request := httpsRequest "127.0.0.1" peer.port path
    let mut failures : List String := []
    match TransportStd.Negotiation.plan baseConfig request with
    | .error refusal => failures := failures ++ [s!"plan refused: {reprStr refusal}"]
    | .ok plan =>
        let configured := TransportStd.Negotiation.configure baseConfig plan
        failures := checkEq "configure preserved tlsServerName" baseConfig.tlsServerName
          configured.tlsServerName failures
    let config := { baseConfig with protocol := .http1 }
    match ← TransportStd.Negotiation.open config request with
    | .error error => failures := failures ++ [s!"Negotiation.open refused: {reprStr error}"]
    | .ok (.exchange exchange) =>
        failures := checkDrained (← drainExchange exchange 4096 {}) path failures
        failures ← closeExchangeChecked exchange failures
    | .ok (.h2Carrier _) => failures := failures ++ ["Negotiation.open returned an h2Carrier"]
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot path s!"127.0.0.1:{peer.port}" failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
    pure failures
  let http2Failures ← withPeer executable certsDir #["--alpn", "h2"] fun peer => do
    let config := { configFor certsDir (some "service.example.test") with protocol := .http2 }
    let request := httpsRequest "127.0.0.1" peer.port "/negotiation-http2"
    let mut failures : List String := []
    match ← TransportStd.Negotiation.open config request with
    | .error error => failures := failures ++ [s!"Negotiation.open refused: {reprStr error}"]
    | .ok (.exchange exchange) =>
        failures := failures ++ ["Negotiation.open returned an exchange instead of an h2Carrier"]
        failures ← closeExchangeChecked exchange failures
    | .ok (.h2Carrier carrier) =>
        match ← TransportStd.H2Carrier.close carrier with
        | .ok () => pure ()
        | .error error => failures := failures ++ [s!"H2Carrier.close refused: {reprStr error}"]
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkEq "peer SNI" ["service.example.test"] (sniLines snapshot) failures
        failures := checkEq "peer ALPN" ["h2"] (alpnLines snapshot) failures
    pure failures
  pure (http1Failures ++ http2Failures)

/-! ## Rows 6 and 7 - hostname mismatch refusals -/

def hostnameMismatchRow (executable certsDir : String) (override : Option String)
    (label : String) : IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let config := configFor certsDir override
    let request := httpsRequest "127.0.0.1" peer.port "/refused"
    let expected := TransportStd.Error.tls .hostnameMismatch
    let mut failures : List String := []
    failures := failures ++ expectExactError s!"{label} exchange" expected
      (← TransportStd.exchange config request)
    failures := failures ++ expectExactError s!"{label} openExchange" expected
      (← TransportStd.openExchange config request)
    failures := failures ++ expectExactError s!"{label} connect" expected
      (← TransportStd.connect config request)
    failures := failures ++ expectExactError s!"{label} H2Carrier"
      (TransportStd.H2Carrier.ConnectError.setup expected)
      (← TransportStd.H2Carrier.connect config request)
    let http1Config := { config with protocol := .http1 }
    failures := failures ++ expectExactError s!"{label} Negotiation http1"
      (TransportStd.Negotiation.Error.exchange expected)
      (← TransportStd.Negotiation.open http1Config request)
    let http2Config := { config with protocol := .http2 }
    failures := failures ++ expectExactError s!"{label} Negotiation http2"
      (TransportStd.Negotiation.Error.h2Carrier
        (TransportStd.H2Carrier.ConnectError.setup expected))
      (← TransportStd.Negotiation.open http2Config request)
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq s!"{label} observed request bytes" 0 snapshot.requestBytes
          (checkEq s!"{label} observed requests" 0 snapshot.requests failures))

/-! ## Row 8 - untrusted CA refusal -/

def untrustedCaRow (executable certsDir : String) : IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let config := configFor certsDir (some "service.example.test")
      (some (certsDir ++ "/untrusted-ca.crt"))
    let request := httpsRequest "127.0.0.1" peer.port "/untrusted"
    let expected := TransportStd.Error.tls .untrustedCa
    let mut failures : List String := []
    failures := failures ++ expectExactError "untrusted exchange" expected
      (← TransportStd.exchange config request)
    failures := failures ++ expectExactError "untrusted openExchange" expected
      (← TransportStd.openExchange config request)
    failures := failures ++ expectExactError "untrusted connect" expected
      (← TransportStd.connect config request)
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "observed request bytes" 0 snapshot.requestBytes
          (checkEq "observed requests" 0 snapshot.requests failures))

/-! ## Row 9 - invalid overrides refused before resolver and socket -/

def invalidOverrideRow (executable certsDir : String) : IO (List String) := do
  let production ← withPeer executable certsDir #[] fun peer => do
    let hosts ← IO.mkRef (#[] : Array String)
    let mut failures : List String := []
    for (name, value) in invalidNames do
      let config := configFor certsDir (some value)
      let request := httpsRequest "127.0.0.1" peer.port "/invalid"
      failures := failures ++ expectExactError s!"{name} exchange" (.tls .setup)
        (← TransportStd.exchange config request)
      failures := failures ++ expectExactError s!"{name} openExchange" (.tls .setup)
        (← TransportStd.openExchange config request)
      failures := failures ++ expectExactError s!"{name} connect" (.tls .setup)
        (← TransportStd.connect config request)
      failures := failures ++ expectExactError s!"{name} H2Carrier"
        (TransportStd.H2Carrier.ConnectError.setup (.tls .setup))
        (← TransportStd.H2Carrier.connect config request)
      let http1Config := { config with protocol := .http1 }
      failures := failures ++ expectExactError s!"{name} Negotiation http1"
        (TransportStd.Negotiation.Error.exchange (.tls .setup))
        (← TransportStd.Negotiation.open http1Config request)
      let http2Config := { config with protocol := .http2 }
      failures := failures ++ expectExactError s!"{name} Negotiation http2"
        (TransportStd.Negotiation.Error.h2Carrier
          (TransportStd.H2Carrier.ConnectError.setup (.tls .setup)))
        (← TransportStd.Negotiation.open http2Config request)
      -- Seam calls with a recording resolver: validation precedes resolution, so the log stays empty.
      failures := failures ++ expectExactError s!"{name} seam exchange" (.tls .setup)
        (← TransportStd.InternalTesting.exchangeWith (recordingHooks hosts) config request)
      failures := failures ++ expectExactError s!"{name} seam connect" (.tls .setup)
        (← TransportStd.InternalTesting.connectWith (recordingHooks hosts) config request)
    failures := checkEq "seam resolver hosts" ([] : List String) (← recordedHosts hosts) failures
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "observed request bytes" 0 snapshot.requestBytes
          (checkEq "observed requests" 0 snapshot.requests
            (checkEq "accepted connections" 0 snapshot.accepts failures)))
  let unresolved ← withPeer executable certsDir #[] fun peer => do
    let hosts ← IO.mkRef (#[] : Array String)
    let config := configFor certsDir (some "a..b")
    let request := httpsRequest "unresolvable.example.invalid" peer.port "/invalid-host"
    let mut failures : List String := []
    failures := failures ++ expectExactError "unresolvable exchange" (.tls .setup)
      (← TransportStd.exchange config request)
    failures := failures ++ expectExactError "unresolvable openExchange" (.tls .setup)
      (← TransportStd.openExchange config request)
    failures := failures ++ expectExactError "unresolvable connect" (.tls .setup)
      (← TransportStd.connect config request)
    failures := failures ++ expectExactError "unresolvable seam exchange" (.tls .setup)
      (← TransportStd.InternalTesting.exchangeWith (refusingResolverHooks hosts) config request)
    failures := failures ++ expectExactError "unresolvable seam connect" (.tls .setup)
      (← TransportStd.InternalTesting.connectWith (refusingResolverHooks hosts) config request)
    failures := checkEq "unresolvable seam resolver hosts" ([] : List String)
      (← recordedHosts hosts) failures
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "unresolvable observed request bytes" 0 snapshot.requestBytes
          (checkEq "unresolvable accepted connections" 0 snapshot.accepts failures))
  pure (production ++ unresolved)

/-! ## Row 10 - mTLS identity preserved -/

def mtlsRow (executable certsDir : String) : IO (List String) := do
  let expectedSubject ← opensslSubject (certsDir ++ "/client.crt")
  let strictArgs := #["--require-client", "--client-ca", certsDir ++ "/client-ca.crt"]
  let identityFailures ← withPeer executable certsDir strictArgs fun peer => do
    let config := { configFor certsDir (some "service.example.test") with
      tlsClientCertFile := some (certsDir ++ "/client.crt")
      tlsClientKeyFile := some (certsDir ++ "/client.key") }
    let path := "/mtls"
    let request := httpsRequest "127.0.0.1" peer.port path
    let mut failures : List String := []
    match ← TransportStd.exchange config request with
    | .error error => failures := failures ++ [s!"identified exchange ended as {reprStr error}"]
    | .ok exchange =>
        failures := checkDrained (← drainExchange exchange 4096 {}) path failures
        failures ← closeExchangeChecked exchange failures
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot path s!"127.0.0.1:{peer.port}" failures
        failures := checkEq "peer SNI" ["service.example.test"] (sniLines snapshot) failures
        failures := checkEq "peer-observed client subject" [expectedSubject]
          (subjectLines snapshot) failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
    pure failures
  let missingFailures ← withPeer executable certsDir strictArgs fun peer => do
    let config := configFor certsDir (some "service.example.test")
    let request := httpsRequest "127.0.0.1" peer.port "/mtls-missing"
    let mut failures : List String := []
    match ← TransportStd.exchange config request with
    | .error error =>
        failures := checkEq "missing-identity exact error"
          (TransportStd.Error.tls .clientIdentityRequired) error failures
    | .ok exchange =>
        match ← TransportStd.nextEvent exchange with
        | .error error =>
            failures := checkEq "missing-identity first-pull exact error"
              (TransportStd.Error.tls .clientIdentityRequired) error failures
        | .ok none =>
            failures := failures ++ ["missing-identity exchange ended without a typed refusal"]
        | .ok (some _) =>
            failures := failures ++ ["missing-identity exchange delivered an event instead of refusal"]
        let _ ← TransportStd.Exchange.close exchange
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "missing-identity observed request bytes" 0 snapshot.requestBytes
          (checkEq "missing-identity observed requests" 0 snapshot.requests
            (checkEq "missing-identity accepted connections" 1 snapshot.accepts failures)))
  pure (identityFailures ++ missingFailures)

/-! ## Row 11 - default none preserved -/

def defaultNoneRow (executable certsDir : String) : IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let config := configFor certsDir none
    let path := "/default-none"
    let request := httpsRequest "localhost" peer.port path
    let mut failures : List String := []
    match ← TransportStd.exchange config request with
    | .error error => failures := failures ++ [s!"default-none exchange ended as {reprStr error}"]
    | .ok exchange =>
        failures := checkDrained (← drainExchange exchange 4096 {}) path failures
        failures ← closeExchangeChecked exchange failures
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot path s!"localhost:{peer.port}" failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
    pure failures

/-! ## Client rows 12-19 -/

def clientConfigFor (certsDir : String) (originUrl : Url)
    (protocol : Http.Protocol.Preference) (override : Option String)
    (caFile : String := "")
    (identity : Option Http.Client.ClientIdentity := none) :
    IO TransportStd.Client.Config := do
  let ca := if caFile == "" then certsDir ++ "/ca.crt" else caFile
  match Http.Client.DestinationConfig.ofUrl? originUrl with
  | none => throw (IO.userError s!"no destination for {originUrl.render}")
  | some base =>
      let destination := { base with
        protocol := protocol
        retry := { maxAttempts := 1 }
        tls := { verification := { caFile := some ca }
                 clientIdentity := identity
                 serverName := override } }
      pure { destination := destination }

def runClient (config : TransportStd.Client.Config) (request : Request) :
    IO (Except (Http.Session.Failure TransportStd.Client.Error) Response) := do
  let client ←
    match ← TransportStd.Client.Client.new config with
    | .ok client => pure client
    | .error error => throw (IO.userError s!"Client.new refused: {reprStr error}")
  let outcome ← TransportStd.Client.Client.run client request
  let _ ← TransportStd.Client.Client.close client
  pure outcome

def checkResponse (response : Response) (path : String) (failures : List String) :
    List String :=
  let failures := checkEq "status" 200 response.status.code failures
  checkBytesEq "body" (pathBody path) response.body failures

def isResolveFailure : Http.Session.Failure TransportStd.Client.Error → Bool
  | .transport (.transport (.resolveFailed _)) => true
  | _ => false

def clientSuccessRow (executable certsDir : String)
    (protocol : Http.Protocol.Preference) (path : String) : IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let origin : Url :=
      { scheme := "https", host := "127.0.0.1", port := some peer.port, path := "/" }
    let config ← clientConfigFor certsDir origin protocol (some "service.example.test")
    let request := httpsRequest "127.0.0.1" peer.port path
    let mut failures : List String := []
    match ← runClient config request with
    | .error failure => failures := failures ++ [s!"run ended as {reprStr failure}"]
    | .ok response => failures := checkResponse response path failures
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot path s!"127.0.0.1:{peer.port}" failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
    pure failures

def clientRefusalRow (executable certsDir : String) (override : Option String)
    (caFile : String) (expected : Http.Session.Failure TransportStd.Client.Error) :
    IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let origin : Url :=
      { scheme := "https", host := "127.0.0.1", port := some peer.port, path := "/" }
    let config ← clientConfigFor certsDir origin .negotiate override caFile
    let request := httpsRequest "127.0.0.1" peer.port "/client-refused"
    let mut failures : List String := []
    match ← runClient config request with
    | .error actual => failures := checkEq "exact failure" expected actual failures
    | .ok response =>
        failures := failures ++ [s!"returned a response instead of refusal: status {response.status.code}"]
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "observed request bytes" 0 snapshot.requestBytes
          (checkEq "observed requests" 0 snapshot.requests failures))

def clientNegotiateRow (executable certsDir : String) : IO (List String) := do
  let success ← clientSuccessRow executable certsDir .negotiate "/client-negotiate"
  let control ← withPeer executable certsDir #[] fun peer => do
    let origin : Url :=
      { scheme := "https", host := "unresolvable.example.invalid", port := some peer.port,
        path := "/" }
    let config ← clientConfigFor certsDir origin .negotiate (some "service.example.test")
    let request := httpsRequest "unresolvable.example.invalid" peer.port "/client-unresolvable"
    let mut failures : List String := []
    match ← runClient config request with
    | .error failure =>
        unless isResolveFailure failure do
          failures := failures ++
            [s!"expected Failure.transport (.transport (.resolveFailed _)), got {reprStr failure}"]
    | .ok response =>
        failures := failures ++ [s!"unresolvable host returned status {response.status.code}"]
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "unresolvable accepted connections" 0 snapshot.accepts failures)
  pure (success ++ control)

def clientInvalidRow (executable certsDir : String) : IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let origin : Url :=
      { scheme := "https", host := "127.0.0.1", port := some peer.port, path := "/" }
    let mut failures : List String := []
    for (name, value) in invalidNames do
      for protocol in [Http.Protocol.Preference.negotiate, .http1] do
        let config ← clientConfigFor certsDir origin protocol (some value)
        let request := httpsRequest "127.0.0.1" peer.port "/client-invalid"
        match ← runClient config request with
        | .error actual =>
            failures := failures ++ checkEq s!"{name} {reprStr protocol} exact failure"
              (.transport (.transport (.tls .setup))) actual []
        | .ok response =>
            failures := failures ++
              [s!"{name} {reprStr protocol}: returned status {response.status.code}"]
    let unresolvableOrigin : Url :=
      { scheme := "https", host := "unresolvable.example.invalid", port := some peer.port,
        path := "/" }
    let unresolvableConfig ← clientConfigFor certsDir unresolvableOrigin .negotiate (some "a..b")
    let unresolvableRequest :=
      httpsRequest "unresolvable.example.invalid" peer.port "/client-invalid-unresolvable"
    match ← runClient unresolvableConfig unresolvableRequest with
    | .error actual =>
        failures := failures ++ checkEq "unresolvable URL invalid override exact failure"
          (.transport (.transport (.tls .setup))) actual []
    | .ok response =>
        failures := failures ++
          [s!"unresolvable URL invalid override returned status {response.status.code}"]
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "observed request bytes" 0 snapshot.requestBytes
          (checkEq "observed requests" 0 snapshot.requests
            (checkEq "accepted connections" 0 snapshot.accepts failures)))

def clientMtlsRow (executable certsDir : String) : IO (List String) := do
  let expectedSubject ← opensslSubject (certsDir ++ "/client.crt")
  let strictArgs := #["--require-client", "--client-ca", certsDir ++ "/client-ca.crt"]
  let identityFailures ← withPeer executable certsDir strictArgs fun peer => do
    let origin : Url :=
      { scheme := "https", host := "127.0.0.1", port := some peer.port, path := "/" }
    let identity : Http.Client.ClientIdentity :=
      { certFile := certsDir ++ "/client.crt", keyFile := certsDir ++ "/client.key" }
    let config ← clientConfigFor certsDir origin .negotiate (some "service.example.test")
      (identity := some identity)
    let path := "/client-mtls"
    let request := httpsRequest "127.0.0.1" peer.port path
    let mut failures : List String := []
    match ← runClient config request with
    | .error failure => failures := failures ++ [s!"identified run ended as {reprStr failure}"]
    | .ok response => failures := checkResponse response path failures
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot path s!"127.0.0.1:{peer.port}" failures
        failures := checkEq "peer SNI" ["service.example.test"] (sniLines snapshot) failures
        failures := checkEq "peer-observed client subject" [expectedSubject]
          (subjectLines snapshot) failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
    pure failures
  let missingFailures ← withPeer executable certsDir strictArgs fun peer => do
    let origin : Url :=
      { scheme := "https", host := "127.0.0.1", port := some peer.port, path := "/" }
    let config ← clientConfigFor certsDir origin .negotiate (some "service.example.test")
    let request := httpsRequest "127.0.0.1" peer.port "/client-mtls-missing"
    let mut failures : List String := []
    match ← runClient config request with
    | .error failure =>
        -- Through the TransportStd client pool, the pre-existing
        -- TransportStd.Pool.finishExchangeFailure cleanup note takes precedence over the
        -- exchange's typed .clientIdentityRequired, so the public outcome is .tls .record.
        -- The identity-required cause itself is pinned at direct row 10 and WSS row 25.
        failures := checkEq "missing-identity exact failure"
          (.transport (.transport (.tls .record))) failure failures
    | .ok response =>
        failures := failures ++
          [s!"missing-identity returned status {response.status.code}"]
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "missing-identity observed request bytes" 0 snapshot.requestBytes
          (checkEq "missing-identity observed requests" 0 snapshot.requests
            (checkEq "missing-identity accepted connections" 1 snapshot.accepts failures)))
  pure (identityFailures ++ missingFailures)

def clientDefaultNoneRow (executable certsDir : String) : IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let origin : Url :=
      { scheme := "https", host := "localhost", port := some peer.port, path := "/" }
    let config ← clientConfigFor certsDir origin .negotiate none
    let path := "/client-default-none"
    let request := httpsRequest "localhost" peer.port path
    let mut failures : List String := []
    match ← runClient config request with
    | .error failure => failures := failures ++ [s!"default-none run ended as {reprStr failure}"]
    | .ok response => failures := checkResponse response path failures
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot path s!"localhost:{peer.port}" failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
    pure failures

end TlsServerNameContract

open TlsServerNameContract

def main (args : List String) : IO UInt32 := do
  let peer? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_STD_TLS_SERVER_NAME_PEER"
  let certs? ←
    match args with
    | _ :: certs :: _ => pure (some certs)
    | _ => IO.getEnv "TRANSPORT_STD_TLS_SERVER_NAME_CERTS"
  match peer?, certs? with
  | some executable, some certsDir => do
      let rows : List (String × IO (List String)) := [
        ("direct-exchange-override-success", exchangeSuccessRow executable certsDir),
        ("direct-open-exchange-override-success", openExchangeSuccessRow executable certsDir),
        ("direct-connect-override-success", connectSuccessRow executable certsDir),
        ("direct-h2carrier-connect-override-success", h2CarrierRow executable certsDir),
        ("direct-negotiation-preserves-override", negotiationRow executable certsDir),
        ("direct-no-override-hostname-mismatch",
          hostnameMismatchRow executable certsDir none "no-override"),
        ("direct-wrong-override-hostname-mismatch",
          hostnameMismatchRow executable certsDir (some "wrong.example.test") "wrong-override"),
        ("direct-untrusted-ca-refusal", untrustedCaRow executable certsDir),
        ("direct-invalid-override-setup", invalidOverrideRow executable certsDir),
        ("direct-mtls-identity-preserved", mtlsRow executable certsDir),
        ("direct-default-none-preserved", defaultNoneRow executable certsDir),
        ("client-negotiate-override-success", clientNegotiateRow executable certsDir),
        ("client-http1-override-success",
          clientSuccessRow executable certsDir .http1 "/client-http1"),
        ("client-no-override-hostname-mismatch",
          clientRefusalRow executable certsDir none ""
            (.transport (.transport (.tls .hostnameMismatch)))),
        ("client-wrong-override-hostname-mismatch",
          clientRefusalRow executable certsDir (some "wrong.example.test") ""
            (.transport (.transport (.tls .hostnameMismatch)))),
        ("client-untrusted-ca-refusal",
          clientRefusalRow executable certsDir (some "service.example.test")
            (certsDir ++ "/untrusted-ca.crt")
            (.transport (.transport (.tls .untrustedCa)))),
        ("client-invalid-override-setup", clientInvalidRow executable certsDir),
        ("client-mtls-preserved", clientMtlsRow executable certsDir),
        ("client-default-none-preserved", clientDefaultNoneRow executable certsDir)
      ]
      let mut failed := false
      for (label, row) in rows do
        let failures ←
          try row
          catch error => pure [s!"row threw: {error}"]
        let ok ← finishRow label failures
        if !ok then failed := true
      if failed then
        IO.println "TransportStd TLS server-name contract: at least one assertion failed"
        pure 1
      else
        IO.println "TransportStd TLS server-name contract: all assertions passed"
        pure 0
  | _, _ => do
      IO.println
        "FAIL artifacts: set TRANSPORT_STD_TLS_SERVER_NAME_PEER and TRANSPORT_STD_TLS_SERVER_NAME_CERTS"
      pure 2

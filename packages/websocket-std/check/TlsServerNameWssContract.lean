/-
  Behavior contract for the TLS server-name override on the WebSocketStd `wss` surface.

  Actor: a Lean caller using the public `WebSocketStd.connect`, `sendText`, `receive?`, and
  `close` entry points with `Config.transport.tlsServerName`, against a check-owned loopback TLS
  WebSocket peer (`TlsServerNameWssPeer.c`) bound only to `127.0.0.1`.

  Boundary: public call return values and exact typed failures (`WebSocketStd.ConnectFailure`,
  `WebSocketStd.ConnectPhase`, `WebSocketStd.Error`, `TransportStd.Error`, `Tls.Error`), the
  peer's accepted-connection count, parsed upgrade-head octets, observed `Host`, `Upgrade` and
  `Connection` headers, SNI, and client-certificate subject.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; nonzero exit on any FAIL):
  20. wss-override-upgrade-and-echo
  21. wss-no-override-hostname-mismatch
  22. wss-wrong-override-hostname-mismatch
  23. wss-untrusted-ca-refusal
  24. wss-invalid-override-setup
  25. wss-mtls-preserved
  26. wss-default-none-preserved

  Run from the package directory after generating the runtime certificates and compiling the
  peer into a temporary artifact directory:
    WEBSOCKET_STD_TLS_SERVER_NAME_PEER=<peer> \
    WEBSOCKET_STD_TLS_SERVER_NAME_CERTS=<certs> \
    lake exe websocket-std-tls-server-name-contract
-/
import Std.Async
import WebSocketStd

open WebSocketStd

namespace TlsServerNameWssContract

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

def describeMessage : Option WebSocketStd.Message → String
  | none => "end of stream"
  | some (.text value) => s!"text {reprStr value}"
  | some (.binary bytes) => s!"binary {bytes.size} octets"
  | some (.close code reason) => s!"close {reprStr code} {reprStr reason}"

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
  let failures := checkEq "Host header" [expectedHost] (headFieldValues head "host") failures
  let failures := checkEq "Connection header" ["Upgrade"]
    (headFieldValues head "connection") failures
  checkEq "Upgrade header" ["websocket"] (headFieldValues head "upgrade") failures

def checkPeerHead (snapshot : Snapshot) (path : String) (expectedHost : String)
    (failures : List String) : List String :=
  match headBlobs snapshot with
  | [] => failures ++ ["peer observed no upgrade head"]
  | [head] => checkHead head path expectedHost failures
  | heads =>
      failures ++ [s!"peer observed {heads.length} upgrade heads instead of one"]

def sniLines (snapshot : Snapshot) : List String := linesWithPrefix snapshot.lines "SNI "

def subjectLines (snapshot : Snapshot) : List String := linesWithPrefix snapshot.lines "SUBJECT "

/-! ## Shared values -/

def wssUrl (host : String) (port : Nat) (path : String) : String :=
  s!"wss://{host}:{port}{path}"

def configFor (certsDir : String) (override : Option String)
    (caFile : Option String := none)
    (identity : Option (String × String) := none) : WebSocketStd.Config :=
  { transport := {
      tlsCaFile := caFile.getD (certsDir ++ "/ca.crt")
      tlsServerName := override
      tlsClientCertFile := identity.map (·.1)
      tlsClientKeyFile := identity.map (·.2) } }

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

def isSetupResolveFailure : ConnectFailure → Bool
  | { phase := .setup, cause := .transport (.resolveFailed _) } => true
  | _ => false

/-! ## Row 20 - wss override upgrade, echo and close -/

def overrideEchoRow (executable certsDir : String) : IO (List String) := do
  let success ← withPeer executable certsDir #[] fun peer => do
    let config := configFor certsDir (some "service.example.test")
    let path := "/echo"
    let mut failures : List String := []
    match ← WebSocketStd.connect config (wssUrl "127.0.0.1" peer.port path) with
    | .error failure => failures := failures ++ [s!"connect refused: {reprStr failure}"]
    | .ok client =>
        match ← WebSocketStd.sendText client "example-wss-override" with
        | .error error => failures := failures ++ [s!"sendText ended as {reprStr error}"]
        | .ok () =>
            match ← WebSocketStd.receive? client with
            | .error error => failures := failures ++ [s!"receive? ended as {reprStr error}"]
            | .ok (some (.text "example-wss-override")) => pure ()
            | .ok other =>
                failures := failures ++
                  [s!"echoed message: expected text \"example-wss-override\", got {describeMessage other}"]
        match ← WebSocketStd.close client with
        | .error error => failures := failures ++ [s!"close ended as {reprStr error}"]
        | .ok () => pure ()
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot path s!"127.0.0.1:{peer.port}" failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
        failures := checkTrue "peer observed the close frame"
          (snapshot.lines.any (· == "CLOSED")) failures
    pure failures
  let control ← withPeer executable certsDir #[] fun peer => do
    let config := configFor certsDir (some "service.example.test")
    let mut failures : List String := []
    match ← WebSocketStd.connect config
        (wssUrl "unresolvable.example.invalid" peer.port "/echo") with
    | .error failure =>
        if isSetupResolveFailure failure then pure ()
        else failures := failures ++
          [s!"expected phase .setup with .resolveFailed cause, got {reprStr failure}"]
    | .ok client =>
        let _ ← WebSocketStd.close client
        failures := failures ++ ["unresolvable URL host returned a client"]
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "unresolvable accepted connections" 0 snapshot.accepts failures)
  pure (success ++ control)

/-! ## Rows 21-23 - typed TLS handshake refusals -/

def handshakeRefusalRow (executable certsDir : String) (override : Option String)
    (caFile : Option String) (expected : ConnectFailure) (label : String) :
    IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let config := configFor certsDir override caFile
    let mut failures : List String := []
    match ← WebSocketStd.connect config (wssUrl "127.0.0.1" peer.port "/echo") with
    | .error actual =>
        failures := checkEq s!"{label} exact failure" expected actual failures
    | .ok client =>
        let _ ← WebSocketStd.close client
        failures := failures ++ [s!"{label}: connect returned a client instead of {reprStr expected}"]
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq s!"{label} observed request bytes" 0 snapshot.requestBytes
          (checkEq s!"{label} observed requests" 0 snapshot.requests failures))

/-! ## Row 24 - invalid overrides refused in setup before socket -/

def invalidOverrideRow (executable certsDir : String) : IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let mut failures : List String := []
    for (name, value) in invalidNames do
      let config := configFor certsDir (some value)
      match ← WebSocketStd.connect config (wssUrl "127.0.0.1" peer.port "/echo") with
      | .error actual =>
          failures := failures ++ checkEq s!"{name} exact failure"
            ({ phase := .setup, cause := .transport (.tls .setup) } : ConnectFailure)
            actual []
      | .ok client =>
          let _ ← WebSocketStd.close client
          failures := failures ++ [s!"{name}: connect returned a client"]
    let unresolvableConfig := configFor certsDir (some "a..b")
    match ← WebSocketStd.connect unresolvableConfig
        (wssUrl "unresolvable.example.invalid" peer.port "/echo") with
    | .error actual =>
        failures := failures ++ checkEq "unresolvable URL invalid override exact failure"
          ({ phase := .setup, cause := .transport (.tls .setup) } : ConnectFailure)
          actual []
    | .ok client =>
        let _ ← WebSocketStd.close client
        failures := failures ++ ["unresolvable URL invalid override returned a client"]
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "observed request bytes" 0 snapshot.requestBytes
          (checkEq "observed requests" 0 snapshot.requests
            (checkEq "accepted connections" 0 snapshot.accepts failures)))

/-! ## Row 25 - mTLS identity preserved -/

def mtlsRow (executable certsDir : String) : IO (List String) := do
  let expectedSubject ← opensslSubject (certsDir ++ "/client.crt")
  let strictArgs := #["--require-client", "--client-ca", certsDir ++ "/client-ca.crt"]
  let identityFailures ← withPeer executable certsDir strictArgs fun peer => do
    let identity : String × String :=
      (certsDir ++ "/client.crt", certsDir ++ "/client.key")
    let config := configFor certsDir (some "service.example.test") (identity := some identity)
    let path := "/echo"
    let mut failures : List String := []
    match ← WebSocketStd.connect config (wssUrl "127.0.0.1" peer.port path) with
    | .error failure => failures := failures ++ [s!"connect refused: {reprStr failure}"]
    | .ok client =>
        match ← WebSocketStd.sendText client "example-wss-mtls" with
        | .error error => failures := failures ++ [s!"sendText ended as {reprStr error}"]
        | .ok () =>
            match ← WebSocketStd.receive? client with
            | .error error => failures := failures ++ [s!"receive? ended as {reprStr error}"]
            | .ok (some (.text "example-wss-mtls")) => pure ()
            | .ok other =>
                failures := failures ++
                  [s!"echoed message: expected text \"example-wss-mtls\", got {describeMessage other}"]
        match ← WebSocketStd.close client with
        | .error error => failures := failures ++ [s!"close ended as {reprStr error}"]
        | .ok () => pure ()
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
    let mut failures : List String := []
    match ← WebSocketStd.connect config (wssUrl "127.0.0.1" peer.port "/echo") with
    | .error actual =>
        failures := checkEq "missing-identity exact failure"
          ({ phase := .httpUpgrade,
             cause := .cleanupFailed (.transport (.tls .clientIdentityRequired))
               (.tls .record) } : ConnectFailure)
          actual failures
    | .ok client =>
        let _ ← WebSocketStd.close client
        failures := failures ++ ["missing-identity connect returned a client"]
    match ← peerSnapshot peer with
    | .error message => pure (failures ++ [message])
    | .ok snapshot =>
        pure (checkEq "missing-identity observed request bytes" 0 snapshot.requestBytes
          (checkEq "missing-identity observed requests" 0 snapshot.requests failures))
  pure (identityFailures ++ missingFailures)

/-! ## Row 26 - default none preserved -/

def defaultNoneRow (executable certsDir : String) : IO (List String) :=
  withPeer executable certsDir #[] fun peer => do
    let config := configFor certsDir none
    let path := "/echo"
    let mut failures : List String := []
    match ← WebSocketStd.connect config (wssUrl "localhost" peer.port path) with
    | .error failure => failures := failures ++ [s!"connect refused: {reprStr failure}"]
    | .ok client =>
        match ← WebSocketStd.sendText client "example-wss-default" with
        | .error error => failures := failures ++ [s!"sendText ended as {reprStr error}"]
        | .ok () =>
            match ← WebSocketStd.receive? client with
            | .error error => failures := failures ++ [s!"receive? ended as {reprStr error}"]
            | .ok (some (.text "example-wss-default")) => pure ()
            | .ok other =>
                failures := failures ++
                  [s!"echoed message: expected text \"example-wss-default\", got {describeMessage other}"]
        match ← WebSocketStd.close client with
        | .error error => failures := failures ++ [s!"close ended as {reprStr error}"]
        | .ok () => pure ()
    match ← peerSnapshot peer with
    | .error message => failures := failures ++ [message]
    | .ok snapshot =>
        failures := checkPeerHead snapshot path s!"localhost:{peer.port}" failures
        failures := checkEq "accepted connections" 1 snapshot.accepts failures
        failures := checkEq "observed requests" 1 snapshot.requests failures
        failures := checkTrue "peer observed the close frame"
          (snapshot.lines.any (· == "CLOSED")) failures
    pure failures

end TlsServerNameWssContract

open TlsServerNameWssContract

def main (args : List String) : IO UInt32 := do
  let peer? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "WEBSOCKET_STD_TLS_SERVER_NAME_PEER"
  let certs? ←
    match args with
    | _ :: certs :: _ => pure (some certs)
    | _ => IO.getEnv "WEBSOCKET_STD_TLS_SERVER_NAME_CERTS"
  match peer?, certs? with
  | some executable, some certsDir => do
      let rows : List (String × IO (List String)) := [
        ("wss-override-upgrade-and-echo", overrideEchoRow executable certsDir),
        ("wss-no-override-hostname-mismatch",
          handshakeRefusalRow executable certsDir none none
            { phase := .tlsHandshake, cause := .transport (.tls .hostnameMismatch) }
            "no-override"),
        ("wss-wrong-override-hostname-mismatch",
          handshakeRefusalRow executable certsDir (some "wrong.example.test") none
            { phase := .tlsHandshake, cause := .transport (.tls .hostnameMismatch) }
            "wrong-override"),
        ("wss-untrusted-ca-refusal",
          handshakeRefusalRow executable certsDir (some "service.example.test")
            (some (certsDir ++ "/untrusted-ca.crt"))
            { phase := .tlsHandshake, cause := .transport (.tls .untrustedCa) }
            "untrusted-ca"),
        ("wss-invalid-override-setup", invalidOverrideRow executable certsDir),
        ("wss-mtls-preserved", mtlsRow executable certsDir),
        ("wss-default-none-preserved", defaultNoneRow executable certsDir)
      ]
      let mut failed := false
      for (label, row) in rows do
        let failures ←
          try row
          catch error => pure [s!"row threw: {error}"]
        let ok ← finishRow label failures
        if !ok then failed := true
      if failed then
        IO.println "WebSocketStd TLS server-name contract: at least one assertion failed"
        pure 1
      else
        IO.println "WebSocketStd TLS server-name contract: all assertions passed"
        pure 0
  | _, _ => do
      IO.println
        "FAIL artifacts: set WEBSOCKET_STD_TLS_SERVER_NAME_PEER and WEBSOCKET_STD_TLS_SERVER_NAME_CERTS"
      pure 2

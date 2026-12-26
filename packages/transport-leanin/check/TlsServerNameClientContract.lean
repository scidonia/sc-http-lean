/-
  Behavior contract for the TLS server-name override on the public TransportLeanin client facade.

  Actor: Lean caller tasks on a one-worker `LeanIn.Runtime.Executor` driving the public
  `Standalone`, `Client`, `OriginPool`, `ConnectionConfig`, `Config` and `Http.Client.TlsConfig`
  values with an injected recording `LeanIn.Net.Resolver`, against a check-owned loopback TLS
  peer (`TlsServerNameClientPeer.c`) bound only to `127.0.0.1`.

  Boundary: public facade return values and exact typed errors (`Http.Session.Failure`,
  `Http.Session.StreamPolicyFailure`, `TransportLeanin.Client.Error`, `TransportLeanin.Error`,
  `Tls.Error`), the resolver's recorded lookup hosts, and the peer's deterministic records:
  accepted connections, completed handshakes, connection ids, per-connection ALPN and SNI,
  per-request path and `:authority`/`Host`, request counts/bytes, client-certificate subject, and
  connection-close records.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL:
   1. client-standalone-override-protocol-matrix
   2. client-client-override-protocol-matrix
   3. client-originpool-override-protocol-matrix
   4. client-no-override-hostname-mismatch
   5. client-wrong-override-hostname-mismatch
   6. client-untrusted-ca-refusal
   7. client-invalid-override-setup
   8. client-mtls-override-success-preserved
   9. client-default-none-preserved
  10. client-poolkey-equality-includes-server-name-excludes-resolver
  11. client-standalone-different-overrides-isolated
  12. client-originpool-same-override-shared
  13. client-originpool-different-overrides-isolated

  Run from the package directory after compiling the peer and generating the runtime
  certificates into a temporary directory outside the repository:
    TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_PEER=<peer> \
    TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_CERTS=<certs> \
    lake exe transport-leanin-tls-server-name-client-contract
-/
import TransportLeanin
import TransportLeanin.Client
import Http.Client.Config
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex

open Http
open TransportLeanin.Client

namespace TlsServerNameClientContract

/-! ## Reporting and equality helpers -/

def finishRow (label : String) (failures : List String) : IO Bool := do
  let result ← match failures with
    | [] => do
        IO.println s!"PASS {label}"
        pure true
    | _ => do
        IO.println s!"FAIL {label}: {String.intercalate "; " failures}"
        pure false
  (← IO.getStdout).flush
  pure result

def checkEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α)
    (failures : List String) : List String :=
  if expected == actual then failures
  else failures ++ [s!"{label}: expected {reprStr expected}, got {reprStr actual}"]

def checkTrue (label : String) (condition : Bool) (failures : List String) : List String :=
  if condition then failures
  else failures ++ [s!"{label}: condition was false"]

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none => s!"<{bytes.size} octets>"

def responseFailures (label : String) (expectedStatus expectedMajor : Nat)
    (expectedBody : ByteArray) (response : Response) : List String :=
  (if response.status.code != expectedStatus then
    [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
   else [])
  ++ (if response.version.major != expectedMajor then
    [s!"{label}: expected HTTP version major {expectedMajor}, got {response.version.major}"]
   else [])
  ++ (if response.body != expectedBody then
    [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
   else [])

/-! ## Loopback peer driver -/

structure PeerCounts where
  accepts : Nat
  handshakes : Nat
  requests : Nat
  requestBytes : Nat

structure Peer where
  port : Nat
  /-- Ask the peer for its current counters, draining stdout through `COUNT_END` and keeping
  every observation record in order. -/
  snapshot : IO (Except String PeerCounts)
  /-- Consume buffered and future stdout lines until `target` is seen; every line stays in the
  peer's recorded lines. -/
  waitForLine : String → IO Bool
  /-- All stdout lines observed so far. -/
  lines : IO (List String)
  /-- Send STOP, let the peer exit, and return its exit code with every observation line. -/
  finish : IO (UInt32 × List String)
  /-- Kill the peer if it is still running and reap it. -/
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

def parseAfter (line pre : String) : Option Nat :=
  match line.dropPrefix? pre with
  | some rest => rest.toString.trimAscii.toString.toNat?
  | none => none

def startPeer (executable : String) (args : Array String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := args
    stdin := .piped
    stdout := .piped
    stderr := .inherit }
  let killAndWait : IO Unit := do
    try child.kill catch _ => pure ()
    try
      let _ ← child.wait
      pure ()
    catch _ => pure ()
  try
    let portLine ← readLineFrom child.stdout 128
    let portText := portLine.trimAscii.toString
    let port? : Option Nat :=
      if portText.startsWith "PORT " then
        (portText.drop 5).toString.toNat?
      else
        none
    match port? with
    | some port =>
        if port == 0 || port > 65535 then
          killAndWait
          throw (IO.userError s!"peer reported port {port}, not in 1..65535")
        else do
          let readyLine ← readLineFrom child.stdout 128
          let readyText := readyLine.trimAscii.toString
          if readyText != "LISTENING" then do
            killAndWait
            throw (IO.userError s!"peer printed {reprStr readyText} instead of LISTENING")
          let pending ← IO.mkRef ([] : List String)
          let resultRef ← IO.mkRef (none : Option (UInt32 × List String))
          let sendLine (text : String) : IO Bool := do
            try
              child.stdin.putStr (text ++ "\n")
              child.stdin.flush
              pure true
            catch _ => pure false
          let readLine? : IO (Option String) := do
            let line ← readLineFrom child.stdout 16384
            if line == "" then pure none else pure (some line)
          let appendLine (line : String) : IO Unit := do
            let current ← pending.get
            pending.set (current ++ [line])
          let snapshot : IO (Except String PeerCounts) := do
            match ← resultRef.get with
            | some _ => pure (.error "peer already finished")
            | none => do
                if !(← sendLine "COUNT") then pure (.error "peer stdin closed before COUNT")
                else do
                  let mut accepts? : Option Nat := none
                  let mut handshakes? : Option Nat := none
                  let mut requests? : Option Nat := none
                  let mut bytes? : Option Nat := none
                  let mut ended := false
                  let mut sawEnd := false
                  let mut fuel := 4096
                  while !ended && fuel > 0 do
                    fuel := fuel - 1
                    match ← readLine? with
                    | none => ended := true
                    | some line => do
                        appendLine line
                        if line == "COUNT_END" then
                          sawEnd := true
                          ended := true
                        else if line.startsWith "ACCEPT_COUNT " then
                          accepts? := parseAfter line "ACCEPT_COUNT "
                        else if line.startsWith "HANDSHAKE_COUNT " then
                          handshakes? := parseAfter line "HANDSHAKE_COUNT "
                        else if line.startsWith "REQUEST_COUNT " then
                          requests? := parseAfter line "REQUEST_COUNT "
                        else if line.startsWith "REQUEST_BYTES " then
                          bytes? := parseAfter line "REQUEST_BYTES "
                  if !sawEnd then pure (.error "the peer did not answer COUNT with COUNT_END")
                  else
                    match accepts?, handshakes?, requests?, bytes? with
                    | some accepts, some handshakes, some requests, some requestBytes =>
                        pure (.ok { accepts, handshakes, requests, requestBytes })
                    | _, _, _, _ => pure (.error "the peer answered COUNT incompletely")
          let waitForLine (target : String) : IO Bool := do
            let buffered ← pending.get
            if buffered.contains target then pure true
            else do
              let mut found := false
              let mut ended := false
              let mut fuel := 1024
              while !found && !ended && fuel > 0 do
                fuel := fuel - 1
                match ← readLine? with
                | none => ended := true
                | some line => do
                    appendLine line
                    if line == target then found := true
              pure found
          let finish : IO (UInt32 × List String) := do
            match ← resultRef.get with
            | some result => pure result
            | none => do
                let _ ← sendLine "STOP"
                let mut ended := false
                let mut fuel := 4096
                while !ended && fuel > 0 do
                  fuel := fuel - 1
                  match ← readLine? with
                  | none => ended := true
                  | some line => appendLine line
                let code ← child.wait
                let lines ← pending.get
                resultRef.set (some (code, lines))
                pure (code, lines)
          let stop : IO Unit := do
            match ← resultRef.get with
            | some _ => pure ()
            | none => do
                killAndWait
                let lines ← pending.get
                resultRef.set (some (0, lines))
          pure { port := port, snapshot := snapshot, waitForLine := waitForLine,
                 lines := pending.get, finish := finish, stop := stop }
    | none =>
        killAndWait
        throw (IO.userError s!"the peer printed {reprStr portText} instead of PORT <n>")
  catch error =>
    killAndWait
    throw error

def withPeer (label : String) (executable : String) (args : Array String)
    (body : Peer → IO (List String)) : IO (List String) := do
  let peer? ←
    try pure (some (← startPeer executable args))
    catch error => do
      IO.println s!"FAIL {label}: starting the loopback peer failed: {error}"
      pure none
  match peer? with
  | none => pure [s!"{label}: the loopback peer failed to start"]
  | some peer => do
      let bodyOut ←
        try body peer
        catch error => pure [s!"{label}: the scenario threw: {error}"]
      let (code, lines) ←
        try peer.finish
        catch error => do
          peer.stop
          pure (1, [s!"{label}: peer finish failed: {error}"])
      let exitFailures :=
        (if code != 0 then
          [s!"{label}: the peer exited {code}: {String.intercalate " | " (lines.take 8)}"]
         else [])
        ++ (if code == 0 && !(lines.contains "DONE") then
              [s!"{label}: the peer exited 0 without a DONE line"]
            else [])
      pure (bodyOut ++ exitFailures)

/-! ## Peer observation parsing -/

structure ConnObs where
  conn : Nat
  alpn : String
  sni : String
deriving Repr, BEq

structure ReqObs where
  conn : Nat
  proto : String
  path : String
  authority : String
deriving Repr, BEq

def parseConnObs? (line : String) : Option ConnObs :=
  match line.splitOn " " with
  | ["CONN", idText, "ALPN", alpn, "SNI", sni] =>
      match idText.toNat? with
      | some id => some { conn := id, alpn, sni }
      | none => none
  | _ => none

def parseConnClosed? (line : String) : Option Nat :=
  match line.splitOn " " with
  | ["CONN", idText, "CLOSED"] => idText.toNat?
  | _ => none

def parseReqObs? (line : String) : Option ReqObs :=
  match line.splitOn " " with
  | ["REQ", idText, proto, path, "AUTHORITY", authority] =>
      match idText.toNat? with
      | some id => some { conn := id, proto, path, authority }
      | none => none
  | _ => none

def connRecords (lines : List String) : List ConnObs :=
  lines.filterMap parseConnObs?

def reqRecords (lines : List String) : List ReqObs :=
  lines.filterMap parseReqObs?

def closedRecords (lines : List String) : List Nat :=
  lines.filterMap parseConnClosed?

def subjectValues (lines : List String) : List String :=
  lines.filterMap fun line =>
    match line.dropPrefix? "SUBJECT " with
    | some value => some value.toString
    | none => none

def observedSniForConn? (lines : List String) (conn : Nat) : Option String :=
  match (connRecords lines).find? (fun record => record.conn == conn) with
  | some record => some record.sni
  | none => none

def commonSingleConnectionFailures (label : String) (_port : Nat) (lines : List String)
    (counts : PeerCounts) (expectedAlpn expectedSni expectedAuthority : String)
    (expectedReqs : List (String × String)) (expectedAccepts : Nat)
    (expectedRequests : Nat) : List String :=
  let conns := connRecords lines
  let reqs := reqRecords lines
  let failures : List String :=
    checkEq "accepted connections" expectedAccepts counts.accepts []
    ++ checkEq "completed handshakes" expectedAccepts counts.handshakes []
    ++ checkEq "observed requests" expectedRequests counts.requests []
    ++ checkTrue "positive request bytes" (expectedRequests == 0 || counts.requestBytes > 0) []
    ++ checkEq "connection records" expectedAccepts conns.length []
    ++ (if conns.all (fun record => record.alpn == expectedAlpn) then []
        else [s!"expected ALPN {expectedAlpn} on every connection, got {reprStr conns}"])
    ++ (if conns.all (fun record => record.sni == expectedSni) then []
        else [s!"expected SNI {expectedSni} on every connection, got {reprStr conns}"])
    ++ (if conns.all (fun record => record.conn == 0) then []
        else [s!"expected connection id 0, got {reprStr conns}"])
    ++ checkEq "request paths/protocols" expectedReqs
         (reqs.map fun record => (record.path, record.proto)) []
    ++ (if reqs.all (fun record =>
          record.conn == 0 && record.authority == expectedAuthority) then []
        else [s!"expected requests on connection 0 with authority {expectedAuthority}, got {reprStr reqs}"])
  failures.map fun failure => s!"{label}: {failure}"

def noRequestPeerFailures (label : String) (lines : List String)
    (counts : PeerCounts) : List String :=
  let conns := connRecords lines
  let reqs := reqRecords lines
  (checkEq "observed requests" 0 counts.requests []
   ++ checkEq "observed request bytes" 0 counts.requestBytes []
   ++ checkEq "completed handshakes" 0 counts.handshakes []
   ++ checkEq "request records" (0 : Nat) reqs.length []
   ++ checkEq "connection records" (0 : Nat) conns.length []).map
    fun failure => s!"{label}: {failure}"

/-! ## Typed outcome assertions -/

def expectRunOkDirect (label : String) (expectedStatus expectedMajor : Nat)
    (expectedBody : ByteArray)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response => responseFailures label expectedStatus expectedMajor expectedBody response
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} major {expectedMajor}, got error {reprStr failure}"]

def expectWorkerRunOk (label : String) (expectedStatus expectedMajor : Nat)
    (expectedBody : ByteArray)
    (outcome : Except String
      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response)) : List String :=
  match outcome with
  | .error message => [s!"{label}: worker call failed: {message}"]
  | .ok result => expectRunOkDirect label expectedStatus expectedMajor expectedBody result

def expectRunFailureExact (label : String)
    (expected : Http.Session.Failure TransportLeanin.Client.Error)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .error failure =>
      if failure == expected then []
      else [s!"{label}: expected error {reprStr expected}, got {reprStr failure}"]
  | .ok response =>
      [s!"{label}: expected error {reprStr expected}, got response status {response.status.code}"]

def expectWorkerRunFailureExact (label : String)
    (expected : Http.Session.Failure TransportLeanin.Client.Error)
    (outcome : Except String
      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response)) : List String :=
  match outcome with
  | .error message => [s!"{label}: worker call failed: {message}"]
  | .ok result => expectRunFailureExact label expected result

def expectWorkerStreamFailureExact {α : Type} (label : String)
    (expected : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
    (outcome : Except String
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    List String :=
  match outcome with
  | .error message => [s!"{label}: worker call failed: {message}"]
  | .ok (.error failure) =>
      if failure == expected then []
      else [s!"{label}: expected error {reprStr expected}, got {reprStr failure}"]
  | .ok (.ok _) =>
      [s!"{label}: expected error {reprStr expected}, got ok"]

def expectStandaloneNewFailure (label : String)
    (expected : TransportLeanin.Client.Error)
    (outcome : Except TransportLeanin.Client.Error TransportLeanin.Client.Standalone) :
    List String :=
  match outcome with
  | .error error =>
      if error == expected then []
      else [s!"{label}: expected error {reprStr expected}, got {reprStr error}"]
  | .ok _ => [s!"{label}: expected error {reprStr expected}, got a standalone"]

def expectStandaloneCloseNone (label : String)
    (outcome : Except TransportLeanin.Client.Error
      (Option TransportLeanin.Client.Error)) : List String :=
  match outcome with
  | .ok none => []
  | .ok (some error) => [s!"{label}: expected .ok none, got .ok (some {reprStr error})"]
  | .error error => [s!"{label}: expected .ok none, got .error {reprStr error}"]

def expectClientCloseNone (label : String)
    (outcome : Option TransportLeanin.Client.Error) : List String :=
  match outcome with
  | none => []
  | some error => [s!"{label}: expected none, got some {reprStr error}"]

def expectClientNew (label : String)
    (outcome : Except TransportLeanin.Client.Error TransportLeanin.Client.Client) :
    List String :=
  match outcome with
  | .error error => [s!"{label}: Client.new returned error {reprStr error}"]
  | .ok _ => []

/-! ## Runtime helpers -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def liveControls (readDeadline : Option Std.Time.Millisecond.Offset := none) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let cell ← LeanIn.Task.Join.new
  let token ← LeanIn.Task.Cancel.new
  pure (pure { hooks := hooks, clock := LeanIn.Runtime.Clock.live hooks,
               stop := ⟨cell, token⟩, readDeadline := readDeadline })

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def runUnpinnedIO {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
    (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _task ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def pinnedAsync {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync action))

def callOnWorker {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (body : LeanIn.Runtime.Pinned α) : LeanIn.Task.Async (Except String α) := do
  match ← LeanIn.Runtime.Pinned.startOn e worker body with
  | .error refusal =>
      pure (.error s!"Pinned.startOn {worker} refused: {reprStr refusal}")
  | .ok entry =>
      match ← LeanIn.Runtime.PinnedEntry.await entry with
      | .completed value => pure (.ok value)
      | .failed cause => pure (.error s!"the pinned entry failed: {cause}")
      | .cancelled cause => pure (.error s!"the pinned entry was cancelled: {cause}")
      | .laneStopped => pure (.error s!"the pinned entry settled laneStopped")

def recordingLoopbackResolver (hosts : IO.Ref (Array String)) : LeanIn.Net.Resolver :=
  { source := .custom
    resolve := fun host port => do
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        let current ← hosts.get
        hosts.set (current.push host))
      pure #[LeanIn.Net.Resolved.ofAddress (LeanIn.Runtime.loopback port.toUInt16)] }

def recordedHosts (hosts : IO.Ref (Array String)) : IO (List String) := do
  pure (← hosts.get).toList

def httpsUrl (host : String) (port : Nat) (path : String) : Url :=
  { scheme := "https", host := host, port := some port, path := path }

def requestFor (host : String) (port : Nat) (path : String) : Request :=
  { method := .get, url := httpsUrl host port path }

def bodyFor (path : String) : ByteArray :=
  (path.drop 1).toString.toUTF8

structure CertPaths where
  certsDir : String
  ca : String
  serverCert : String
  serverKey : String
  untrustedCa : String
  badCa : String
  clientCa : String
  clientCert : String
  clientKey : String

def certPaths (certsDir : String) : CertPaths :=
  { certsDir := certsDir
    ca := certsDir ++ "/ca.crt"
    serverCert := certsDir ++ "/server.crt"
    serverKey := certsDir ++ "/server.key"
    untrustedCa := certsDir ++ "/untrusted-ca.crt"
    badCa := certsDir ++ "/bad-ca.crt"
    clientCa := certsDir ++ "/client-ca.crt"
    clientCert := certsDir ++ "/client.crt"
    clientKey := certsDir ++ "/client.key" }

def makeStandaloneConfig (host : String) (port : Nat)
    (protocol : Http.Protocol.Preference) (caFile : Option String)
    (serverName : Option String) (resolver : LeanIn.Net.Resolver)
    (clientIdentity : Option Http.Client.ClientIdentity := none) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url := httpsUrl host port "/"
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError s!"https://{host}:{port} has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := protocol
          tls := { verification := { caFile := caFile }
                   clientIdentity := clientIdentity
                   serverName := serverName }
          retry := { maxAttempts := 1 }
          maxBodyBytes := 4096 }
        recvChunkSize := 65536
        connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000
        resolver := resolver
        maxConnections := 1
        pendingLimit := 64
        drainDeadlineMs := 5000 }

def makeConnectionConfig (protocol : Http.Protocol.Preference) (caFile : Option String)
    (serverName : Option String) (resolver : LeanIn.Net.Resolver)
    (clientIdentity : Option Http.Client.ClientIdentity := none) : ConnectionConfig :=
  { protocol := protocol
    tls := { verification := { caFile := caFile }
             clientIdentity := clientIdentity
             serverName := serverName }
    recvChunkSize := 65536
    connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000
    resolver := resolver }

def makeClientConfig (protocol : Http.Protocol.Preference) (caFile : Option String)
    (serverName : Option String) (resolver : LeanIn.Net.Resolver)
    (pool : Option OriginPool := none)
    (clientIdentity : Option Http.Client.ClientIdentity := none) :
    TransportLeanin.Client.Config :=
  { connection := makeConnectionConfig protocol caFile serverName resolver clientIdentity
    retry := { maxAttempts := 1 }
    maxBodyBytes := 4096
    maxConnections := 1
    pendingLimit := 64
    drainDeadlineMs := 5000
    pool := pool }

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

/-! ## Protocol matrix modes -/

structure Mode where
  id : String
  protocol : Http.Protocol.Preference
  peerAlpn : String
  expectedAlpn : String
  expectedProto : String
  expectedMajor : Nat

def fiveModes : List Mode :=
  [ { id := "explicit-http2", protocol := .http2, peerAlpn := "h2",
      expectedAlpn := "h2", expectedProto := "h2", expectedMajor := 2 }
  , { id := "explicit-http1", protocol := .http1, peerAlpn := "http1",
      expectedAlpn := "http/1.1", expectedProto := "http/1.1", expectedMajor := 1 }
  , { id := "adaptive-h2", protocol := .negotiate, peerAlpn := "h2",
      expectedAlpn := "h2", expectedProto := "h2", expectedMajor := 2 }
  , { id := "adaptive-h1", protocol := .negotiate, peerAlpn := "http1",
      expectedAlpn := "http/1.1", expectedProto := "http/1.1", expectedMajor := 1 }
  , { id := "adaptive-no-alpn", protocol := .negotiate, peerAlpn := "none",
      expectedAlpn := "none", expectedProto := "http/1.1", expectedMajor := 1 }
  ]

def peerServing (certs : CertPaths) (peerAlpn : String) : Array String :=
  #["--cert", certs.serverCert, "--key", certs.serverKey, "--alpn", peerAlpn]

def authFor (port : Nat) : String := s!"127.0.0.1:{port}"

/-! ## Rows 1-3 - override protocol matrices -/

def standaloneMode (label : String) (exe : String) (certs : CertPaths)
    (mode : Mode) : IO (List String) := do
  let rowLabel := s!"{label} ({mode.id})"
  withPeer rowLabel exe (peerServing certs mode.peerAlpn) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let hosts ← IO.mkRef (#[] : Array String)
    let config ← makeStandaloneConfig "127.0.0.1" peer.port mode.protocol
      (some certs.ca) (some "service.example.test") (recordingLoopbackResolver hosts)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error error =>
          pure [s!"{rowLabel}: Standalone.new returned error {reprStr error}"]
      | .ok standalone => do
          let mut failures : List String := []
          let one ← Standalone.run standalone (requestFor "127.0.0.1" peer.port "/one")
          failures := failures ++ expectRunOkDirect s!"{rowLabel} /one" 200 mode.expectedMajor
            (bodyFor "/one") one
          let two ← Standalone.run standalone (requestFor "127.0.0.1" peer.port "/two")
          failures := failures ++ expectRunOkDirect s!"{rowLabel} /two" 200 mode.expectedMajor
            (bodyFor "/two") two
          let closeOut ← Standalone.close standalone
          failures := failures ++ expectStandaloneCloseNone s!"{rowLabel} close" closeOut
          let closed ← LeanIn.Task.Async.ofIO (peer.waitForLine "CONN 0 CLOSED")
          if !closed then
            failures := failures ++ [s!"{rowLabel}: peer did not observe CONN 0 CLOSED"]
          match ← LeanIn.Task.Async.ofIO peer.snapshot with
          | .error message => pure (failures ++ [s!"{rowLabel}: {message}"])
          | .ok counts =>
              let lines ← LeanIn.Task.Async.ofIO peer.lines
              let seen ← LeanIn.Task.Async.ofIO (recordedHosts hosts)
              failures := failures ++ commonSingleConnectionFailures rowLabel peer.port lines
                counts mode.expectedAlpn "service.example.test" (authFor peer.port)
                [("/one", mode.expectedProto), ("/two", mode.expectedProto)] 1 2
              failures := checkEq s!"{rowLabel} resolver hosts" ["127.0.0.1"] seen failures
              pure failures
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def clientMode (label : String) (exe : String) (certs : CertPaths) (pooled : Bool)
    (mode : Mode) : IO (List String) := do
  let rowLabel := s!"{label} ({mode.id})"
  withPeer rowLabel exe (peerServing certs mode.peerAlpn) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let hosts ← IO.mkRef (#[] : Array String)
    let pool? : Option OriginPool ←
      if pooled then pure (some (← OriginPool.new e controls)) else pure none
    let config := makeClientConfig mode.protocol (some certs.ca) (some "service.example.test")
      (recordingLoopbackResolver hosts) pool?
    let driver : LeanIn.Task.Async (List String) := do
      match ← LeanIn.Task.Async.ofIO (Client.new e config controls) with
      | .error error =>
          pure [s!"{rowLabel}: Client.new returned error {reprStr error}"]
      | .ok client => do
          let mut failures : List String := []
          let one ← callOnWorker e 0
            (pinnedAsync (Client.run client (requestFor "127.0.0.1" peer.port "/one")))
          failures := failures ++ expectWorkerRunOk s!"{rowLabel} /one" 200 mode.expectedMajor
            (bodyFor "/one") one
          let two ← callOnWorker e 0
            (pinnedAsync (Client.run client (requestFor "127.0.0.1" peer.port "/two")))
          failures := failures ++ expectWorkerRunOk s!"{rowLabel} /two" 200 mode.expectedMajor
            (bodyFor "/two") two
          let closeOut ← runUnpinnedIO push (Client.close client)
          failures := failures ++ expectClientCloseNone s!"{rowLabel} close" closeOut
          match pool? with
          | some pool => _ ← runUnpinnedIO push (OriginPool.close pool)
          | none => pure ()
          let closed ← LeanIn.Task.Async.ofIO (peer.waitForLine "CONN 0 CLOSED")
          if !closed then
            failures := failures ++ [s!"{rowLabel}: peer did not observe CONN 0 CLOSED"]
          match ← LeanIn.Task.Async.ofIO peer.snapshot with
          | .error message => pure (failures ++ [s!"{rowLabel}: {message}"])
          | .ok counts =>
              let lines ← LeanIn.Task.Async.ofIO peer.lines
              let seen ← LeanIn.Task.Async.ofIO (recordedHosts hosts)
              failures := failures ++ commonSingleConnectionFailures rowLabel peer.port lines
                counts mode.expectedAlpn "service.example.test" (authFor peer.port)
                [("/one", mode.expectedProto), ("/two", mode.expectedProto)] 1 2
              failures := checkEq s!"{rowLabel} resolver hosts" ["127.0.0.1"] seen failures
              pure failures
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def protocolMatrixRow (label : String) (exe : String) (certs : CertPaths)
    (runner : String → String → CertPaths → Mode → IO (List String)) : IO (List String) := do
  let mut failures : List String := []
  for mode in fiveModes do
    failures := failures ++ (← runner label exe certs mode)
  pure failures

/-! ## Rows 4-6 - typed TLS refusals -/

def refusedMode (label : String) (exe : String) (certs : CertPaths)
    (protocol : Http.Protocol.Preference) (peerAlpn : String)
    (override : Option String) (caFile : String)
    (expected : Http.Session.Failure TransportLeanin.Client.Error) : IO (List String) := do
  withPeer label exe (peerServing certs peerAlpn) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let hosts ← IO.mkRef (#[] : Array String)
    let config ← makeStandaloneConfig "127.0.0.1" peer.port protocol
      (some caFile) override (recordingLoopbackResolver hosts)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error error => pure [s!"{label}: Standalone.new returned error {reprStr error}"]
      | .ok standalone => do
          let run ← Standalone.run standalone (requestFor "127.0.0.1" peer.port "/ok")
          let mut failures := expectRunFailureExact label expected run
          let closeOut ← Standalone.close standalone
          failures := failures ++ expectStandaloneCloseNone s!"{label} close" closeOut
          match ← LeanIn.Task.Async.ofIO peer.snapshot with
          | .error message => pure (failures ++ [s!"{label}: {message}"])
          | .ok counts =>
              let lines ← LeanIn.Task.Async.ofIO peer.lines
              pure (failures ++ noRequestPeerFailures label lines counts)
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def row4Failures (exe : String) (certs : CertPaths) : IO (List String) := do
  let expected : Http.Session.Failure TransportLeanin.Client.Error :=
    .transport (.transport (.tlsFailed .hostnameMismatch))
  let explicit ← refusedMode "client-no-override-hostname-mismatch (explicit-http2)" exe certs
    .http2 "h2" none certs.ca expected
  let adaptive ← refusedMode "client-no-override-hostname-mismatch (adaptive-negotiate)" exe certs
    .negotiate "h2" none certs.ca expected
  pure (explicit ++ adaptive)

def row5Failures (exe : String) (certs : CertPaths) : IO (List String) := do
  let expected : Http.Session.Failure TransportLeanin.Client.Error :=
    .transport (.transport (.tlsFailed .hostnameMismatch))
  let explicit ← refusedMode "client-wrong-override-hostname-mismatch (explicit-http2)" exe certs
    .http2 "h2" (some "wrong.example.test") certs.ca expected
  let adaptive ← refusedMode "client-wrong-override-hostname-mismatch (adaptive-negotiate)" exe certs
    .negotiate "h2" (some "wrong.example.test") certs.ca expected
  pure (explicit ++ adaptive)

def row6Failures (exe : String) (certs : CertPaths) : IO (List String) := do
  let untrustedExpected : Http.Session.Failure TransportLeanin.Client.Error :=
    .transport (.transport (.tlsFailed .untrustedCa))
  let untrustedExplicit ← refusedMode "client-untrusted-ca-refusal (explicit-http2)" exe certs
    .http2 "h2" (some "service.example.test") certs.untrustedCa untrustedExpected
  let untrustedAdaptive ← refusedMode "client-untrusted-ca-refusal (adaptive-negotiate)" exe certs
    .negotiate "h2" (some "service.example.test") certs.untrustedCa untrustedExpected
  let caFileExpected : Http.Session.Failure TransportLeanin.Client.Error :=
    .transport (.transport (.tlsFailed .caFile))
  let badExplicit ← refusedMode "client-untrusted-ca-refusal (unloadable-ca explicit-http2)" exe
    certs .http2 "h2" (some "service.example.test") certs.badCa caFileExpected
  let badAdaptive ← refusedMode "client-untrusted-ca-refusal (unloadable-ca adaptive-negotiate)" exe
    certs .negotiate "h2" (some "service.example.test") certs.badCa caFileExpected
  let setupExpected : Http.Session.Failure TransportLeanin.Client.Error :=
    .transport (.transport (.tlsFailed .setup))
  let missingExplicit ← refusedMode "client-untrusted-ca-refusal (missing-ca explicit-http2)" exe
    certs .http2 "h2" (some "service.example.test") (certs.certsDir ++ "/does-not-exist.crt")
    setupExpected
  let missingAdaptive ← refusedMode "client-untrusted-ca-refusal (missing-ca adaptive-negotiate)"
    exe certs .negotiate "h2" (some "service.example.test")
    (certs.certsDir ++ "/does-not-exist.crt") setupExpected
  pure (untrustedExplicit ++ untrustedAdaptive ++ badExplicit ++ badAdaptive
    ++ missingExplicit ++ missingAdaptive)

/-! ## Row 7 - invalid overrides refused before resolver and socket -/

def repeatChar (c : Char) (n : Nat) : String :=
  String.ofList (List.replicate n c)

def overlong254 : String :=
  String.ofList (List.replicate 63 'a' ++ ['.']
    ++ List.replicate 63 'a' ++ ['.']
    ++ List.replicate 63 'a' ++ ['.']
    ++ List.replicate 62 'a')

def invalidNames : List (String × String) :=
  [ ("empty", "")
  , ("space", " ")
  , ("nul", "a\u0000b")
  , ("non-ascii", "é")
  , ("leading-hyphen", "-bad")
  , ("trailing-hyphen", "bad-")
  , ("empty-label", "a..b")
  , ("trailing-dot", "a.b.")
  , ("label-64", repeatChar 'a' 64)
  , ("overlong-254", overlong254)
  , ("ipv6", "::1")
  , ("slash", "a/b")
  , ("underscore", "a_b")
  ]

def row7Failures (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "client-invalid-override-setup"
  withPeer label exe (peerServing certs "none") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let hosts ← IO.mkRef (#[] : Array String)
    let resolver := recordingLoopbackResolver hosts
    let expectedSetup : TransportLeanin.Client.Error :=
      .transport (.tlsFailed .setup)
    let expectedRun : Http.Session.Failure TransportLeanin.Client.Error :=
      .transport expectedSetup
    let expectedStream : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
      .stream (.transport expectedSetup)
    let driver : LeanIn.Task.Async (List String) := do
      let mut failures : List String := []
      for (name, value) in invalidNames do
        let tag := s!"{label} ({name})"
        let standaloneConfig ← LeanIn.Task.Async.ofIO
          (makeStandaloneConfig "127.0.0.1" peer.port .http2 (some certs.ca)
            (some value) resolver)
        -- Standalone.new
        match ← Standalone.new e standaloneConfig controls with
        | .ok standalone =>
            let _ ← Standalone.close standalone
            failures := failures ++ [s!"{tag}: Standalone.new returned a standalone"]
        | .error error =>
            failures := failures ++
              (if error == expectedSetup then []
               else [s!"{tag}: Standalone.new expected {reprStr expectedSetup}, got {reprStr error}"])
        -- Client.new + Client.run + Client.openStream
        let config := makeClientConfig .http2 (some certs.ca) (some value) resolver
        match ← LeanIn.Task.Async.ofIO (Client.new e config controls) with
        | .error error =>
            failures := failures ++ [s!"{tag}: Client.new returned {reprStr error}"]
        | .ok client => do
            let runOut ← callOnWorker e 0
              (pinnedAsync (Client.run client (requestFor "127.0.0.1" peer.port "/ok")))
            failures := failures ++
              expectWorkerRunFailureExact s!"{tag} Client.run" expectedRun runOut
            let openOut ← callOnWorker e 0
              (pinnedAsync (Client.openStream client (requestFor "127.0.0.1" peer.port "/ok")))
            failures := failures ++
              expectWorkerStreamFailureExact s!"{tag} Client.openStream" expectedStream openOut
            let _ ← runUnpinnedIO push (Client.close client)
            pure ()
        -- OriginPool-backed Client.run
        let pool ← LeanIn.Task.Async.ofIO (OriginPool.new e controls)
        let pooledConfig := makeClientConfig .http2 (some certs.ca) (some value) resolver
          (some pool)
        match ← LeanIn.Task.Async.ofIO (Client.new e pooledConfig controls) with
        | .error error =>
            failures := failures ++ [s!"{tag}: pooled Client.new returned {reprStr error}"]
            let _ ← runUnpinnedIO push (OriginPool.close pool)
            pure ()
        | .ok client => do
            let runOut ← callOnWorker e 0
              (pinnedAsync (Client.run client (requestFor "127.0.0.1" peer.port "/ok")))
            failures := failures ++
              expectWorkerRunFailureExact s!"{tag} pooled Client.run" expectedRun runOut
            let _ ← runUnpinnedIO push (Client.close client)
            let _ ← runUnpinnedIO push (OriginPool.close pool)
            pure ()
      let seen ← LeanIn.Task.Async.ofIO (recordedHosts hosts)
      failures := checkEq s!"{label} resolver hosts" ([] : List String) seen failures
      match ← LeanIn.Task.Async.ofIO peer.snapshot with
      | .error message => pure (failures ++ [s!"{label}: {message}"])
      | .ok counts =>
          let lines ← LeanIn.Task.Async.ofIO peer.lines
          failures := failures ++ noRequestPeerFailures label lines counts
          failures := checkEq s!"{label} accepted connections" 0 counts.accepts failures
          pure failures
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

/-! ## Row 8 - mTLS preserved -/

def row8Failures (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "client-mtls-override-success-preserved"
  let expectedSubject ← opensslSubject certs.clientCert
  let mtlsArgs := #["--cert", certs.serverCert, "--key", certs.serverKey, "--alpn", "http1",
    "--require-client", "--client-ca", certs.clientCa]
  let successFailures ← withPeer s!"{label} (identified)" exe mtlsArgs fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let hosts ← IO.mkRef (#[] : Array String)
    let identity : Http.Client.ClientIdentity :=
      { certFile := certs.clientCert, keyFile := certs.clientKey }
    let config ← makeStandaloneConfig "127.0.0.1" peer.port .http1 (some certs.ca)
      (some "service.example.test") (recordingLoopbackResolver hosts) (some identity)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error error =>
          pure [s!"{label}: identified Standalone.new returned error {reprStr error}"]
      | .ok standalone => do
          let run ← Standalone.run standalone (requestFor "127.0.0.1" peer.port "/mtls")
          let mut failures := expectRunOkDirect label 200 1 (bodyFor "/mtls") run
          let closeOut ← Standalone.close standalone
          failures := failures ++ expectStandaloneCloseNone s!"{label} close" closeOut
          let closed ← LeanIn.Task.Async.ofIO (peer.waitForLine "CONN 0 CLOSED")
          if !closed then failures := failures ++ [s!"{label}: peer did not observe CONN 0 CLOSED"]
          match ← LeanIn.Task.Async.ofIO peer.snapshot with
          | .error message => pure (failures ++ [s!"{label}: {message}"])
          | .ok counts =>
              let lines ← LeanIn.Task.Async.ofIO peer.lines
              let seen ← LeanIn.Task.Async.ofIO (recordedHosts hosts)
              failures := failures ++ commonSingleConnectionFailures label peer.port lines counts
                "http/1.1" "service.example.test" (authFor peer.port)
                [("/mtls", "http/1.1")] 1 1
              failures := failures ++
                checkEq s!"{label} peer-observed client subject" [expectedSubject]
                  (subjectValues lines) []
              failures := checkEq s!"{label} resolver hosts" ["127.0.0.1"] seen failures
              pure failures
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  let missingFailures ← withPeer s!"{label} (missing-identity)" exe mtlsArgs fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← liveControls (some (Std.Time.Millisecond.Offset.ofNat 5000))
    let hosts ← IO.mkRef (#[] : Array String)
    let config ← makeStandaloneConfig "127.0.0.1" peer.port .http1 (some certs.ca)
      (some "service.example.test") (recordingLoopbackResolver hosts)
    let expected : Http.Session.Failure TransportLeanin.Client.Error :=
      .transport (.transport (.tlsFailed .clientIdentityRequired))
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error error =>
          pure [s!"{label}: missing-identity Standalone.new returned error {reprStr error}"]
      | .ok standalone => do
          let run ← Standalone.run standalone (requestFor "127.0.0.1" peer.port "/mtls")
          let mut failures := expectRunFailureExact s!"{label} (missing-identity)" expected run
          let closeOut ← Standalone.close standalone
          failures := failures ++
            expectStandaloneCloseNone s!"{label} (missing-identity) close" closeOut
          match ← LeanIn.Task.Async.ofIO peer.snapshot with
          | .error message => pure (failures ++ [s!"{label}: {message}"])
          | .ok counts =>
              let lines ← LeanIn.Task.Async.ofIO peer.lines
              pure (failures ++ noRequestPeerFailures
                s!"{label} (missing-identity)" lines counts)
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  pure (successFailures ++ missingFailures)

/-! ## Row 9 - none default preserved -/

def row9Failures (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "client-default-none-preserved"
  withPeer label exe (peerServing certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let hosts ← IO.mkRef (#[] : Array String)
    let config ← makeStandaloneConfig "service.example.test" peer.port .http2
      (some certs.ca) none (recordingLoopbackResolver hosts)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error error => pure [s!"{label}: Standalone.new returned error {reprStr error}"]
      | .ok standalone => do
          let run ← Standalone.run standalone
            (requestFor "service.example.test" peer.port "/default")
          let mut failures := expectRunOkDirect label 200 2 (bodyFor "/default") run
          let closeOut ← Standalone.close standalone
          failures := failures ++ expectStandaloneCloseNone s!"{label} close" closeOut
          let closed ← LeanIn.Task.Async.ofIO (peer.waitForLine "CONN 0 CLOSED")
          if !closed then failures := failures ++ [s!"{label}: peer did not observe CONN 0 CLOSED"]
          match ← LeanIn.Task.Async.ofIO peer.snapshot with
          | .error message => pure (failures ++ [s!"{label}: {message}"])
          | .ok counts =>
              let lines ← LeanIn.Task.Async.ofIO peer.lines
              let seen ← LeanIn.Task.Async.ofIO (recordedHosts hosts)
              failures := failures ++ commonSingleConnectionFailures label peer.port lines counts
                "h2" "service.example.test" s!"service.example.test:{peer.port}"
                [("/default", "h2")] 1 1
              failures := checkEq s!"{label} resolver hosts" ["service.example.test"] seen failures
              pure failures
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

/-! ## Row 10 - pure PoolKey equality -/

def row10Failures : IO (List String) := do
  let label := "client-poolkey-equality-includes-server-name-excludes-resolver"
  let url := httpsUrl "127.0.0.1" 443 "/"
  match Http.Client.Origin.ofUrl? url with
  | none => pure [s!"{label}: Origin.ofUrl? returned none for {url.render}"]
  | some origin =>
      let hostsA ← IO.mkRef (#[] : Array String)
      let hostsB ← IO.mkRef (#[] : Array String)
      let resolverA := recordingLoopbackResolver hostsA
      let resolverB := recordingLoopbackResolver hostsB
      let noneConfig := makeConnectionConfig .http2 (some "/tmp/ca.pem") none resolverA
      let serviceConfig := makeConnectionConfig .http2 (some "/tmp/ca.pem")
        (some "service.example.test") resolverA
      let altConfig := makeConnectionConfig .http2 (some "/tmp/ca.pem")
        (some "alt.example.test") resolverA
      let serviceOtherResolver := makeConnectionConfig .http2 (some "/tmp/ca.pem")
        (some "service.example.test") resolverB
      let keyNone := noneConfig.poolKey origin
      let keyService := serviceConfig.poolKey origin
      let keyAlt := altConfig.poolKey origin
      let keyServiceB := serviceOtherResolver.poolKey origin
      let failures : List String :=
        checkTrue "none vs service unequal" (keyNone != keyService) []
        ++ checkTrue "service vs alt unequal" (keyService != keyAlt) []
        ++ checkTrue "same serverName different resolver equal" (keyService == keyServiceB) []
        ++ checkEq "key none serverName" (none : Option String) keyNone.tls.serverName []
        ++ checkEq "key service serverName" (some "service.example.test")
             keyService.tls.serverName []
        ++ checkEq "key alt serverName" (some "alt.example.test") keyAlt.tls.serverName []
      pure (failures.map fun failure => s!"{label}: {failure}")

/-! ## Row 11 - standalone different overrides isolated -/

def standaloneIsolationPhase (label : String) (exe : String) (certs : CertPaths)
    (sniA sniB pathA pathB : String) (requireDistinct : Bool) : IO (List String) := do
  withPeer label exe (peerServing certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let hosts ← IO.mkRef (#[] : Array String)
    let resolver := recordingLoopbackResolver hosts
    let configA ← makeStandaloneConfig "127.0.0.1" peer.port .http2 (some certs.ca)
      (some sniA) resolver
    let configB ← makeStandaloneConfig "127.0.0.1" peer.port .http2 (some certs.ca)
      (some sniB) resolver
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e configA controls with
      | .error error => pure [s!"{label}: Standalone.new A returned error {reprStr error}"]
      | .ok standaloneA =>
          match ← Standalone.new e configB controls with
          | .error error =>
              let _ ← Standalone.close standaloneA
              pure [s!"{label}: Standalone.new B returned error {reprStr error}"]
          | .ok standaloneB => do
              let mut failures : List String := []
              let runA ← Standalone.run standaloneA (requestFor "127.0.0.1" peer.port pathA)
              failures := failures ++ expectRunOkDirect s!"{label} A {pathA}" 200 2
                (bodyFor pathA) runA
              let runB ← Standalone.run standaloneB (requestFor "127.0.0.1" peer.port pathB)
              failures := failures ++ expectRunOkDirect s!"{label} B {pathB}" 200 2
                (bodyFor pathB) runB
              let closeA ← Standalone.close standaloneA
              failures := failures ++ expectStandaloneCloseNone s!"{label} close A" closeA
              let closeB ← Standalone.close standaloneB
              failures := failures ++ expectStandaloneCloseNone s!"{label} close B" closeB
              let closed0 ← LeanIn.Task.Async.ofIO (peer.waitForLine "CONN 0 CLOSED")
              let closed1 ← LeanIn.Task.Async.ofIO (peer.waitForLine "CONN 1 CLOSED")
              if !closed0 then failures := failures ++ [s!"{label}: peer did not observe CONN 0 CLOSED"]
              if !closed1 then failures := failures ++ [s!"{label}: peer did not observe CONN 1 CLOSED"]
              match ← LeanIn.Task.Async.ofIO peer.snapshot with
              | .error message => pure (failures ++ [s!"{label}: {message}"])
              | .ok counts => do
                  let lines ← LeanIn.Task.Async.ofIO peer.lines
                  let seen ← LeanIn.Task.Async.ofIO (recordedHosts hosts)
                  let conns := connRecords lines
                  let reqs := reqRecords lines
                  let rowChecks : List String :=
                    checkEq "accepted connections" 2 counts.accepts []
                    ++ checkEq "completed handshakes" 2 counts.handshakes []
                    ++ checkEq "observed requests" 2 counts.requests []
                    ++ checkTrue "positive request bytes" (counts.requestBytes > 0) []
                    ++ checkEq "connection records" 2 conns.length []
                    ++ (if conns.all (fun record => record.alpn == "h2") then []
                        else [s!"expected ALPN h2 on both connections, got {reprStr conns}"])
                    ++ (if requireDistinct then
                          (if conns.any (fun record => record.sni == sniA)
                             && conns.any (fun record => record.sni == sniB)
                             && (conns.filter (fun record => record.sni == sniA)).length == 1
                             && (conns.filter (fun record => record.sni == sniB)).length == 1 then []
                           else [s!"expected distinct SNIs {sniA} and {sniB}, got {reprStr conns}"])
                        else
                          (if conns.all (fun record => record.sni == sniA) then []
                           else [s!"expected SNI {sniA} on both connections, got {reprStr conns}"]))
                    ++ checkEq "request paths/protocols"
                         [(pathA, "h2"), (pathB, "h2")]
                         (reqs.map fun record => (record.path, record.proto)) []
                    ++ (if reqs.all (fun record => record.authority == authFor peer.port) then []
                        else [s!"expected authority {authFor peer.port} on both requests, got {reprStr reqs}"])
                    ++ (match reqs.find? (fun record => record.path == pathA),
                               reqs.find? (fun record => record.path == pathB) with
                        | some first, some second =>
                            (if first.conn != second.conn then []
                             else [s!"{pathA} and {pathB} shared connection {first.conn}"])
                            ++ (match observedSniForConn? lines first.conn,
                                       observedSniForConn? lines second.conn with
                                | some firstSni, some secondSni =>
                                    checkEq s!"{pathA} connection SNI" sniA firstSni []
                                    ++ checkEq s!"{pathB} connection SNI" sniB secondSni []
                                | _, _ => [s!"missing SNI for request connections"])
                        | _, _ => [s!"missing request record for {pathA} or {pathB}"])
                    ++ (if (closedRecords lines).contains 0 && (closedRecords lines).contains 1 then []
                        else [s!"expected both connection closes, got {reprStr (closedRecords lines)}"])
                    ++ (if !seen.isEmpty && seen.all (fun host => host == "127.0.0.1") then []
                        else [s!"expected resolver lookups only for 127.0.0.1, got {reprStr seen}"])
                  pure (failures ++ (rowChecks.map fun failure => s!"{label}: {failure}"))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def row11Failures (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "client-standalone-different-overrides-isolated"
  let different ← standaloneIsolationPhase label exe certs
    "service.example.test" "alt.example.test" "/a" "/b" true
  let equal ← standaloneIsolationPhase s!"{label} (equal-control)" exe certs
    "service.example.test" "service.example.test" "/c" "/d" false
  pure (different ++ equal)

/-! ## Row 12 - OriginPool same override shared -/

def row12Failures (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "client-originpool-same-override-shared"
  withPeer label exe (peerServing certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let hostsA ← IO.mkRef (#[] : Array String)
    let hostsB ← IO.mkRef (#[] : Array String)
    let pool ← OriginPool.new e controls
    let configA := makeClientConfig .http2 (some certs.ca) (some "service.example.test")
      (recordingLoopbackResolver hostsA) (some pool)
    let configB := makeClientConfig .http2 (some certs.ca) (some "service.example.test")
      (recordingLoopbackResolver hostsB) (some pool)
    let driver : LeanIn.Task.Async (List String) := do
      match ← LeanIn.Task.Async.ofIO (Client.new e configA controls) with
      | .error error => pure [s!"{label}: Client.new A returned error {reprStr error}"]
      | .ok clientA =>
          match ← LeanIn.Task.Async.ofIO (Client.new e configB controls) with
          | .error error =>
              let _ ← runUnpinnedIO push (Client.close clientA)
              pure [s!"{label}: Client.new B returned error {reprStr error}"]
          | .ok clientB => do
              let mut failures : List String := []
              let a1 ← callOnWorker e 0
                (pinnedAsync (Client.run clientA (requestFor "127.0.0.1" peer.port "/a1")))
              failures := failures ++ expectWorkerRunOk s!"{label} A /a1" 200 2
                (bodyFor "/a1") a1
              let b1 ← callOnWorker e 0
                (pinnedAsync (Client.run clientB (requestFor "127.0.0.1" peer.port "/b1")))
              failures := failures ++ expectWorkerRunOk s!"{label} B /b1" 200 2
                (bodyFor "/b1") b1
              let closeA ← runUnpinnedIO push (Client.close clientA)
              failures := failures ++ expectClientCloseNone s!"{label} Client.close A" closeA
              let b2 ← callOnWorker e 0
                (pinnedAsync (Client.run clientB (requestFor "127.0.0.1" peer.port "/b2")))
              failures := failures ++ expectWorkerRunOk s!"{label} B /b2 after A close" 200 2
                (bodyFor "/b2") b2
              match ← LeanIn.Task.Async.ofIO peer.snapshot with
              | .error message =>
                  failures := failures ++ [s!"{label}: {message}"]
              | .ok counts => do
                  failures := failures ++
                    checkEq s!"{label} accepted connections after A close" 1 counts.accepts []
                  failures := failures ++
                    checkEq s!"{label} observed requests after A close" 3 counts.requests []
              let closeB ← runUnpinnedIO push (Client.close clientB)
              failures := failures ++ expectClientCloseNone s!"{label} Client.close B" closeB
              let closed ← LeanIn.Task.Async.ofIO (peer.waitForLine "CONN 0 CLOSED")
              if !closed then
                failures := failures ++ [s!"{label}: peer did not observe CONN 0 CLOSED after B close"]
              let _ ← runUnpinnedIO push (OriginPool.close pool)
              match ← LeanIn.Task.Async.ofIO peer.snapshot with
              | .error message => pure (failures ++ [s!"{label}: {message}"])
              | .ok counts => do
                  let lines ← LeanIn.Task.Async.ofIO peer.lines
                  let seenA ← LeanIn.Task.Async.ofIO (recordedHosts hostsA)
                  let seenB ← LeanIn.Task.Async.ofIO (recordedHosts hostsB)
                  let allSeen := seenA ++ seenB
                  let rowChecks : List String :=
                    checkEq "accepted connections" 1 counts.accepts []
                    ++ checkEq "completed handshakes" 1 counts.handshakes []
                    ++ checkEq "observed requests" 3 counts.requests []
                    ++ checkTrue "positive request bytes" (counts.requestBytes > 0) []
                    ++ commonSingleConnectionFailures "single" peer.port lines counts
                         "h2" "service.example.test" (authFor peer.port)
                         [("/a1", "h2"), ("/b1", "h2"), ("/b2", "h2")] 1 3
                    ++ (if (closedRecords lines).contains 0 then []
                        else [s!"expected connection 0 close record, got {reprStr (closedRecords lines)}"])
                    ++ (if !allSeen.isEmpty && allSeen.all (fun host => host == "127.0.0.1") then []
                        else [s!"expected resolver lookups only for 127.0.0.1, got {reprStr allSeen}"])
                  pure (failures ++ (rowChecks.map fun failure => s!"{label}: {failure}"))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

/-! ## Row 13 - OriginPool different overrides isolated -/

def row13Failures (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "client-originpool-different-overrides-isolated"
  withPeer label exe (peerServing certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let hostsA ← IO.mkRef (#[] : Array String)
    let hostsB ← IO.mkRef (#[] : Array String)
    let pool ← OriginPool.new e controls
    let configA := makeClientConfig .http2 (some certs.ca) (some "service.example.test")
      (recordingLoopbackResolver hostsA) (some pool)
    let configB := makeClientConfig .http2 (some certs.ca) (some "alt.example.test")
      (recordingLoopbackResolver hostsB) (some pool)
    let driver : LeanIn.Task.Async (List String) := do
      match ← LeanIn.Task.Async.ofIO (Client.new e configA controls) with
      | .error error => pure [s!"{label}: Client.new A returned error {reprStr error}"]
      | .ok clientA =>
          match ← LeanIn.Task.Async.ofIO (Client.new e configB controls) with
          | .error error =>
              let _ ← runUnpinnedIO push (Client.close clientA)
              pure [s!"{label}: Client.new B returned error {reprStr error}"]
          | .ok clientB => do
              let mut failures : List String := []
              let a1 ← callOnWorker e 0
                (pinnedAsync (Client.run clientA (requestFor "127.0.0.1" peer.port "/a1")))
              failures := failures ++ expectWorkerRunOk s!"{label} A /a1" 200 2
                (bodyFor "/a1") a1
              let b1 ← callOnWorker e 0
                (pinnedAsync (Client.run clientB (requestFor "127.0.0.1" peer.port "/b1")))
              failures := failures ++ expectWorkerRunOk s!"{label} B /b1" 200 2
                (bodyFor "/b1") b1
              match ← LeanIn.Task.Async.ofIO peer.snapshot with
              | .error message =>
                  failures := failures ++ [s!"{label}: {message}"]
              | .ok counts1 => do
                  let lines1 ← LeanIn.Task.Async.ofIO peer.lines
                  let conns1 := connRecords lines1
                  let reqs1 := reqRecords lines1
                  let initial : List String :=
                    checkEq "accepted connections initial" 2 counts1.accepts []
                    ++ checkEq "completed handshakes initial" 2 counts1.handshakes []
                    ++ checkEq "observed requests initial" 2 counts1.requests []
                    ++ checkEq "connection records initial" 2 conns1.length []
                    ++ (if conns1.all (fun record => record.alpn == "h2") then []
                        else [s!"expected ALPN h2 on both connections, got {reprStr conns1}"])
                    ++ (if conns1.any (fun record => record.sni == "service.example.test")
                           && conns1.any (fun record => record.sni == "alt.example.test")
                           && (conns1.filter (fun record => record.sni == "service.example.test")).length == 1
                           && (conns1.filter (fun record => record.sni == "alt.example.test")).length == 1 then []
                        else [s!"expected SNIs service.example.test and alt.example.test, got {reprStr conns1}"])
                    ++ (if reqs1.all (fun record => record.authority == authFor peer.port) then []
                        else [s!"expected authority {authFor peer.port} on requests, got {reprStr reqs1}"])
                    ++ (match reqs1.find? (fun record => record.path == "/a1"),
                               reqs1.find? (fun record => record.path == "/b1") with
                        | some first, some second =>
                            (if first.conn != second.conn then []
                             else [s!"/a1 and /b1 shared connection {first.conn}"])
                            ++ (match observedSniForConn? lines1 first.conn,
                                       observedSniForConn? lines1 second.conn with
                                | some firstSni, some secondSni =>
                                    checkEq "/a1 connection SNI" "service.example.test" firstSni []
                                    ++ checkEq "/b1 connection SNI" "alt.example.test" secondSni []
                                | _, _ => [s!"missing SNI for initial request connections"])
                        | _, _ => [s!"missing initial request record for /a1 or /b1"])
                  failures := failures ++ initial.map fun failure => s!"{label}: {failure}"
                  pure ()
              let a2 ← callOnWorker e 0
                (pinnedAsync (Client.run clientA (requestFor "127.0.0.1" peer.port "/a2")))
              failures := failures ++ expectWorkerRunOk s!"{label} A /a2" 200 2
                (bodyFor "/a2") a2
              let b2 ← callOnWorker e 0
                (pinnedAsync (Client.run clientB (requestFor "127.0.0.1" peer.port "/b2")))
              failures := failures ++ expectWorkerRunOk s!"{label} B /b2" 200 2
                (bodyFor "/b2") b2
              let closeA ← runUnpinnedIO push (Client.close clientA)
              failures := failures ++ expectClientCloseNone s!"{label} Client.close A" closeA
              let closeB ← runUnpinnedIO push (Client.close clientB)
              failures := failures ++ expectClientCloseNone s!"{label} Client.close B" closeB
              let closed0 ← LeanIn.Task.Async.ofIO (peer.waitForLine "CONN 0 CLOSED")
              let closed1 ← LeanIn.Task.Async.ofIO (peer.waitForLine "CONN 1 CLOSED")
              if !closed0 then failures := failures ++ [s!"{label}: peer did not observe CONN 0 CLOSED"]
              if !closed1 then failures := failures ++ [s!"{label}: peer did not observe CONN 1 CLOSED"]
              let _ ← runUnpinnedIO push (OriginPool.close pool)
              match ← LeanIn.Task.Async.ofIO peer.snapshot with
              | .error message => pure (failures ++ [s!"{label}: {message}"])
              | .ok counts => do
                  let lines ← LeanIn.Task.Async.ofIO peer.lines
                  let reqs := reqRecords lines
                  let conns := connRecords lines
                  let rowChecks : List String :=
                    checkEq "accepted connections" 2 counts.accepts []
                    ++ checkEq "completed handshakes" 2 counts.handshakes []
                    ++ checkEq "observed requests" 4 counts.requests []
                    ++ checkTrue "positive request bytes" (counts.requestBytes > 0) []
                    ++ checkEq "connection records" 2 conns.length []
                    ++ checkEq "request paths/protocols"
                         [("/a1", "h2"), ("/b1", "h2"), ("/a2", "h2"), ("/b2", "h2")]
                         (reqs.map fun record => (record.path, record.proto)) []
                    ++ (if reqs.all (fun record => record.authority == authFor peer.port) then []
                        else [s!"expected authority {authFor peer.port} on requests, got {reprStr reqs}"])
                    ++ (match reqs.find? (fun record => record.path == "/a1"),
                               reqs.find? (fun record => record.path == "/a2"),
                               reqs.find? (fun record => record.path == "/b1"),
                               reqs.find? (fun record => record.path == "/b2") with
                        | some aOne, some aTwo, some bOne, some bTwo =>
                            (if aOne.conn == aTwo.conn then []
                             else [s!"/a2 used connection {aTwo.conn} instead of {aOne.conn}"])
                            ++ (if bOne.conn == bTwo.conn then []
                                else [s!"/b2 used connection {bTwo.conn} instead of {bOne.conn}"])
                            ++ (if aOne.conn != bOne.conn then []
                                else [s!"A and B shared connection {aOne.conn}"])
                        | _, _, _, _ => [s!"missing request records for repeat requests"])
                    ++ (if (closedRecords lines).contains 0 && (closedRecords lines).contains 1 then []
                        else [s!"expected both connection close records, got {reprStr (closedRecords lines)}"])
                  pure (failures ++ (rowChecks.map fun failure => s!"{label}: {failure}"))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

end TlsServerNameClientContract

open TlsServerNameClientContract

def main (_args : List String) : IO UInt32 := do
  let peerEnv? ← IO.getEnv "TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_PEER"
  let certsEnv? ← IO.getEnv "TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_CERTS"
  match peerEnv?, certsEnv? with
  | some exe, some certsDir =>
      let certs := certPaths certsDir
      let rows : List (String × IO (List String)) :=
        [ ("client-standalone-override-protocol-matrix",
            protocolMatrixRow "client-standalone-override-protocol-matrix" exe certs
              fun label exe certs mode => standaloneMode label exe certs mode)
        , ("client-client-override-protocol-matrix",
            protocolMatrixRow "client-client-override-protocol-matrix" exe certs
              fun label exe certs mode => clientMode label exe certs false mode)
        , ("client-originpool-override-protocol-matrix",
            protocolMatrixRow "client-originpool-override-protocol-matrix" exe certs
              fun label exe certs mode => clientMode label exe certs true mode)
        , ("client-no-override-hostname-mismatch", row4Failures exe certs)
        , ("client-wrong-override-hostname-mismatch", row5Failures exe certs)
        , ("client-untrusted-ca-refusal", row6Failures exe certs)
        , ("client-invalid-override-setup", row7Failures exe certs)
        , ("client-mtls-override-success-preserved", row8Failures exe certs)
        , ("client-default-none-preserved", row9Failures exe certs)
        , ("client-poolkey-equality-includes-server-name-excludes-resolver", row10Failures)
        , ("client-standalone-different-overrides-isolated", row11Failures exe certs)
        , ("client-originpool-same-override-shared", row12Failures exe certs)
        , ("client-originpool-different-overrides-isolated", row13Failures exe certs)
        ]
      let mut allPassed := true
      for (id, action) in rows do
        let failures ←
          try action
          catch error => pure [s!"the row threw: {error}"]
        let passed ← finishRow id failures
        if !passed then allPassed := false
      if allPassed then
        IO.println "TLS server-name client contract: all rows passed"
        pure 0
      else
        IO.println "TLS server-name client contract: one or more rows failed"
        pure 1
  | _, _ =>
      IO.println
        "FAIL environment: set TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_PEER and TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_CERTS"
      pure 2

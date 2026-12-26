/-
  Behavior contract for the TLS server-name override on the direct TransportLeanin HTTPS routes.

  Actor: a Lean caller using the public `TransportLeanin.openStream`, `openExchange`, `connect`,
  and `Negotiation.openStream` / `Negotiation.openExchange` entry points with an injected
  recording resolver.

  Boundary: public call results and exact typed `TransportLeanin.Error` values, the resolver's
  recorded lookup hosts, and a check-owned loopback TLS peer's accepted-connection count,
  request-head report, observed `Host` header, and echoed client-certificate subject.

  Run from the package directory after generating the runtime certificates and compiling the
  peer into a temporary artifact directory:
    TRANSPORT_LEANIN_TLS_SERVER_NAME_PEER=<peer> \
    TRANSPORT_LEANIN_TLS_SERVER_NAME_CERTS=<certs> \
    lake exe transport-leanin-tls-server-name-contract
-/
import TransportLeanin
import TransportLeanin.Negotiation
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Net.Resolver
import Std.Sync.Mutex

open Http
open TransportLeanin

namespace TlsServerNameContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def finishRow (label : String) (failures : List String) : IO Unit := do
  match failures with
  | [] => IO.println s!"PASS {label}"
  | fs => IO.println s!"FAIL {label}: {String.intercalate "; " fs}"

def checkEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α)
    (failures : List String) : List String :=
  if expected == actual then failures
  else failures ++ [s!"{label}: expected {repr expected}, got {repr actual}"]

def checkTrue (label : String) (condition : Bool) (failures : List String) : List String :=
  if condition then failures
  else failures ++ [s!"{label}: condition was false"]

def utf8 (text : String) : ByteArray := text.toUTF8

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none => s!"<{bytes.size} octets>"

def checkBytesEq (label : String) (expected actual : ByteArray) (failures : List String) :
    List String :=
  if expected == actual then failures
  else failures ++ [s!"{label}: expected {describeBytes expected}, got {describeBytes actual}"]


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

def withPeer (executable : String) (args : Array String)
    (body : Peer → IO (List String)) : IO (List String) := do
  try
    let peer ← startPeer executable args
    let result ←
      try body peer
      catch error => pure [s!"peer body threw: {error}"]
    peer.stop
    pure result
  catch error => pure [s!"peer start failed: {error}"]

def parseCountLine (line : String) (tag : String) : Option Nat :=
  if line.startsWith tag then
    (line.drop tag.length).toString.trimAscii.toString.toNat?
  else
    none

partial def nextCount (peer : Peer) (tag : String) (fuel : Nat) : IO (Option Nat) := do
  if fuel == 0 then pure none
  else
    let line ← peer.nextLine
    match parseCountLine line tag with
    | some value => pure (some value)
    | none => nextCount peer tag (fuel - 1)

structure PeerCounts where
  accepts : Nat
  requests : Nat
  requestBytes : Nat

def peerCounts (peer : Peer) : IO (Except String PeerCounts) := do
  peer.sendLine "COUNT"
  match ← nextCount peer "ACCEPT_COUNT " 128 with
  | none => pure (.error "no ACCEPT_COUNT line")
  | some accepts =>
    match ← nextCount peer "REQUEST_COUNT " 8 with
    | none => pure (.error "no REQUEST_COUNT line")
    | some requests =>
      match ← nextCount peer "REQUEST_BYTES " 8 with
      | none => pure (.error "no REQUEST_BYTES line")
      | some requestBytes => pure (.ok { accepts, requests, requestBytes })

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

partial def readPeerHead (peer : Peer) (fuel : Nat) : IO (Except String ByteArray) := do
  if fuel == 0 then pure (.error "no HEAD line from peer")
  else
    let line ← peer.nextLine
    if line.startsWith "HEAD " then
      match decodeHex (line.drop 5).toString with
      | some bytes => pure (.ok bytes)
      | none => pure (.error s!"malformed HEAD line {reprStr line}")
    else
      readPeerHead peer (fuel - 1)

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

/-! ## Injected resolver and stream helpers -/

def recordingLoopbackResolver (hosts : IO.Ref (Array String)) : LeanIn.Net.Resolver :=
  { source := .custom
    resolve := fun host port => do
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        let current ← hosts.get
        hosts.set (current.push host))
      pure #[LeanIn.Net.Resolved.ofAddress (LeanIn.Runtime.loopback port.toUInt16)] }

def recordedHosts (hosts : IO.Ref (Array String)) : IO (List String) := do
  pure (← hosts.get).toList

def freshControls (e : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  Controls.withoutStop hooks clock

def liveControls (readDeadline : Option Std.Time.Millisecond.Offset := none) :
    IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let cell ← LeanIn.Task.Join.new
  let token ← LeanIn.Task.Cancel.new
  pure { hooks := hooks, clock := LeanIn.Runtime.Clock.live hooks,
         stop := ⟨cell, token⟩, readDeadline := readDeadline }

def httpsUrl (host : String) (port : Nat) (path : String) : Url :=
  { scheme := "https", host := host, port := some port, path := path }

def getRequest (url : Url) : Request := { method := .get, url := url }

def configFor (certsDir : String) (override : Option String) (resolver : LeanIn.Net.Resolver)
    (caFile : Option String := none) : Config :=
  { caFile := caFile.getD (certsDir ++ "/ca.crt")
    tlsServerName := override
    resolver := resolver
    connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000 }

structure Drained where
  pieces : Array Http.StreamPiece
  outcome : Except Error Unit

partial def drain (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (stream : Stream)
    (pieces : Array Http.StreamPiece) : IO Drained := do
  match ← runEA lp e (Stream.read? stream) with
  | .ok none => pure { pieces, outcome := .ok () }
  | .ok (some piece) => drain lp e stream (pieces.push piece)
  | .error error => pure { pieces, outcome := .error error }

def dataBytes (pieces : Array Http.StreamPiece) : ByteArray :=
  pieces.foldl (fun acc piece =>
    match piece with
    | .data bytes => acc ++ bytes
    | .trailers _ => acc) ByteArray.empty

def closeStream (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (stream : Stream) : IO Unit := do
  let _ ← runEA lp e (Stream.close stream)
  pure ()

/-! ## Row 1 - direct route success with a server-name override -/

def successRoute (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) (route : String) : IO (List String) :=
  withPeer executable #["--cert", certsDir ++ "/server.crt", "--key", certsDir ++ "/server.key"]
    fun peer => do
      let hosts ← IO.mkRef (#[] : Array String)
      let config := configFor certsDir (some "service.example.test")
        (recordingLoopbackResolver hosts)
      let request := getRequest (httpsUrl "127.0.0.1" peer.port "/ok")
      let controls ← freshControls e
      let mut failures : List String := []
      match route with
      | "openStream" =>
        match ← runEA lp e (openStream config request controls) with
        | .error error => failures := failures ++ [s!"openStream ended as {reprStr error}"]
        | .ok stream =>
          failures := checkEq "status" 200 stream.response.status.code failures
          let drained ← drain lp e stream #[]
          failures := checkBytesEq "body" (utf8 "ok") (dataBytes drained.pieces) failures
          failures := match drained.outcome with
            | .ok () => failures
            | .error error => failures ++ [s!"read ended as {reprStr error}"]
          closeStream lp e stream
      | "openExchange" =>
        match ← runEA lp e (openExchange config request controls) with
        | .error error => failures := failures ++ [s!"openExchange ended as {reprStr error}"]
        | .ok exchange =>
          let mut headSeen := false
          let mut pulling := true
          let mut fuel := 32
          while pulling && fuel > 0 do
            fuel := fuel - 1
            match ← runEA lp e (Exchange.nextEvent exchange) with
            | .ok none => pulling := false
            | .ok (some (.head response)) =>
              headSeen := true
              failures := checkEq "status" 200 response.status.code failures
            | .ok (some (.piece _)) => pure ()
            | .error error =>
              pulling := false
              failures := failures ++ [s!"nextEvent ended as {reprStr error}"]
          failures := checkTrue "response head" headSeen failures
          match ← runEA lp e (Exchange.close exchange) with
          | .ok (.ok ()) => pure ()
          | .ok (.error error) => failures := failures ++ [s!"close ended as {reprStr error}"]
          | .error error => failures := failures ++ [s!"close threw {reprStr error}"]
      | "connect" =>
        match ← runEA lp e (connect config request controls) with
        | .error error => failures := failures ++ [s!"connect ended as {reprStr error}"]
        | .ok connection =>
          match ← runEA lp e (Connection.start connection request controls .closing) with
          | .error error => failures := failures ++ [s!"start threw {reprStr error}"]
          | .ok (.error error) => failures := failures ++ [s!"start ended as {reprStr error}"]
          | .ok (.ok stream) =>
            failures := checkEq "status" 200 stream.response.status.code failures
            let drained ← drain lp e stream #[]
            failures := checkBytesEq "body" (utf8 "ok") (dataBytes drained.pieces) failures
            failures := match drained.outcome with
              | .ok () => failures
              | .error error => failures ++ [s!"read ended as {reprStr error}"]
            closeStream lp e stream
          match ← runEA lp e (Connection.close connection) with
          | .ok (.ok ()) => pure ()
          | .ok (.error error) => failures := failures ++ [s!"connection close ended as {reprStr error}"]
          | .error error => failures := failures ++ [s!"connection close threw {reprStr error}"]
      | _ => failures := failures ++ [s!"unknown route {route}"]
      match ← readPeerHead peer 64 with
      | .error message => failures := failures ++ [message]
      | .ok head => failures := checkHead head "/ok" s!"127.0.0.1:{peer.port}" failures
      match ← peerCounts peer with
      | .error message => failures := failures ++ [message]
      | .ok counts =>
        failures := checkEq "accepted connections" 1 counts.accepts failures
        failures := checkEq "observed requests" 1 counts.requests failures
      let seen ← recordedHosts hosts
      failures := checkEq "resolver hosts" ["127.0.0.1"] seen failures
      pure failures

/-! ## Rows 2-4 - refusal rows -/

def refusedRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) (label : String) (override : Option String)
    (caFile : Option String) (expected : Tls.Error) : IO (List String) :=
  withPeer executable #["--cert", certsDir ++ "/server.crt", "--key", certsDir ++ "/server.key"]
    fun peer => do
      let hosts ← IO.mkRef (#[] : Array String)
      let config :=
        if caFile.isSome then
          { configFor certsDir override (recordingLoopbackResolver hosts) with
              caFile := caFile }
        else configFor certsDir override (recordingLoopbackResolver hosts)
      let request := getRequest (httpsUrl "127.0.0.1" peer.port "/ok")
      let controls ← freshControls e
      let mut failures : List String := []
      match ← runEA lp e (openStream config request controls) with
      | .ok stream =>
        closeStream lp e stream
        failures := failures ++ [s!"{label}: returned a stream instead of {reprStr (Error.tlsFailed expected)}"]
      | .error error =>
        failures := checkEq s!"{label} exact error" (Error.tlsFailed expected) error failures
      match ← peerCounts peer with
      | .error message => failures := failures ++ [message]
      | .ok counts =>
        failures := checkEq s!"{label} observed requests" 0 counts.requests failures
        failures := checkEq s!"{label} observed request bytes" 0 counts.requestBytes failures
      let seen ← recordedHosts hosts
      failures := checkEq s!"{label} resolver hosts" ["127.0.0.1"] seen failures
      pure failures

/-! ## Row 5 - invalid overrides refused before resolver and socket -/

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

def invalidOverrideRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) : IO (List String) :=
  withPeer executable #["--cert", certsDir ++ "/server.crt", "--key", certsDir ++ "/server.key"]
    fun peer => do
      let hosts ← IO.mkRef (#[] : Array String)
      let resolver := recordingLoopbackResolver hosts
      let controls ← freshControls e
      let mut failures : List String := []
      for (name, value) in invalidNames do
        let config := configFor certsDir (some value) resolver
        let request := getRequest (httpsUrl "127.0.0.1" peer.port "/ok")
        match ← runEA lp e (openStream config request controls) with
        | .ok stream =>
          closeStream lp e stream
          failures := failures ++ [s!"{name}: returned a stream"]
        | .error error =>
          failures := checkEq s!"{name} exact error" (Error.tlsFailed .setup) error failures
      let seen ← recordedHosts hosts
      failures := checkEq "resolver hosts" ([] : List String) seen failures
      match ← peerCounts peer with
      | .error message => failures := failures ++ [message]
      | .ok counts =>
        failures := checkEq "accepted connections" 0 counts.accepts failures
        failures := checkEq "observed requests" 0 counts.requests failures
      pure failures

/-! ## Row 6 - Negotiation preserves the override -/

def negotiationRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) : IO (List String) := do
  let streamFailures ← withPeer executable
      #["--cert", certsDir ++ "/server.crt", "--key", certsDir ++ "/server.key"] fun peer => do
    let hosts ← IO.mkRef (#[] : Array String)
    let config := configFor certsDir (some "service.example.test")
      (recordingLoopbackResolver hosts)
    let request := getRequest (httpsUrl "127.0.0.1" peer.port "/ok")
    let controls ← freshControls e
    let mut failures : List String := []
    match ← runEA lp e (Negotiation.openStream config request controls) with
    | .error error => failures := failures ++ [s!"negotiation openStream threw {reprStr error}"]
    | .ok (.error refusal) =>
      failures := failures ++ [s!"negotiation openStream refused {reprStr refusal}"]
    | .ok (.ok stream) =>
      failures := checkEq "status" 200 stream.response.status.code failures
      let drained ← drain lp e stream #[]
      failures := checkBytesEq "body" (utf8 "ok") (dataBytes drained.pieces) failures
      failures := match drained.outcome with
        | .ok () => failures
        | .error error => failures ++ [s!"read ended as {reprStr error}"]
      closeStream lp e stream
    match ← readPeerHead peer 64 with
    | .error message => failures := failures ++ [message]
    | .ok head => failures := checkHead head "/ok" s!"127.0.0.1:{peer.port}" failures
    let seen ← recordedHosts hosts
    failures := checkEq "resolver hosts" ["127.0.0.1"] seen failures
    match ← peerCounts peer with
    | .error message => failures := failures ++ [message]
    | .ok counts =>
      failures := checkEq "accepted connections" 1 counts.accepts failures
      failures := checkEq "observed requests" 1 counts.requests failures
    pure failures
  let exchangeFailures ← withPeer executable
      #["--cert", certsDir ++ "/server.crt", "--key", certsDir ++ "/server.key"] fun peer => do
    let hosts ← IO.mkRef (#[] : Array String)
    let config := configFor certsDir (some "service.example.test")
      (recordingLoopbackResolver hosts)
    let request := getRequest (httpsUrl "127.0.0.1" peer.port "/ok")
    let controls ← freshControls e
    let mut failures : List String := []
    match ← runEA lp e (Negotiation.openExchange config request controls) with
    | .error error => failures := failures ++ [s!"negotiation openExchange threw {reprStr error}"]
    | .ok (.error refusal) =>
      failures := failures ++ [s!"negotiation openExchange refused {reprStr refusal}"]
    | .ok (.ok exchange) =>
      let mut headSeen := false
      let mut pulling := true
      let mut fuel := 32
      while pulling && fuel > 0 do
        fuel := fuel - 1
        match ← runEA lp e (Exchange.nextEvent exchange) with
        | .ok none => pulling := false
        | .ok (some (.head response)) =>
          headSeen := true
          failures := checkEq "status" 200 response.status.code failures
        | .ok (some (.piece _)) => pure ()
        | .error error =>
          pulling := false
          failures := failures ++ [s!"nextEvent ended as {reprStr error}"]
      failures := checkTrue "response head" headSeen failures
      match ← runEA lp e (Exchange.close exchange) with
      | .ok (.ok ()) => pure ()
      | .ok (.error error) => failures := failures ++ [s!"close ended as {reprStr error}"]
      | .error error => failures := failures ++ [s!"close threw {reprStr error}"]
    match ← readPeerHead peer 64 with
    | .error message => failures := failures ++ [message]
    | .ok head => failures := checkHead head "/ok" s!"127.0.0.1:{peer.port}" failures
    let seen ← recordedHosts hosts
    failures := checkEq "resolver hosts" ["127.0.0.1"] seen failures
    match ← peerCounts peer with
    | .error message => failures := failures ++ [message]
    | .ok counts =>
      failures := checkEq "accepted connections" 1 counts.accepts failures
      failures := checkEq "observed requests" 1 counts.requests failures
    pure failures
  pure (streamFailures ++ exchangeFailures)

/-! ## Row 7 - mTLS identity preserved -/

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

def mtlsRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) : IO (List String) := do
  let expectedSubject ← opensslSubject (certsDir ++ "/client.crt")
  let identityFailures ← withPeer executable #[
      "--cert", certsDir ++ "/server.crt",
      "--key", certsDir ++ "/server.key",
      "--require-client",
      "--client-ca", certsDir ++ "/client-ca.crt"] fun peer => do
    let hosts ← IO.mkRef (#[] : Array String)
    let config := { configFor certsDir (some "service.example.test")
        (recordingLoopbackResolver hosts) with
      tlsClientCertFile := some (certsDir ++ "/client.crt")
      tlsClientKeyFile := some (certsDir ++ "/client.key") }
    let request := getRequest (httpsUrl "127.0.0.1" peer.port "/ok")
    let controls ← freshControls e
    let mut failures : List String := []
    match ← runEA lp e (openStream config request controls) with
    | .error error => failures := failures ++ [s!"identified openStream ended as {reprStr error}"]
    | .ok stream =>
      failures := checkEq "status" 200 stream.response.status.code failures
      let drained ← drain lp e stream #[]
      failures := checkBytesEq "body" (utf8 "ok") (dataBytes drained.pieces) failures
      failures := match drained.outcome with
        | .ok () => failures
        | .error error => failures ++ [s!"read ended as {reprStr error}"]
      closeStream lp e stream
    let mut sawHead := false
    let mut sawSubject : Option String := none
    for _ in List.range 8 do
      let line ← peer.nextLine
      if line.startsWith "HEAD " then
        match decodeHex (line.drop 5).toString with
        | some head => failures := checkHead head "/ok" s!"127.0.0.1:{peer.port}" failures
        | none => failures := failures ++ [s!"malformed HEAD {reprStr line}"]
        sawHead := true
      else if line.startsWith "SUBJECT " then
        sawSubject := some (line.drop 8).toString
      if sawHead && sawSubject.isSome then break
    failures := checkTrue "peer observed request head" sawHead failures
    failures := checkEq "peer-observed client subject" (some expectedSubject) sawSubject failures
    let seen ← recordedHosts hosts
    failures := checkEq "resolver hosts" ["127.0.0.1"] seen failures
    match ← peerCounts peer with
    | .error message => failures := failures ++ [message]
    | .ok counts =>
      failures := checkEq "accepted connections" 1 counts.accepts failures
      failures := checkEq "observed requests" 1 counts.requests failures
    pure failures
  let missingFailures ← withPeer executable #[
      "--cert", certsDir ++ "/server.crt",
      "--key", certsDir ++ "/server.key",
      "--require-client",
      "--client-ca", certsDir ++ "/client-ca.crt"] fun peer => do
    let hosts ← IO.mkRef (#[] : Array String)
    let config := configFor certsDir (some "service.example.test")
      (recordingLoopbackResolver hosts)
    let request := getRequest (httpsUrl "127.0.0.1" peer.port "/ok")
    let controls ← liveControls (some (Std.Time.Millisecond.Offset.ofNat 5000))
    let mut failures : List String := []
    match ← runEA lp e (openStream config request controls) with
    | .ok stream =>
      closeStream lp e stream
      failures := failures ++ ["missing-identity openStream returned a stream"]
    | .error error =>
      failures := checkEq "missing-identity exact error"
        (Error.tlsFailed .clientIdentityRequired) error failures
    match ← peerCounts peer with
    | .error message => failures := failures ++ [message]
    | .ok counts =>
      failures := checkEq "observed requests" 0 counts.requests failures
    pure failures
  pure (identityFailures ++ missingFailures)

/-! ## Row 8 - none default preserved -/

def defaultNoneRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) : IO (List String) :=
  withPeer executable #["--cert", certsDir ++ "/server.crt", "--key", certsDir ++ "/server.key"]
    fun peer => do
      let hosts ← IO.mkRef (#[] : Array String)
      let config := configFor certsDir none (recordingLoopbackResolver hosts)
      let request := getRequest (httpsUrl "service.example.test" peer.port "/ok")
      let controls ← freshControls e
      let mut failures : List String := []
      match ← runEA lp e (openStream config request controls) with
      | .error error => failures := failures ++ [s!"default-none openStream ended as {reprStr error}"]
      | .ok stream =>
        failures := checkEq "status" 200 stream.response.status.code failures
        let drained ← drain lp e stream #[]
        failures := checkBytesEq "body" (utf8 "ok") (dataBytes drained.pieces) failures
        failures := match drained.outcome with
          | .ok () => failures
          | .error error => failures ++ [s!"read ended as {reprStr error}"]
        closeStream lp e stream
      match ← readPeerHead peer 64 with
      | .error message => failures := failures ++ [message]
      | .ok head =>
        failures := checkHead head "/ok" s!"service.example.test:{peer.port}" failures
      let seen ← recordedHosts hosts
      failures := checkEq "resolver hosts" ["service.example.test"] seen failures
      match ← peerCounts peer with
      | .error message => failures := failures ++ [message]
      | .ok counts =>
        failures := checkEq "accepted connections" 1 counts.accepts failures
        failures := checkEq "observed requests" 1 counts.requests failures
      pure failures

/-! ## Unsupported certificate refusals -/

def certRefusalRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) : IO (List String) := do
  let untrusted ← refusedRow lp e executable certsDir "untrusted-ca" (some "service.example.test")
    (some (certsDir ++ "/untrusted-ca.crt")) .untrustedCa
  let unloadable ← refusedRow lp e executable certsDir "unloadable-ca" (some "service.example.test")
    (some (certsDir ++ "/bad-ca.crt")) .caFile
  let missing ← refusedRow lp e executable certsDir "missing-ca" (some "service.example.test")
    (some (certsDir ++ "/does-not-exist.crt")) .setup
  pure (untrusted ++ unloadable ++ missing)

end TlsServerNameContract

open TlsServerNameContract

def main (args : List String) : IO UInt32 := do
  let peer? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_TLS_SERVER_NAME_PEER"
  let certs? ←
    match args with
    | _ :: certs :: _ => pure (some certs)
    | _ => IO.getEnv "TRANSPORT_LEANIN_TLS_SERVER_NAME_CERTS"
  match peer?, certs? with
  | some executable, some certsDir => do
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcomes ← LeanIn.Runtime.withCarrierLoop fun lp => do
        let streamF ← successRoute lp executor executable certsDir "openStream"
        let exchangeF ← successRoute lp executor executable certsDir "openExchange"
        let connectF ← successRoute lp executor executable certsDir "connect"
        let mismatchF ← refusedRow lp executor executable certsDir "no-override"
          none none .hostnameMismatch
        let wrongF ← refusedRow lp executor executable certsDir "wrong-override"
          (some "wrong.example.test") none .hostnameMismatch
        let certF ← certRefusalRow lp executor executable certsDir
        let invalidF ← invalidOverrideRow lp executor executable certsDir
        let negotiationF ← negotiationRow lp executor executable certsDir
        let mtlsF ← mtlsRow lp executor executable certsDir
        let defaultF ← defaultNoneRow lp executor executable certsDir
        pure [
          ("h1-direct-override-success", streamF ++ exchangeF ++ connectF),
          ("h1-no-override-hostname-mismatch", mismatchF),
          ("h1-wrong-override-hostname-mismatch", wrongF),
          ("h1-untrusted-ca-refusal", certF),
          ("h1-invalid-override-setup", invalidF),
          ("h1-negotiation-preserves-override", negotiationF),
          ("h1-mtls-identity-preserved", mtlsF),
          ("h1-default-none-preserved", defaultF)
        ]
      LeanIn.Runtime.Io.stop
      let mut failed := false
      for (label, failures) in outcomes do
        finishRow label failures
        if !failures.isEmpty then failed := true
      if failed then
        IO.println "TLS server-name contract: at least one assertion failed"
        pure 1
      else
        IO.println "TLS server-name contract: all assertions passed"
        pure 0
  | _, _ => do
      IO.println
        "FAIL artifacts: set TRANSPORT_LEANIN_TLS_SERVER_NAME_PEER and TRANSPORT_LEANIN_TLS_SERVER_NAME_CERTS"
      pure 2

/-
  Behavior contract for the TLS server-name override on the WebSocketLeanin `wss` route.

  Actor: a Lean caller using `WebSocketLeanin.connect`, `sendText`, `receive?`, and `close` with
  `Config.transport.tlsServerName` and an injected recording resolver.

  Boundary: public call results and exact typed `WebSocketLeanin.Error` values, the resolver's
  recorded lookup hosts, and a check-owned loopback TLS WebSocket peer's accepted-connection
  count, request-head report, observed `Host` header, and echoed text message.

  Run from the package directory after generating the runtime certificates and compiling the
  peer into a temporary artifact directory:
    WEBSOCKET_LEANIN_TLS_SERVER_NAME_PEER=<peer> \
    WEBSOCKET_LEANIN_TLS_SERVER_NAME_CERTS=<certs> \
    lake exe websocket-leanin-tls-server-name-contract
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Net.Resolver
import Std.Sync.Mutex

open WebSocketLeanin

namespace TlsServerNameWssContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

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

def describeMessage : Option Message → String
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
  else none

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
  let failures := checkEq "Host header" [expectedHost] (headFieldValues head "host") failures
  let failures := checkEq "Connection header" ["Upgrade"] (headFieldValues head "connection") failures
  checkEq "Upgrade header" ["websocket"] (headFieldValues head "upgrade") failures

/-! ## Injected resolver and controls -/

def recordingLoopbackResolver (hosts : IO.Ref (Array String)) : LeanIn.Net.Resolver :=
  { source := .custom
    resolve := fun host port => do
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        let current ← hosts.get
        hosts.set (current.push host))
      pure #[LeanIn.Net.Resolved.ofAddress (LeanIn.Runtime.loopback port.toUInt16)] }

def recordedHosts (hosts : IO.Ref (Array String)) : IO (List String) := do
  pure (← hosts.get).toList

def unscriptedControls : IO TransportLeanin.Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let cell ← LeanIn.Task.Join.new
  let token ← LeanIn.Task.Cancel.new
  pure { hooks := hooks, clock := LeanIn.Runtime.Clock.live hooks,
         stop := ⟨cell, token⟩ }

def configFor (certsDir : String) (override : Option String)
    (resolver : LeanIn.Net.Resolver) : Config :=
  { transport := {
      caFile := some (certsDir ++ "/ca.crt")
      tlsServerName := override
      resolver := resolver
      connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000 }
    maxMessageBytes := 1048576 }

def wssUrl (port : Nat) (path : String) : String :=
  s!"wss://127.0.0.1:{port}{path}"

/-! ## Rows -/

def overrideRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) : IO (List String) :=
  withPeer executable #["--cert", certsDir ++ "/server.crt", "--key", certsDir ++ "/server.key"]
    fun peer => do
      let hosts ← IO.mkRef (#[] : Array String)
      let config := configFor certsDir (some "service.example.test")
        (recordingLoopbackResolver hosts)
      let controls ← unscriptedControls
      let mut failures : List String := []
      match ← runEA lp e (connect config (wssUrl peer.port "/echo") controls) with
      | .error error => failures := failures ++ [s!"connect ended as {reprStr error}"]
      | .ok client =>
        match ← readPeerHead peer 64 with
        | .error message => failures := failures ++ [message]
        | .ok head =>
          failures := checkHead head "/echo" s!"127.0.0.1:{peer.port}" failures
        match ← runEA lp e (sendText client "example-override") with
        | .error error => failures := failures ++ [s!"sendText ended as {reprStr error}"]
        | .ok () =>
          match ← runEA lp e (receive? client) with
          | .error error => failures := failures ++ [s!"receive? ended as {reprStr error}"]
          | .ok message =>
            match message with
            | some (.text "example-override") => pure ()
            | other => failures := failures ++
                [s!"echoed message: expected text \"example-override\", got {describeMessage other}"]
        match ← runEA lp e (close client) with
        | .error error => failures := failures ++ [s!"close ended as {reprStr error}"]
        | .ok () => pure ()
        let seen ← recordedHosts hosts
        failures := checkEq "resolver hosts" ["127.0.0.1"] seen failures
        match ← peerCounts peer with
        | .error message => failures := failures ++ [message]
        | .ok counts =>
          failures := checkEq "accepted connections" 1 counts.accepts failures
          failures := checkEq "observed requests" 1 counts.requests failures
      pure failures

def refusedRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) (label : String) (override : Option String)
    (expected : TransportLeanin.Error) : IO (List String) :=
  withPeer executable #["--cert", certsDir ++ "/server.crt", "--key", certsDir ++ "/server.key"]
    fun peer => do
      let hosts ← IO.mkRef (#[] : Array String)
      let config := configFor certsDir override (recordingLoopbackResolver hosts)
      let controls ← unscriptedControls
      let mut failures : List String := []
      match ← runEA lp e (connect config (wssUrl peer.port "/echo") controls) with
      | .ok client =>
        let _ ← runEA lp e (close client)
        failures := failures ++ [s!"{label}: connect returned a client instead of {reprStr expected}"]
      | .error error =>
        failures := checkEq s!"{label} exact error" (Error.transport expected) error failures
      let seen ← recordedHosts hosts
      failures := checkEq s!"{label} resolver hosts" ["127.0.0.1"] seen failures
      match ← peerCounts peer with
      | .error message => failures := failures ++ [message]
      | .ok counts =>
        failures := checkEq s!"{label} observed requests" 0 counts.requests failures
        failures := checkEq s!"{label} observed request bytes" 0 counts.requestBytes failures
      pure failures

def invalidOverrideRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) : IO (List String) :=
  let repeatChar (c : Char) (n : Nat) : String := String.ofList (List.replicate n c)
  let overlong : String :=
    String.ofList (List.replicate 63 'a' ++ ['.'] ++ List.replicate 63 'a' ++ ['.']
      ++ List.replicate 63 'a' ++ ['.'] ++ List.replicate 62 'a')
  let names : List (String × String) :=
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
    ]
  withPeer executable #["--cert", certsDir ++ "/server.crt", "--key", certsDir ++ "/server.key"]
    fun peer => do
      let hosts ← IO.mkRef (#[] : Array String)
      let resolver := recordingLoopbackResolver hosts
      let controls ← unscriptedControls
      let mut failures : List String := []
      for (name, value) in names do
        let config := configFor certsDir (some value) resolver
        match ← runEA lp e (connect config (wssUrl peer.port "/echo") controls) with
        | .ok client =>
          let _ ← runEA lp e (close client)
          failures := failures ++ [s!"{name}: connect returned a client"]
        | .error error =>
          failures := checkEq s!"{name} exact error"
            (Error.transport (.tlsFailed .setup)) error failures
      let seen ← recordedHosts hosts
      failures := checkEq "resolver hosts" ([] : List String) seen failures
      match ← peerCounts peer with
      | .error message => failures := failures ++ [message]
      | .ok counts =>
        failures := checkEq "accepted connections" 0 counts.accepts failures
        failures := checkEq "observed requests" 0 counts.requests failures
      pure failures

end TlsServerNameWssContract

open TlsServerNameWssContract

def main (args : List String) : IO UInt32 := do
  let peer? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "WEBSOCKET_LEANIN_TLS_SERVER_NAME_PEER"
  let certs? ←
    match args with
    | _ :: certs :: _ => pure (some certs)
    | _ => IO.getEnv "WEBSOCKET_LEANIN_TLS_SERVER_NAME_CERTS"
  match peer?, certs? with
  | some executable, some certsDir => do
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcomes ← LeanIn.Runtime.withCarrierLoop fun lp => do
        let overrideF ← overrideRow lp executor executable certsDir
        let mismatchF ← refusedRow lp executor executable certsDir "no-override"
          none (.tlsFailed .hostnameMismatch)
        let wrongF ← refusedRow lp executor executable certsDir "wrong-override"
          (some "wrong.example.test") (.tlsFailed .hostnameMismatch)
        let invalidF ← invalidOverrideRow lp executor executable certsDir
        pure [
          ("wss-override-upgrade-and-echo", overrideF),
          ("wss-no-override-hostname-mismatch", mismatchF),
          ("wss-wrong-override-hostname-mismatch", wrongF),
          ("wss-invalid-override-setup", invalidF)
        ]
      LeanIn.Runtime.Io.stop
      let mut failed := false
      for (label, failures) in outcomes do
        finishRow label failures
        if !failures.isEmpty then failed := true
      if failed then
        IO.println "WSS TLS server-name contract: at least one assertion failed"
        pure 1
      else
        IO.println "WSS TLS server-name contract: all assertions passed"
        pure 0
  | _, _ => do
      IO.println
        "FAIL artifacts: set WEBSOCKET_LEANIN_TLS_SERVER_NAME_PEER and WEBSOCKET_LEANIN_TLS_SERVER_NAME_CERTS"
      pure 2

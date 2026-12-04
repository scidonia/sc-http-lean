/-
  Behavior checks for the `WebSocketStd` public API.

  Actor: an application caller holding the package's `Config`. Boundary: the public `connect` /
  `sendText` / `sendBinary` / `receive?` / `close` surface, exercised against the tracked
  `websocket-leanin` loopback peer over `127.0.0.1` and, for `wss`, the same peer behind the
  shared `Tls.Session` with the tracked trusted test certificate. The peer is started in an
  ephemeral temporary directory; the peer source and the TLS fixtures are read, never modified.

  The cases are one per public outcome, named `WS01`..`WS30`. A case selects its own peer mode
  and configuration, starts its own peer, and prints exactly one `PASS` or `FAIL` row.

  `WS25` substitutes only the native write through the transport's internal write hook; `WS26`
  holds the carrier teardown through the client's internal close hook; `WS27` observes only the
  client's carrier writes through the internal write observer; `WS28` and `WS29` hold the first
  application frame's native write inside the carrier reservation through the internal write gate
  and order the queued control response through the internal control-write-queued observer, with
  `WS29` also recording the encoded close echo at the write observer. Those seams are test-only
  and absent from production clients.

  This module is shared by the package's check executable and by the repository conformance
  suite, so the suite lane and the package check drive the same assertions. Run one case with
  `WEBSOCKET_STD_CASE`, or every case with no variable set.

  Runtime-bound cases: the read-deadline, cancellation, clean-EOF, partial-EOF, close-barrier and
  busy cases each park a read. Their peers are directed to end, signal, or answer from outside the
  client, so a correct client completes them; a mismatch is a `FAIL` row rather than a hang when
  the caller runs the check under a process bound. The suite lane runs every `WS` case under the
  same ten-second process bound as its own stalled-peer cases.
-/
import WebSocketStd
import Std.Async
import Std.Sync.Mutex
import Http.WebSocket.Message

open Http
open Std.Async

namespace WebSocketStdCases

/-! ## Reporting -/

/-- A readable rendering of bytes, since `ByteArray` carries no `Repr` in this toolchain. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      s!"<{bytes.size} octets: "
        ++ String.intercalate " " (bytes.toList.map fun byte => toString byte.toNat) ++ ">"

/-- The failure details one case has recorded. A case keeps going after a failed assertion so one
row reports every assertion that failed. -/
structure Failures where
  items : IO.Ref (Array String)

namespace Failures

def new : IO Failures := do
  let items ← IO.mkRef (#[] : Array String)
  pure { items }

def add (failures : Failures) (label detail : String) : IO Unit :=
  failures.items.modify fun items => items.push s!"{label}: {detail}"

def that (failures : Failures) (label detail : String) (condition : Bool) : IO Bool :=
  if condition then pure true
  else do
    failures.add label detail
    pure false

def eq {α : Type} (failures : Failures) (label : String) (expected actual : α)
    [BEq α] [Repr α] : IO Bool :=
  if expected == actual then pure true
  else do
    failures.add label s!"expected {repr expected}, got {repr actual}"
    pure false

def eqBytes (failures : Failures) (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then pure true
  else do
    failures.add label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

end Failures

/-- Run one case and print exactly one line: `PASS` with the case name, or `FAIL` with every
failed assertion. A thrown exception is one failure row. -/
def runCase (name : String) (body : Failures → IO Bool) : IO Bool := do
  let failures ← Failures.new
  let ok ←
    try body failures
    catch error => do
      failures.add "the case completes" (toString error)
      pure false
  let recorded ← failures.items.get
  if ok && recorded.isEmpty then do
    IO.println s!"PASS {name}"
    pure true
  else do
    let detail :=
      if recorded.isEmpty then "the case reported a failure"
      else String.intercalate "; " recorded.toList
    IO.println s!"FAIL {name}: {detail}"
    pure false

/-! ## The loopback peer -/

/-- The tracked package peer's source, found from the package, suite, or repository directory. -/
def locatePeerSource : IO System.FilePath := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd / ".." / "websocket-leanin" / "peer" / "peer.c",
    cwd / "packages" / "websocket-leanin" / "peer" / "peer.c",
    cwd / ".." / ".." / "packages" / "websocket-leanin" / "peer" / "peer.c"]
  let mut found : Option System.FilePath := none
  for candidate in candidates do
    if found.isNone && (← System.FilePath.pathExists candidate) then
      found := some candidate
  match found with
  | some source => pure source
  | none => throw (IO.userError s!"the package peer source was not found from {cwd}")

/-- The tracked TLS fixture directory, found from the package, suite, or repository directory. -/
def locateCertificates : IO (Option System.FilePath) := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd / ".." / "transport-leanin" / "peer" / "fixtures",
    cwd / "packages" / "transport-leanin" / "peer" / "fixtures",
    cwd / ".." / ".." / "packages" / "transport-leanin" / "peer" / "fixtures"]
  let mut found : Option System.FilePath := none
  for candidate in candidates do
    if found.isNone && (← System.FilePath.pathExists (candidate / "ca.crt")) then
      found := some candidate
  pure found

/-- Read one line from a pipe one byte at a time, so a read cannot pass the newline. -/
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

/-- One started package peer: its ephemeral port, its next reported line, the standard-input
release, and a stop that kills, reaps and removes its temporary build directory. -/
structure Peer where
  port : Nat
  nextLine : IO String
  release : IO Unit
  stop : IO Unit

/-- Compile the tracked package peer into a temporary directory, start it in `mode`, and run
`body`. With `tls`, the peer is started with the tracked certificate and key so its accepted
connection is a TLS session. The peer binds only `127.0.0.1`; its standard input is a pipe, which
the close barrier uses as its release channel. -/
def withPeer (mode : String) (tls : Option (String × String))
    (body : Peer → IO Bool) : IO Bool := do
  let source ← locatePeerSource
  let tempDir ← IO.FS.createTempDir
  let executable := tempDir / "websocket-leanin-peer"
  let removeTemp : IO Unit := do
    try IO.FS.removeDirAll tempDir catch _ => pure ()
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra",
          "-o", executable.toString, source.toString, "-lssl", "-lcrypto"] }
    catch error => do
      removeTemp
      throw (IO.userError s!"cc could not be started for the package peer: {error}")
  if compiled.exitCode != 0 then do
    removeTemp
    throw (IO.userError
      s!"cc failed to build the package peer: {compiled.stderr.trimAscii.toString}")
  let tlsArgs : Array String :=
    match tls with
    | none => #[]
    | some (cert, key) => #["--cert", cert, "--key", key]
  let child ←
    try
      IO.Process.spawn {
        cmd := executable.toString
        args := #[mode] ++ tlsArgs
        stdin := .piped
        stdout := .piped
        stderr := .piped }
    catch error => do
      removeTemp
      throw (IO.userError s!"the package peer could not be started: {error}")
  let stopped ← IO.mkRef false
  let stop : IO Unit := do
    let already ← stopped.modifyGet fun current => (current, true)
    unless already do
      try child.kill catch _ => pure ()
      try
        let _ ← child.wait
        pure ()
      catch _ => pure ()
      removeTemp
  try
    let portLine ← readLineFrom child.stdout 128
    let text := portLine.trimAscii.toString
    let port? : Option Nat :=
      if text.startsWith "PORT " then (text.drop 5).toString.toNat? else none
    match port? with
    | none => do
        stop
        throw (IO.userError s!"the package peer printed {reprStr text} instead of a port line")
    | some port => do
        let nextLine : IO String := do
          let line ← readLineFrom child.stdout 65536
          pure line.trimAscii.toString
        let release : IO Unit := do
          try
            child.stdin.putStr "release\n"
            child.stdin.flush
          catch _ => pure ()
        let result ←
          try body { port, nextLine, release, stop }
          catch error => do
            stop
            throw error
        stop
        pure result
  catch error => do
    stop
    throw error

/-! ## Request-head decoding -/

def hexValue? (character : Char) : Option UInt8 :=
  let value := character.toNat
  if 48 ≤ value && value ≤ 57 then
    some (UInt8.ofNat (value - 48))
  else if 97 ≤ value && value ≤ 102 then
    some (UInt8.ofNat (value - 87))
  else if 65 ≤ value && value ≤ 70 then
    some (UInt8.ofNat (value - 55))
  else
    none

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

/-- Every value of the named field in the head, in wire order. -/
def headFieldValues (head : ByteArray) (name : String) : List String :=
  let text := String.fromUTF8? head |>.getD ""
  (text.splitOn "\r\n").filterMap fun line =>
    match line.splitOn ":" with
    | field :: value :: rest =>
        if field.trimAscii.toString.toLower == name.toLower then
          some (String.intercalate ":" (value :: rest)).trimAscii.toString
        else
          none
    | _ => none

/-- Read the peer's `HEAD <hex>` row and bind the actual request head to the upgrade rendering:
one `Connection` field carrying the `Upgrade` token, one `Upgrade: websocket`, version 13, and one
24-octet base64 key. -/
def checkUpgradeHead (failures : Failures) (peer : Peer) : IO Bool := do
  let line ← peer.nextLine
  if !line.startsWith "HEAD " then do
    failures.that "the peer observes the upgrade request head"
      s!"the peer printed {reprStr line} instead of a HEAD row" false
  else
    match decodeHex (line.drop 5).toString with
    | none => do
        failures.that "the peer observes the upgrade request head"
          "the HEAD row is not hexadecimal" false
    | some head => do
        let connection := headFieldValues head "connection"
        let upgrade := headFieldValues head "upgrade"
        let key := headFieldValues head "sec-websocket-key"
        let version := headFieldValues head "sec-websocket-version"
        let connectionOk ← failures.eq
          "the upgrade head carries exactly one Connection field with the Upgrade token"
          ["Upgrade"] connection
        let upgradeOk ← failures.eq
          "the upgrade head names the websocket Upgrade field" ["websocket"] upgrade
        let keyOk ← failures.that
          "the upgrade head carries exactly one 24-octet base64 key"
          s!"got {reprStr key}"
          (key.length == 1 && key.head!.length == 24)
        let versionOk ← failures.eq
          "the upgrade head names version 13" ["13"] version
        pure (connectionOk && upgradeOk && keyOk && versionOk)

/-! ## Client and message assertions -/

def describeMessage : Option WebSocketStd.Message → String
  | none => "end of stream"
  | some (.text value) => s!"text {reprStr value}"
  | some (.binary value) => s!"binary {describeBytes value}"
  | some (.close code reason) => s!"close {reprStr code} {reprStr reason}"

def checkCompleted (failures : Failures) (label : String)
    (outcome : Except WebSocketStd.Error Unit) : IO Bool :=
  match outcome with
  | .ok () => pure true
  | .error error => do
      failures.that label (toString error) false

def checkMessage (failures : Failures) (label : String)
    (expected : Option WebSocketStd.Message)
    (actual : Except WebSocketStd.Error (Option WebSocketStd.Message)) : IO Bool :=
  match actual with
  | .ok message =>
      if message == expected then pure true
      else do
        failures.that label
          s!"expected {describeMessage expected}, got {describeMessage message}" false
  | .error error => do
      failures.that label s!"the receive ended as {error}" false

/-- Assert the receive failed with an error matching `test`, naming the observed error. -/
def checkReceiveError (failures : Failures) (label : String)
    (test : WebSocketStd.Error → Bool)
    (actual : Except WebSocketStd.Error (Option WebSocketStd.Message)) : IO Bool :=
  match actual with
  | .error error =>
      if test error then pure true
      else do
        failures.that label s!"got {error}" false
  | .ok message => do
      failures.that label s!"a message arrived: {describeMessage message}" false

/-- Assert a connect failed and that its whole `ToString` rendering is exactly `expected`,
naming the observed rendering. The rendering is the assertion: it carries the phase prefix and
the unchanged cause text together, so the check reads the public `ToString` instead of a
connect-failure type. -/
def checkConnectRendered (failures : Failures) (label expected : String)
    {ε : Type} [ToString ε] (actual : Except ε WebSocketStd.Client) : IO Bool :=
  match actual with
  | .error error =>
      let rendered := toString error
      if rendered == expected then pure true
      else do
        failures.that label
          s!"expected {reprStr expected}, got {reprStr rendered}" false
  | .ok _ => do
      failures.that label "a client was returned" false

/-- Assert a connect failed and that its `ToString` rendering begins with `required`, naming the
observed rendering. The prefix binds the phase to the cause class without naming a
connect-failure type. -/
def checkConnectPrefix (failures : Failures) (label required : String)
    {ε : Type} [ToString ε] (actual : Except ε WebSocketStd.Client) : IO Bool :=
  match actual with
  | .error error =>
      let rendered := toString error
      failures.that label s!"got {reprStr rendered}" (rendered.startsWith required)
  | .ok _ => failures.that label "a client was returned" false

def wsConfig (config : WebSocketStd.Config := {}) : WebSocketStd.Config := config

def wsUrl (port : Nat) (path : String) : String :=
  s!"ws://127.0.0.1:{port}{path}"

def wssUrl (host : String) (port : Nat) (path : String) : String :=
  s!"wss://{host}:{port}{path}"

/-- The per-exchange defaults: a ten-second handshake bound and no read bound unless the case
adds one. -/
def baseTransport : TransportStd.Config :=
  { deadline := some (Std.Time.Millisecond.Offset.ofNat 10000) }

/-! ## C1: valid ws upgrade -/

def case01 : IO Bool :=
  runCase "WS01 a ws upgrade completes with a valid HTTP/1.1 handshake" fun failures => do
    withPeer "valid" none fun peer => do
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/ws") with
      | .error error => do
          failures.that "WS01 the ws upgrade completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let closed ← WebSocketStd.close client
          let closeOk ← checkCompleted failures
            "WS01 the upgraded carrier closes through the peer's answering close" closed
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS01 the peer observes the released carrier" "CLOSED" line
          pure (headOk && closeOk && lineOk)

/-! ## C2: trusted wss -/

def checkWssTrusted (failures : Failures)
    (certs : String × String × String) : IO Bool := do
  let (ca, cert, key) := certs
  withPeer "wss-echo" (some (cert, key)) fun peer => do
    let config : WebSocketStd.Config :=
      { transport := { baseTransport with tlsCaFile := some ca } }
    match ← WebSocketStd.connect config (wssUrl "localhost" peer.port "/secure") with
    | .error error => do
        failures.that "WS02 the wss handshake verifies the peer and completes"
          (toString error) false
    | .ok client => do
        let headOk ← checkUpgradeHead failures peer
        let sent ← WebSocketStd.sendText client "tls"
        let sentOk ← checkCompleted failures "WS02 a text message is written over TLS" sent
        let received ← WebSocketStd.receive? client
        let receivedOk ← checkMessage failures
          "WS02 the echoed text arrives over the verified TLS carrier"
          (some (.text "tls")) received
        let closed ← WebSocketStd.close client
        let closeOk ← checkCompleted failures "WS02 the wss carrier closes" closed
        let line ← peer.nextLine
        let lineOk ← failures.eq "WS02 the wss peer observes the release" "CLOSED" line
        pure (headOk && sentOk && receivedOk && closeOk && lineOk)

def case02 : IO Bool :=
  runCase "WS02 a wss upgrade uses verified TLS with the caller CA and matching hostname" fun failures => do
    match ← locateCertificates with
    | none => do
        failures.that "WS02 the tracked TLS fixtures are found"
          "packages/transport-leanin/peer/fixtures was not found" false
    | some directory =>
        checkWssTrusted failures
          (directory.toString ++ "/ca.crt",
           directory.toString ++ "/server.crt",
           directory.toString ++ "/server.key")

/-! ## C3: TLS failure and handshake failure stay distinct -/

def case03 : IO Bool :=
  runCase "WS03 a TLS refusal reports the TLS-handshake phase over its unchanged typed cause" fun failures => do
    match ← locateCertificates with
    | none => do
        failures.that "WS03 the tracked TLS fixtures are found"
          "packages/transport-leanin/peer/fixtures was not found" false
    | some directory => do
        let ca := directory.toString ++ "/ca.crt"
        let cert := directory.toString ++ "/server.crt"
        let key := directory.toString ++ "/server.key"
        -- An untrusted local authority: the platform trust store does not contain it.
        let untrustedExpected :=
          "tlsHandshake: " ++ WebSocketStd.Error.toString (.transport (.tls .untrustedCa))
        let untrustedOk ←
          withPeer "wss-echo" (some (cert, key)) fun peer => do
            let config : WebSocketStd.Config := { transport := baseTransport }
            checkConnectRendered failures
              "WS03 an untrusted chain is the TLS-handshake phase over the transport's typed TLS refusal"
              untrustedExpected
              (← WebSocketStd.connect config (wssUrl "localhost" peer.port "/secure"))
        -- A trusted CA with the wrong hostname: the IP literal is not the certificate name.
        let mismatchExpected :=
          "tlsHandshake: " ++ WebSocketStd.Error.toString (.transport (.tls .hostnameMismatch))
        let mismatchOk ←
          withPeer "wss-echo" (some (cert, key)) fun peer => do
            let config : WebSocketStd.Config :=
              { transport := { baseTransport with tlsCaFile := some ca } }
            checkConnectRendered failures
              "WS03 a trusted chain with the wrong hostname is the TLS-handshake phase over the transport's typed TLS refusal"
              mismatchExpected
              (← WebSocketStd.connect config (wssUrl "127.0.0.1" peer.port "/secure"))
        pure (untrustedOk && mismatchOk)

/-! ## C3: bad upgrade protocol -/

def case04 : IO Bool :=
  runCase "WS04 an upgrade refusal reports the HTTP-upgrade phase over its protocol cause" fun failures => do
    let badAccept ←
      withPeer "bad-accept" none fun peer => do
        let typed ← checkConnectPrefix failures
          "WS04 a wrong Sec-WebSocket-Accept is an HTTP-upgrade protocol refusal"
          "httpUpgrade: protocol: "
          (← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/bad-accept"))
        let _ ← peer.nextLine
        let line ← peer.nextLine
        let lineOk ← failures.eq
          "WS04 the refused bad-accept carrier is released" "CLOSED" line
        pure (typed && lineOk)
    let http10 ←
      withPeer "http-version-10" none fun peer => do
        let typed ← checkConnectPrefix failures
          "WS04 an HTTP/1.0 101 with valid fields is an HTTP-upgrade protocol refusal"
          "httpUpgrade: protocol: "
          (← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/http-version-10"))
        let _ ← peer.nextLine
        let line ← peer.nextLine
        let lineOk ← failures.eq
          "WS04 the refused HTTP/1.0 carrier is released" "CLOSED" line
        pure (typed && lineOk)
    pure (badAccept && http10)

/-! ## C4: prefetched first frame -/

def case05 : IO Bool :=
  runCase "WS05 bytes prefetched after the 101 head form the first received frame" fun failures => do
    withPeer "valid" none fun peer => do
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/ws") with
      | .error error => do
          failures.that "WS05 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let received ← WebSocketStd.receive? client
          let receivedOk ← checkMessage failures
            "WS05 the prefetched first text frame is the first receive, with no peer write after the head"
            (some (.text "prefetched")) received
          let closed ← WebSocketStd.close client
          let closeOk ← checkCompleted failures "WS05 the prefetched carrier closes" closed
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS05 the peer observes the release" "CLOSED" line
          pure (headOk && receivedOk && closeOk && lineOk)

/-! ## C5/C6: masking and payload preservation -/

def case06 : IO Bool :=
  runCase "WS06 an outgoing text message is masked and preserves its payload" fun failures => do
    withPeer "echo" none fun peer => do
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/echo") with
      | .error error => do
          failures.that "WS06 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let sent ← WebSocketStd.sendText client "hello text"
          let sentOk ← checkCompleted failures "WS06 the text message is written" sent
          let received ← WebSocketStd.receive? client
          let receivedOk ← checkMessage failures
            "WS06 the peer accepts the masked text and echoes it byte for byte"
            (some (.text "hello text")) received
          let closed ← WebSocketStd.close client
          let closeOk ← checkCompleted failures "WS06 the echo carrier closes" closed
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS06 the echo peer observes the release" "CLOSED" line
          pure (headOk && sentOk && receivedOk && closeOk && lineOk)

def case07 : IO Bool :=
  runCase "WS07 an outgoing binary message is masked and preserves its bytes" fun failures => do
    withPeer "echo" none fun peer => do
      let binary := ByteArray.mk #[0x00, 0xFF, 0x7F, 0x10, 0x00]
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/echo") with
      | .error error => do
          failures.that "WS07 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let sent ← WebSocketStd.sendBinary client binary
          let sentOk ← checkCompleted failures "WS07 the binary message is written" sent
          let received ← WebSocketStd.receive? client
          let receivedOk ← checkMessage failures
            "WS07 the peer accepts the masked binary and echoes the exact bytes"
            (some (.binary binary)) received
          let closed ← WebSocketStd.close client
          let closeOk ← checkCompleted failures "WS07 the echo carrier closes" closed
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS07 the echo peer observes the release" "CLOSED" line
          pure (headOk && sentOk && receivedOk && closeOk && lineOk)

/-! ## C7/C8: fragmented reassembly -/

def case08 : IO Bool :=
  runCase "WS08 fragmented text is reassembled in order with a code point split across fragments" fun failures => do
    withPeer "echo" none fun peer => do
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/fragments") with
      | .error error => do
          failures.that "WS08 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          -- Four UTF-8 octets; the peer's half split lands between the two octets of `é`.
          let sent ← WebSocketStd.sendText client "xéy"
          let sentOk ← checkCompleted failures "WS08 the text message is written" sent
          let received ← WebSocketStd.receive? client
          let receivedOk ← checkMessage failures
            "WS08 the split code point is joined before validation and the text is exact"
            (some (.text "xéy")) received
          let closed ← WebSocketStd.close client
          let closeOk ← checkCompleted failures "WS08 the fragmented carrier closes" closed
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS08 the fragmented peer observes the release" "CLOSED" line
          pure (headOk && sentOk && receivedOk && closeOk && lineOk)

def case09 : IO Bool :=
  runCase "WS09 fragmented binary is reassembled in order" fun failures => do
    withPeer "echo" none fun peer => do
      let binary := ByteArray.mk #[0x00, 0x01, 0x02, 0x03, 0x04]
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/fragments") with
      | .error error => do
          failures.that "WS09 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let sent ← WebSocketStd.sendBinary client binary
          let sentOk ← checkCompleted failures "WS09 the binary message is written" sent
          let received ← WebSocketStd.receive? client
          let receivedOk ← checkMessage failures
            "WS09 the split binary frames join to the exact bytes in order"
            (some (.binary binary)) received
          let closed ← WebSocketStd.close client
          let closeOk ← checkCompleted failures "WS09 the fragmented carrier closes" closed
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS09 the fragmented peer observes the release" "CLOSED" line
          pure (headOk && sentOk && receivedOk && closeOk && lineOk)

/-! ## C9: invalid joined UTF-8 -/

def case10 : IO Bool :=
  runCase "WS10 a joined text message that is not valid UTF-8 is a protocol failure" fun failures => do
    withPeer "bad-utf8" none fun peer => do
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/bad-utf8") with
      | .error error => do
          failures.that "WS10 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let received ← WebSocketStd.receive? client
          let typed ← checkReceiveError failures
            "WS10 the joined octets are invalid UTF-8, so the message is a protocol failure"
            (fun error => error.isProtocol && !error.isMessageLimit && !error.isFragmentLimit)
            received
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS10 the refused carrier is released" "CLOSED" line
          pure (headOk && typed && lineOk)

/-! ## C10: ping answered before later data -/

def case11 : IO Bool :=
  runCase "WS11 a ping is answered with a matching pong before later text arrives" fun failures => do
    withPeer "ping-pong" none fun peer => do
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/ping") with
      | .error error => do
          failures.that "WS11 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let received ← WebSocketStd.receive? client
          let receivedOk ← checkMessage failures
            "WS11 the receive answers the ping, then returns the later text message"
            (some (.text "pong-ok")) received
          let pongLine ← peer.nextLine
          let pongOk ← failures.eq "WS11 the peer observes the matching pong" "PONG" pongLine
          let closed ← WebSocketStd.close client
          let closeOk ← checkCompleted failures "WS11 the ping carrier closes" closed
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS11 the peer observes the release" "CLOSED" line
          pure (headOk && receivedOk && pongOk && closeOk && lineOk)

/-! ## C11/C12: bounds judged from the header -/

def case12 : IO Bool :=
  runCase "WS12 a message past the byte bound is refused from its header before its payload" fun failures => do
    withPeer "oversized" none fun peer => do
      let config : WebSocketStd.Config :=
        { transport := baseTransport, maxMessageBytes := 8 }
      match ← WebSocketStd.connect config (wsUrl peer.port "/oversized") with
      | .error error => do
          failures.that "WS12 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let received ← WebSocketStd.receive? client
          let typed ← checkReceiveError failures
            "WS12 the 64-octet announced message is refused from its header as messageLimit 8"
            (fun error =>
              match error with
              | .messageLimit 8 => true
              | _ => false)
            received
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS12 the refused carrier is released" "CLOSED" line
          pure (headOk && typed && lineOk)

def case13 : IO Bool :=
  runCase "WS13 a continuation past the fragment bound is refused from its header before its payload" fun failures => do
    withPeer "fragment-header-limit" none fun peer => do
      let config : WebSocketStd.Config :=
        { transport := baseTransport, maxMessageFragments := 1 }
      match ← WebSocketStd.connect config
          (wsUrl peer.port "/fragment-header-limit") with
      | .error error => do
          failures.that "WS13 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let received ← WebSocketStd.receive? client
          let typed ← checkReceiveError failures
            "WS13 the second data frame is refused from its header as fragmentLimit 1, not an EOF"
            (fun error =>
              match error with
              | .fragmentLimit 1 => true
              | _ => false)
            received
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS13 the refused carrier is released" "CLOSED" line
          pure (headOk && typed && lineOk)

/-! ## C13: empty continuations count -/

def case14 : IO Bool :=
  runCase "WS14 empty continuations count toward the fragment bound" fun failures => do
    -- Four data frames (one initial empty text plus three empty continuations, the last final).
    let over ←
      withPeer "empty-fragments" none fun peer => do
        let config : WebSocketStd.Config :=
          { transport := baseTransport, maxMessageFragments := 3 }
        match ← WebSocketStd.connect config (wsUrl peer.port "/empty") with
        | .error error => do
            failures.that "WS14 the over-bound handshake completes" (toString error) false
        | .ok client => do
            let headOk ← checkUpgradeHead failures peer
            let received ← WebSocketStd.receive? client
            let typed ← checkReceiveError failures
              "WS14 the fourth data frame is refused as fragmentLimit 3 although every payload is empty"
              (fun error =>
                match error with
                | .fragmentLimit 3 => true
                | _ => false)
              received
            let line ← peer.nextLine
            let lineOk ← failures.eq "WS14 the over-bound carrier is released" "CLOSED" line
            pure (headOk && typed && lineOk)
    -- The same four frames against a four-fragment bound complete as the empty text message.
    let atBound ←
      withPeer "empty-fragments" none fun peer => do
        let config : WebSocketStd.Config :=
          { transport := baseTransport, maxMessageFragments := 4 }
        match ← WebSocketStd.connect config (wsUrl peer.port "/empty") with
        | .error error => do
            failures.that "WS14 the at-bound handshake completes" (toString error) false
        | .ok client => do
            let headOk ← checkUpgradeHead failures peer
            let received ← WebSocketStd.receive? client
            let receivedOk ← checkMessage failures
              "WS14 at exactly four fragments the empty text message completes"
              (some (.text "")) received
            let closed ← WebSocketStd.close client
            let closeOk ← checkCompleted failures "WS14 the at-bound carrier closes" closed
            let line ← peer.nextLine
            let lineOk ← failures.eq "WS14 the at-bound peer observes the release" "CLOSED" line
            pure (headOk && receivedOk && closeOk && lineOk)
    pure (over && atBound)

/-! ## C14: close waits for the peer -/

def case15 : IO Bool :=
  runCase "WS15 a client close waits for the peer's answering close and completes after it" fun failures => do
    withPeer "close-barrier" none fun peer => do
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/close-barrier") with
      | .error error => do
          failures.that "WS15 the handshake completes" (toString error) false
      | .ok client => do
          let completed ← IO.mkRef (none : Option (Except WebSocketStd.Error Unit))
          let worker ← IO.asTask (do
            let outcome ← WebSocketStd.close client
            completed.set (some outcome)) _root_.Task.Priority.dedicated
          let headOk ← checkUpgradeHead failures peer
          let upgraded ← peer.nextLine
          let upgradedOk ← failures.eq "WS15 the peer upgrades before the close" "UPGRADED" upgraded
          let closeLine ← peer.nextLine
          let closeOk ← failures.eq
            "WS15 the client sends a masked close with code 1000" "CLOSE 2 1000" closeLine
          let withholding ← peer.nextLine
          let withholdingOk ← failures.eq
            "WS15 the peer withholds its answering close" "WITHHOLDING" withholding
          let pong ← peer.nextLine
          let pending? ← completed.get
          let heldOk ← failures.that
            "WS15 the close is still pending while the peer withholds its answer"
            (if pong != "PONG" then s!"the peer observed `{pong}`"
             else match pending? with
               | some _ => "the close returned before the peer's close frame"
               | none => "the close returned without the peer's close frame")
            (pong == "PONG" && pending?.isNone)
          peer.release
          let _ ←
            try IO.wait worker
            catch error => pure (.error error)
          let outcome? ← completed.get
          let outcomeOk ←
            match outcome? with
            | some (.ok ()) => pure true
            | some (.error error) => do
                failures.that "WS15 the close completes after the peer's answering close"
                  (toString error) false
            | none => do
                failures.that "WS15 the close completes after the peer's answering close"
                  "the close did not return" false
          let closedLine ← peer.nextLine
          let closedOk ← failures.eq
            "WS15 the peer observes the carrier release after its own close"
            "CLOSED" closedLine
          pure (headOk && upgradedOk && closeOk && withholdingOk && heldOk && outcomeOk
            && closedOk)

/-! ## C15: close read deadline -/

def case16 : IO Bool :=
  runCase "WS16 a configured close budget makes a close wait return a typed deadline error" fun failures => do
    withPeer "deadline" none fun peer => do
      let config : WebSocketStd.Config :=
        { transport := baseTransport,
          closeTimeout := some (Std.Time.Millisecond.Offset.ofNat 300) }
      match ← WebSocketStd.connect config (wsUrl peer.port "/deadline") with
      | .error error => do
          failures.that "WS16 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let ready ← peer.nextLine
          let readyOk ← failures.eq "WS16 the peer parks after the upgrade" "READY" ready
          let closed ← WebSocketStd.close client
          let typed ←
            match closed with
            | .error error => do
                failures.that
                  "WS16 the close wait expires as the carrier's typed deadline"
                  (toString error)
                  (error.isDeadlineExpired && !error.isCancelled)
            | .ok () => do
                failures.that
                  "WS16 the close wait expires as the carrier's typed deadline"
                  "the close completed without the peer's answering close" false
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS16 the expired carrier is released" "CLOSED" line
          pure (headOk && readyOk && typed && lineOk)

/-! ## C16: peer close -/

def case17 : IO Bool :=
  runCase "WS17 a peer close is surfaced once and answered once" fun failures => do
    withPeer "close" none fun peer => do
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/close") with
      | .error error => do
          failures.that "WS17 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let received ← WebSocketStd.receive? client
          let receivedOk ← checkMessage failures
            "WS17 the peer's close frame is the close observation, with its code and reason"
            (some (.close (some 1000) "bye")) received
          let line ← peer.nextLine
          let lineOk ← failures.eq
            "WS17 the peer observes the answering close and the released carrier"
            "CLOSED" line
          let closed ← WebSocketStd.close client
          let closeOk ← checkCompleted failures
            "WS17 a close after the peer's close is a no-op" closed
          let after ← WebSocketStd.receive? client
          let afterOk ← checkMessage failures
            "WS17 a receive after the peer's close reports end of stream" none after
          pure (headOk && receivedOk && lineOk && closeOk && afterOk)

/-! ## C17: clean EOF -/

def case18 : IO Bool :=
  runCase "WS18 a clean carrier end with no partial message is end of stream" fun failures => do
    withPeer "stop" none fun peer => do
      match ← WebSocketStd.connect { transport := baseTransport } (wsUrl peer.port "/stop") with
      | .error error => do
          failures.that "WS18 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let ready ← peer.nextLine
          let readyOk ← failures.eq "WS18 the peer parks after the upgrade" "READY" ready
          peer.stop
          let received ← WebSocketStd.receive? client
          let receivedOk ← checkMessage failures
            "WS18 the clean end of the carrier is `.ok none`, not a close or a failure"
            none received
          pure (headOk && readyOk && receivedOk)

/-! ## C18: EOF inside a partial frame -/

def case19 : IO Bool :=
  runCase "WS19 a carrier end inside a partial frame is a typed transport receive failure" fun failures => do
    withPeer "disconnect" none fun peer => do
      match ← WebSocketStd.connect { transport := baseTransport }
          (wsUrl peer.port "/disconnect") with
      | .error error => do
          failures.that "WS19 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let received ← WebSocketStd.receive? client
          let typed ← checkReceiveError failures
            "WS19 an EOF inside an announced frame is a transport failure, not end of stream"
            (fun error =>
              error.isTransport && !error.isProtocol && !error.isMessageLimit
                && !error.isFragmentLimit)
            received
          pure (headOk && typed)

/-! ## C19: cancellation -/

def case20 : IO Bool :=
  runCase "WS20 cancellation is a typed carrier cause distinct from EOF and deadline" fun failures => do
    withPeer "stop" none fun peer => do
      let cancel ← TransportStd.Cancel.new
      let config : WebSocketStd.Config :=
        { transport := { baseTransport with cancel := some cancel } }
      match ← WebSocketStd.connect config (wsUrl peer.port "/stop") with
      | .error error => do
          failures.that "WS20 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let ready ← peer.nextLine
          let readyOk ← failures.eq "WS20 the peer parks after the upgrade" "READY" ready
          TransportStd.Cancel.signal cancel
          let received ← WebSocketStd.receive? client
          let typed ← checkReceiveError failures
            "WS20 the parked read observes the signalled cancel as `.cancelled`"
            (fun error => error.isCancelled && error.isTransport && !error.isDeadlineExpired)
            received
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS20 the cancelled carrier is released" "CLOSED" line
          pure (headOk && readyOk && typed && lineOk)

/-! ## C20: read deadline -/

def case21 : IO Bool :=
  runCase "WS21 an expired per-read deadline is distinct from cancellation and EOF" fun failures => do
    withPeer "deadline" none fun peer => do
      let config : WebSocketStd.Config :=
        { transport := baseTransport,
          readDeadline := some (Std.Time.Millisecond.Offset.ofNat 100) }
      match ← WebSocketStd.connect config (wsUrl peer.port "/deadline") with
      | .error error => do
          failures.that "WS21 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let ready ← peer.nextLine
          let readyOk ← failures.eq "WS21 the peer parks after the upgrade" "READY" ready
          let received ← WebSocketStd.receive? client
          let typed ← checkReceiveError failures
            "WS21 the parked read's expired bound is `.deadlineExpired`, not cancellation or EOF"
            (fun error =>
              error.isDeadlineExpired && error.isTransport && !error.isCancelled)
            received
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS21 the expired carrier is released" "CLOSED" line
          pure (headOk && readyOk && typed && lineOk)

/-! ## C21: one outstanding read -/

def case22 : IO Bool :=
  runCase "WS22 a concurrent second read is busy and the first completes with the client usable" fun failures => do
    withPeer "echo" none fun peer => do
      let config : WebSocketStd.Config :=
        { transport := baseTransport,
          readDeadline := some (Std.Time.Millisecond.Offset.ofNat 2000) }
      match ← WebSocketStd.connect config (wsUrl peer.port "/busy") with
      | .error error => do
          failures.that "WS22 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          -- Neither read can complete before data arrives; the admission refuses exactly one.
          let firstTask ← IO.asTask (WebSocketStd.receive? client)
          let secondTask ← IO.asTask (WebSocketStd.receive? client)
          let winnerResult ←
            match ← IO.waitAny [firstTask, secondTask] with
            | .ok value => pure value
            | .error error => throw error
          let winnerOk ← checkReceiveError failures
            "WS22 the concurrent second read is refused with `.busy` before any frame arrives"
            (fun error => error.isBusy) winnerResult
          let sent ← WebSocketStd.sendText client "first"
          let sentOk ← checkCompleted failures
            "WS22 the admitted read's frame is written after the refusal" sent
          let resultA ←
            match ← IO.wait firstTask with
            | .ok value => pure value
            | .error error => throw error
          let resultB ←
            match ← IO.wait secondTask with
            | .ok value => pure value
            | .error error => throw error
          let busyCount :=
            (if (match resultA with | .error error => error.isBusy | _ => false) then 1 else 0)
              + (if (match resultB with | .error error => error.isBusy | _ => false) then 1 else 0)
          let busyOnce ← failures.eq
            "WS22 exactly one of the two reads is the `.busy` refusal" 1 busyCount
          let textCount :=
            (match resultA with
             | .ok (some (.text "first")) => 1
             | _ => 0)
              + (match resultB with
                 | .ok (some (.text "first")) => 1
                 | _ => 0)
          let firstOk ← failures.eq
            "WS22 the admitted read completes with the echoed message" 1 textCount
          let sentThird ← WebSocketStd.sendText client "third"
          let sentThirdOk ← checkCompleted failures
            "WS22 the client remains usable after the refusal" sentThird
          let third ← WebSocketStd.receive? client
          let thirdOk ← checkMessage failures
            "WS22 a later exchange on the same carrier still echoes" (some (.text "third")) third
          let closed ← WebSocketStd.close client
          let closeOk ← checkCompleted failures "WS22 the busy carrier closes" closed
          let line ← peer.nextLine
          let lineOk ← failures.eq "WS22 the peer observes the release" "CLOSED" line
          pure (headOk && winnerOk && sentOk && busyOnce && firstOk && sentThirdOk && thirdOk
            && closeOk && lineOk)

/-! ## Async signals -/

/-- A one-shot signal: the first `resolve` settles the promise and later calls are no-ops. A check
that can be settled from more than one path (the event, the observed result, and the cleanup
fallback) uses this so a losing path still finishes without resolving the promise twice. -/
structure OneShot (α : Type) where
  promise : IO.Promise α
  resolved : Std.Mutex Bool

def OneShot.new {α : Type} [Nonempty α] : IO (OneShot α) := do
  let promise ← IO.Promise.new
  let resolved ← Std.Mutex.new false
  pure { promise, resolved }

def OneShot.resolve (signal : OneShot α) (value : α) : IO Unit := do
  let winner ← signal.resolved.atomically do
    let already ← get
    if already then pure false
    else do
      set true
      pure true
  if winner then signal.promise.resolve value

def OneShot.result? (signal : OneShot α) : Task (Option α) := signal.promise.result?

/-- Await a task that may itself have thrown, surfacing the IO failure rather than discarding it. -/
def awaitTask {α : Type} (task : Task (Except IO.Error α)) : IO α := do
  match ← IO.wait task with
  | .ok value => pure value
  | .error error => throw error

/-- Run `action` once after a delay, on its own task. Used only to bound a gated wait, so a
harness that never reaches its gate fails a row instead of hanging the process. -/
def delayTask (milliseconds : Nat) (action : IO Unit) : IO (Task (Except IO.Error Unit)) :=
  IO.asTask do
    Async.block (Std.Async.sleep (Std.Time.Millisecond.Offset.ofNat milliseconds))
    action

/-- The frame opcode in an encoded client frame, or `none` for an empty encoding. -/
def observedOpcode? (bytes : ByteArray) : Option Nat :=
  if bytes.size >= 1 then some ((bytes.get! 0).toNat % 16) else none

/-- The first index holding `target`, so frame order can be asserted without relying on counts. -/
def firstIndex? (values : List Nat) (target : Nat) : Option Nat :=
  let rec go (index : Nat) : List Nat → Option Nat
    | [] => none
    | value :: rest => if value == target then some index else go (index + 1) rest
  go 0 values

/-- How many observed frames carry `opcode`, for a relational before/after comparison. -/
def countOpcode (values : Array Nat) (opcode : Nat) : Nat :=
  values.foldl (fun count value => if value == opcode then count + 1 else count) 0

/-! ## WS23: the transport's own takeover read controls -/

/-- Open an upgrade through `TransportStd` directly and take over its carrier. The request carries
the handshake fields the peer requires; the response's switching action hands over the carrier.
The result keeps the failure as text because the direct route crosses both the carrier's and the
connection's error types. -/
def directTakeover (config : TransportStd.Config) (port : Nat) (path : String) :
    IO (Except String TransportStd.Takeover) := do
  let upgrade ←
    match Header.of? "Upgrade" "websocket" with
    | .ok header => pure header
    | .error error => throw (IO.userError s!"the Upgrade header is invalid: {reprStr error}")
  let key ←
    match Header.of? "Sec-WebSocket-Key" "dGhlIHNhbXBsZSBub25jZQ==" with
    | .ok header => pure header
    | .error error =>
        throw (IO.userError s!"the Sec-WebSocket-Key header is invalid: {reprStr error}")
  let version ←
    match Header.of? "Sec-WebSocket-Version" "13" with
    | .ok header => pure header
    | .error error =>
        throw (IO.userError s!"the Sec-WebSocket-Version header is invalid: {reprStr error}")
  let request : Request := {
    method := .get
    url := {
      scheme := "http"
      host := "127.0.0.1"
      port := some port
      path := path }
    headers := #[upgrade, key, version] }
  match ← TransportStd.connect config request with
  | .error error => pure (.error (TransportStd.Error.toString error))
  | .ok connection =>
      match ← TransportStd.Connection.start connection request .keepAlive with
      | .error error => pure (.error (TransportStd.ConnectionError.toString error))
      | .ok exchange =>
          match ← TransportStd.nextEvent exchange with
          | .error error => pure (.error (TransportStd.Error.toString error))
          | .ok none => pure (.error "the upgrade response ended before its response head")
          | .ok (some (.head _)) =>
              match ← TransportStd.Exchange.takeover? exchange with
              | some takeover => pure (.ok takeover)
              | none => pure (.error "the switching response did not hand over the carrier")
          | .ok (some _) =>
              pure (.error "the upgrade response did not begin with a response head")

def case23 : IO Bool :=
  runCase "WS23 the taken-over carrier exposes the deadline, cancel and legacy read controls" fun failures => do
    -- The relative read bound expires at the parked read.
    let deadlineOk ←
      withPeer "deadline" none fun peer => do
        let headLine? ←
          match ← directTakeover
              { baseTransport with deadline := some (Std.Time.Millisecond.Offset.ofNat 10000) }
              peer.port "/direct" with
          | .error error => do
              let _ ← failures.that "WS23 the direct takeover opens" error false
              pure none
          | .ok takeover => do
              let _ ← peer.nextLine
              pure (some takeover)
        match headLine? with
        | none => pure false
        | some takeover => do
            let read ← TransportStd.Takeover.readWith? takeover
              { deadline := some (Std.Time.Millisecond.Offset.ofNat 100) }
            let typed ←
              match read with
              | .error .deadlineExpired => pure true
              | .error error => do
                  failures.that "WS23 the takeover read reports `.deadlineExpired`"
                    (TransportStd.Error.toString error) false
              | .ok _ => do
                  failures.that "WS23 the takeover read reports `.deadlineExpired`"
                    "a read increment arrived" false
            let note ← TransportStd.Takeover.close takeover
            let closeOk ←
              match note with
              | none => pure true
              | some error => do
                  failures.that "WS23 the takeover closes cleanly"
                    (TransportStd.Error.toString error) false
            pure (typed && closeOk)
    -- A signalled handle is `.cancelled` at the same parked read.
    let cancelOk ←
      withPeer "stop" none fun peer => do
        match ← directTakeover baseTransport peer.port "/direct" with
        | .error error => do
            failures.that "WS23 the direct cancellation takeover opens" error false
        | .ok takeover => do
            let _ ← peer.nextLine
            let cancel ← TransportStd.Cancel.new
            TransportStd.Cancel.signal cancel
            let read ← TransportStd.Takeover.readWith? takeover { cancel := some cancel }
            let typed ←
              match read with
              | .error .cancelled => pure true
              | .error error => do
                  failures.that "WS23 the takeover read reports `.cancelled`"
                    (TransportStd.Error.toString error) false
              | .ok _ => do
                  failures.that "WS23 the takeover read reports `.cancelled`"
                    "a read increment arrived" false
            let _ ← TransportStd.Takeover.close takeover
            pure typed
    -- The pre-existing `read?` entry point still returns a value on a closed carrier.
    let legacyOk ←
      withPeer "disconnect" none fun peer => do
        match ← directTakeover baseTransport peer.port "/direct" with
        | .error error => do
            failures.that "WS23 the legacy-read takeover opens" error false
        | .ok takeover => do
            let read ← TransportStd.Takeover.read? takeover
            let readable ←
              match read with
              | .ok _ => pure true
              | .error error => do
                  failures.that "WS23 the legacy `Takeover.read?` is still callable"
                    (TransportStd.Error.toString error) false
            let _ ← TransportStd.Takeover.close takeover
            pure readable
    pure (deadlineOk && cancelOk && legacyOk)

/-! ## WS24: a delayed cancellation at a parked takeover read -/

def case24 : IO Bool :=
  runCase "WS24 a taken-over carrier read is woken by a delayed cancellation" fun failures => do
    withPeer "stop" none fun peer => do
      match ← directTakeover baseTransport peer.port "/direct" with
      | .error error => do
          failures.that "WS24 the direct takeover opens" error false
      | .ok takeover => do
          let _ ← peer.nextLine
          let ready ← peer.nextLine
          let readyOk ← failures.eq
            "WS24 the peer is upgraded and parked before the cancellation" "READY" ready
          let cancel ← TransportStd.Cancel.new
          -- The signal arrives after the read has parked, so the read cannot observe an already
          -- signalled handle: it must be woken by the later signal.
          let signalTask ← IO.asTask do
            Async.block (Std.Async.sleep (Std.Time.Millisecond.Offset.ofNat 150))
            TransportStd.Cancel.signal cancel
          let read ← TransportStd.Takeover.readWith? takeover { cancel := some cancel }
          let typed ←
            match read with
            | .error .cancelled => pure true
            | .error error => do
                failures.that "WS24 the parked read observes the delayed cancel as `.cancelled`"
                  (TransportStd.Error.toString error) false
            | .ok _ => do
                failures.that "WS24 the parked read observes the delayed cancel as `.cancelled`"
                  "a read increment arrived before the cancellation" false
          let signalOk ←
            match ← IO.wait signalTask with
            | .ok () => pure true
            | .error error => do
                failures.that "WS24 the delayed signal task completes" (toString error) false
          let note ← TransportStd.Takeover.close takeover
          let closeOk ←
            match note with
            | none => pure true
            | some error => do
                failures.that "WS24 the takeover closes cleanly"
                  (TransportStd.Error.toString error) false
          pure (readyOk && typed && signalOk && closeOk)

/-! ## WS25: a bounded takeover write and the reservation it retains -/

/-- Close a taken-over carrier, retrying the transport's retryable `sendFailed` refusal (a native
writer still holds the reservation) until it settles or the attempts run out. A reserved teardown
is sticky, so any other note is returned at once. -/
partial def closeTakeoverRetrying (takeover : TransportStd.Takeover) (attempts : Nat) :
    IO (Option TransportStd.Error) := do
  let note ← TransportStd.Takeover.close takeover
  match note with
  | some (.sendFailed _) =>
      if attempts == 0 then pure note
      else do
        Async.block (Std.Async.sleep (Std.Time.Millisecond.Offset.ofNat 10))
        closeTakeoverRetrying takeover (attempts - 1)
  | other => pure other

def case25 : IO Bool :=
  runCase "WS25 a bounded takeover write expires while its native write is still running" fun failures => do
    withPeer "deadline" none fun peer => do
      match ← directTakeover
          { baseTransport with deadline := some (Std.Time.Millisecond.Offset.ofNat 10000) }
          peer.port "/direct" with
      | .error error => do
          failures.that "WS25 the direct takeover opens" error false
      | .ok takeover => do
          -- The peer prints the upgrade head, then `READY` as it parks; consume both before the
          -- write checks, so a later `CLOSED` can only be the final release.
          let _ ← peer.nextLine
          let ready ← peer.nextLine
          let readyOk ← failures.eq
            "WS25 the peer is upgraded and parked before the bounded write" "READY" ready
          let gate ← (IO.Promise.new : IO (IO.Promise Unit))
          let started ← (IO.Promise.new : IO (IO.Promise Unit))
          let completed ← (IO.Promise.new : IO (IO.Promise Unit))
          let entries ← IO.mkRef (0 : Nat)
          let exits ← IO.mkRef (0 : Nat)
          -- The fake writer stands in for the native write: it signals its start, holds until the
          -- gate is released, then signals completion. Only the write is substituted; the
          -- takeover's reads and close still act on the real carrier.
          let hooks : TransportStd.InternalTesting.WriteHooks := {
            write := fun _bytes => do
              entries.modify (fun count => count + 1)
              let _ ← IO.Promise.resolve () started
              let _ ← IO.wait gate.result?
              let _ ← IO.Promise.resolve () completed
              exits.modify (fun count => count + 1)
              pure (.ok ()) }
          let hooked := TransportStd.InternalTesting.takeoverWithWriteHooks takeover hooks
          -- A mandatory later release keeps a writer that missed every earlier one from outliving
          -- the case. Resolving an already-resolved promise is a no-op.
          let fallback ← delayTask 800 do
            let _ ← IO.Promise.resolve () gate
          let outcome ← TransportStd.Takeover.writeWith? hooked
            (ByteArray.mk #[0x74, 0x65, 0x73, 0x74])
            { deadline := some (Std.Time.Millisecond.Offset.ofNat 100) }
          let entered ← started.isResolved
          let finished ← completed.isResolved
          let firstOk ← failures.that
            "WS25 the caller returns while the fake writer is still inside its native write"
            s!"entered = {entered}, finished = {finished}, outcome = {reprStr outcome}"
            (entered && !finished
              && (match outcome with
                  | .error .deadlineExpired => true
                  | _ => false))
          -- A second bounded write while the first writer still holds the carrier's reservation
          -- is refused atomically, before its hook could be entered.
          let entriesBefore ← entries.get
          let second ← TransportStd.Takeover.writeWith? hooked
            (ByteArray.mk #[0x74, 0x65, 0x73, 0x74])
            { deadline := some (Std.Time.Millisecond.Offset.ofNat 100) }
          let entriesAfter ← entries.get
          let secondTyped ←
            match second with
            | .error (.sendFailed _) => pure true
            | .error error => do
                failures.that
                  "WS25 a second bounded write is refused as the typed `sendFailed`"
                  (TransportStd.Error.toString error) false
            | .ok () => do
                failures.that
                  "WS25 a second bounded write is refused as the typed `sendFailed`"
                  "the second write was admitted" false
          let secondOk ← failures.that
            "WS25 the second write is refused atomically without another hook call"
            s!"entries before = {entriesBefore}, after = {entriesAfter}"
            (secondTyped && entriesAfter == entriesBefore && !(← completed.isResolved))
          -- A close while the timed-out writer is still running is the transport's typed deferred
          -- note: nothing is released under that writer.
          let note ← TransportStd.Takeover.close hooked
          let deferredOk ←
            match note with
            | some (.sendFailed _) => pure true
            | some error => do
                failures.that
                  "WS25 a close while the timed-out writer is gated is a typed deferred note"
                  (TransportStd.Error.toString error) false
            | none => do
                failures.that
                  "WS25 a close while the timed-out writer is gated is a typed deferred note"
                  "the carrier was released under the running writer" false
          -- Release the writer; once it exits, the reservation is free and a close succeeds.
          let _ ← IO.Promise.resolve () gate
          let _ ← IO.wait completed.result?
          let closeNote ← closeTakeoverRetrying hooked 300
          let closeOk ←
            match closeNote with
            | none => pure true
            | some error => do
                failures.that "WS25 the takeover closes cleanly after the writer exits"
                  (TransportStd.Error.toString error) false
          let entriesFinal ← entries.get
          let exitsFinal ← exits.get
          let exitsOk ← failures.eq
            "WS25 every hook entry that started leaves its body before the carrier is closed"
            entriesFinal exitsFinal
          let line ← peer.nextLine
          let lineOk ← failures.eq
            "WS25 the peer observes the final carrier release" "CLOSED" line
          let fallbackOk ←
            match ← IO.wait fallback with
            | .ok () => pure true
            | .error error => do
                failures.that "WS25 the cleanup fallback is joined" (toString error) false
          pure (readyOk && firstOk && secondOk && deferredOk && closeOk && exitsOk && lineOk
            && fallbackOk)

/-! ## WS26: a close that waits for a teardown already committed -/

def case26 : IO Bool :=
  runCase "WS26 a close waits for a committed teardown and reports its own typed deadline" fun failures => do
    withPeer "close" none fun peer => do
      let config : WebSocketStd.Config :=
        { transport := baseTransport,
          closeTimeout := some (Std.Time.Millisecond.Offset.ofNat 250) }
      match ← WebSocketStd.connect config (wsUrl peer.port "/close") with
      | .error error => do
          failures.that "WS26 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let gate ← (IO.Promise.new : IO (IO.Promise Unit))
          let entered ← (OneShot.new : IO (OneShot Unit))
          let hooked := WebSocketStd.InternalTesting.clientWithCloseHooks client {
            beforeRelease := do
              OneShot.resolve entered ()
              let _ ← IO.wait gate.result? }
          -- The receive is only the teardown trigger: it reads the peer's close, echoes it, and
          -- enters the carrier release, where the hook holds the reserved teardown.
          let receiveTask ← IO.asTask (WebSocketStd.receive? hooked)
          let fallback ← delayTask 1500 do
            OneShot.resolve entered ()
            let _ ← IO.Promise.resolve () gate
          let _ ← IO.wait entered.result?
          let first ← WebSocketStd.close hooked
          let firstOk ←
            match first with
            | .error (.transport .deadlineExpired) => pure true
            | .error error => do
                failures.that
                  "WS26 the first close waits out its budget and is a typed deadline"
                  (toString error) false
            | .ok () => do
                failures.that
                  "WS26 the first close waits out its budget and is a typed deadline"
                  "the first close reported `.ok` while the teardown was gated" false
          let second ← WebSocketStd.close hooked
          let secondOk ←
            match second with
            | .error (.transport .deadlineExpired) => pure true
            | .error error => do
                failures.that
                  "WS26 the second close spends its own budget and is a typed deadline"
                  (toString error) false
            | .ok () => do
                failures.that
                  "WS26 the second close spends its own budget and is a typed deadline"
                  "the second close reported `.ok` while the teardown was gated" false
          let _ ← IO.Promise.resolve () gate
          let third ← WebSocketStd.close hooked
          let thirdOk ← checkCompleted failures
            "WS26 a later fresh-budget close observes the finished teardown as `.ok`" third
          let line ← peer.nextLine
          let lineOk ← failures.eq
            "WS26 the peer observes the release the close waited for" "CLOSED" line
          let receiveOk ←
            match ← IO.wait receiveTask with
            | .ok _ => pure true
            | .error error => do
                failures.that "WS26 the teardown-triggering receive is joined cleanly"
                  (toString error) false
          let fallbackOk ←
            match ← IO.wait fallback with
            | .ok () => pure true
            | .error error => do
                failures.that "WS26 the cleanup fallback is joined" (toString error) false
          pure (headOk && firstOk && secondOk && thirdOk && lineOk && receiveOk && fallbackOk)

/-! ## WS27: an application send after the close commits -/

def case27 : IO Bool :=
  runCase "WS27 an application send after close commits is refused locally, control frames still pass" fun failures => do
    withPeer "ping-pong" none fun peer => do
      let config : WebSocketStd.Config :=
        { transport := baseTransport,
          closeTimeout := some (Std.Time.Millisecond.Offset.ofNat 3000) }
      match ← WebSocketStd.connect config (wsUrl peer.port "/close-send") with
      | .error error => do
          failures.that "WS27 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let frames ← IO.mkRef (#[] : Array Nat)
          let committed ← (OneShot.new : IO (OneShot Unit))
          let firstSeen ← (OneShot.new : IO (OneShot Unit))
          let observer : ByteArray → IO Unit := fun bytes => do
            match observedOpcode? bytes with
            | some opcode => do
                frames.modify fun seen => seen.push opcode
                if opcode == 1 then OneShot.resolve firstSeen ()
                -- The observer runs before the carrier write, so this signal fires while the
                -- close is committed but before its frame can reach the peer.
                if opcode == 8 then OneShot.resolve committed ()
            | none => pure ()
          let observed := WebSocketStd.InternalTesting.withWriteObserver client observer
          -- Affirmative control for the no-write detector: one application text frame is written
          -- through the same observed client, and the observer must record its opcode before the
          -- detector is used to claim an absence.
          let firstSent ← WebSocketStd.sendText observed "first"
          let firstSentOk ← checkCompleted failures
            "WS27 the application frame before the close is written" firstSent
          let detectorFallback ← delayTask 1000 do
            OneShot.resolve firstSeen ()
          let firstSeen? ← IO.wait firstSeen.result?
          let seenFrames ← frames.get
          let detectorOk ← failures.that
            "WS27 the write observer records the application frame it is used to detect"
            s!"observed frames = {repr seenFrames}"
            (match firstSeen? with
             | some () => true
             | none => false)
          let closeTask ← IO.asTask (WebSocketStd.close observed)
          let fallback ← delayTask 2500 do
            OneShot.resolve committed ()
          let _ ← IO.wait committed.result?
          let before ← frames.get
          let refused ← WebSocketStd.sendText observed "after-close"
          let after ← frames.get
          let refusedOk ←
            match refused with
            | .error error => do
                failures.that
                  "WS27 the send after a committed close is the typed local busy refusal"
                  (toString error) (error.isBusy)
            | .ok () => do
                failures.that
                  "WS27 the send after a committed close is the typed local busy refusal"
                  "the send was admitted" false
          let onesBefore := countOpcode before 1
          let onesAfter := countOpcode after 1
          let noCarrierTouchOk ← failures.that
            "WS27 the refused send leaves the application-frame count unchanged"
            (s!"opcode 1 before = {onesBefore}, after = {onesAfter}; " ++
              s!"observed frames before = {repr before}, after = {repr after}")
            (onesAfter == onesBefore)
          let closeResult ← awaitTask closeTask
          let closeOk ← checkCompleted failures
            "WS27 the committed close still completes through the peer's close and the release"
            closeResult
          let closedLine ← peer.nextLine
          let closedOk ← failures.eq
            "WS27 the close remains peer-close and release driven" "CLOSED" closedLine
          let framesSeen ← frames.get
          -- Everything after the one affirmative application frame is the close handshake's own
          -- traffic: the close frame and the pong answering the peer's ping, and no new text.
          let laterFrames :=
            match framesSeen.toList with
            | 1 :: rest => rest
            | other => other
          let controlOk ← failures.that
            "WS27 the close frame and the answering pong are the only later writes"
            s!"observed frames = {repr framesSeen}, later = {repr laterFrames}"
            (laterFrames.any (fun opcode => opcode == 8)
              && laterFrames.any (fun opcode => opcode == 10)
              && !(laterFrames.any (fun opcode => opcode == 1)))
          let fallbackOk ←
            match ← IO.wait fallback with
            | .ok () => pure true
            | .error error => do
                failures.that "WS27 the cleanup fallback is joined" (toString error) false
          let detectorFallbackOk ←
            match ← IO.wait detectorFallback with
            | .ok () => pure true
            | .error error => do
                failures.that "WS27 the detector fallback is joined" (toString error) false
          pure (headOk && firstSentOk && detectorOk && refusedOk && noCarrierTouchOk && closeOk
            && closedOk && controlOk && fallbackOk && detectorFallbackOk)

/-! ## WS28: a pong queued behind an in-flight application write -/

def case28 : IO Bool :=
  runCase "WS28 a pong decoded behind an application write is queued and serialized" fun failures => do
    withPeer "ping-pong" none fun peer => do
      let config : WebSocketStd.Config :=
        { transport := baseTransport,
          readDeadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
      match ← WebSocketStd.connect config (wsUrl peer.port "/ping-pong") with
      | .error error => do
          failures.that "WS28 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let gate ← (IO.Promise.new : IO (IO.Promise Unit))
          let entered ← (OneShot.new : IO (OneShot Unit))
          let gateSeam : TransportStd.InternalTesting.WriteGate := {
            beforeWrite := do
              OneShot.resolve entered ()
              let _ ← IO.wait gate.result? }
          let frames ← IO.mkRef (#[] : Array Nat)
          let observer : ByteArray → IO Unit := fun bytes => do
            match observedOpcode? bytes with
            | some opcode => frames.modify fun seen => seen.push opcode
            | none => pure ()
          let queuedOpcode ← IO.mkRef (none : Option Http.WebSocket.Opcode)
          let race ← (OneShot.new : IO (OneShot Bool))
          let queueObserver : Http.WebSocket.Opcode → IO Unit := fun opcode => do
            queuedOpcode.set (some opcode)
            OneShot.resolve race true
          let receivedRef ← IO.mkRef
            (none : Option (Except WebSocketStd.Error (Option WebSocketStd.Message)))
          let gated := WebSocketStd.InternalTesting.withControlWriteQueuedObserver
            (WebSocketStd.InternalTesting.withWriteObserver
              (WebSocketStd.InternalTesting.withWriteGate client gateSeam) observer)
            queueObserver
          -- The first application text frame's native write is held inside the carrier
          -- reservation; only then is the receive started, so the decoded ping must queue.
          let sendTask ← IO.asTask (WebSocketStd.sendText gated "first")
          let fallback ← delayTask 1500 do
            OneShot.resolve entered ()
            let _ ← IO.Promise.resolve () gate
            OneShot.resolve race false
          let _ ← IO.wait entered.result?
          let receiveTask ← IO.asTask do
            let outcome ← WebSocketStd.receive? gated
            receivedRef.set (some outcome)
            OneShot.resolve race false
            pure outcome
          let raceResult ← IO.wait race.result?
          let queueWon := raceResult.getD false
          let queuedOpcode? ← queuedOpcode.get
          let _ ← IO.Promise.resolve () gate
          let sendResult ← awaitTask sendTask
          let received ← awaitTask receiveTask
          let framesSeen ← frames.get
          let textBeforePong :=
            match firstIndex? framesSeen.toList 1, firstIndex? framesSeen.toList 10 with
            | some text, some pong => text < pong
            | _, _ => false
          let queuedOk ← failures.that
            "WS28 the pong is queued behind the application write instead of failing"
            s!"queue event = {queueWon}, opcode = {reprStr queuedOpcode?}"
            (queueWon
              && (match queuedOpcode? with
                  | some .pong => true
                  | _ => false))
          let sentOk ← checkCompleted failures
            "WS28 the application text is written after the gate is released" sendResult
          let receivedOk ← checkMessage failures
            "WS28 the queueing pong is followed by the peer's text" (some (.text "pong-ok"))
            received
          let framesOk ← failures.that
            "WS28 the pong write is serialized after the application text at the client boundary"
            s!"observed frames = {repr framesSeen}" textBeforePong
          -- The peer's `PONG` and a following `CLOSED` can only be written after the queued pong
          -- reaches it. When the receive outcome is not the expected success, record the missing
          -- peer observation as a failure instead of blocking on a line that will never arrive.
          let receivedExpected : Bool :=
            match received with
            | .ok (some (.text "pong-ok")) => true
            | _ => false
          let pongOk ←
            if receivedExpected then do
              let pongLine ← peer.nextLine
              failures.eq "WS28 the peer sees the matching pong" "PONG" pongLine
            else
              failures.that "WS28 the peer sees the matching pong"
                "not observed because the control response was not delivered" false
          let closeResult ← WebSocketStd.close gated
          let closeOk ← checkCompleted failures
            "WS28 the carrier closes after the serialized exchange" closeResult
          let closedOk ←
            if receivedExpected then do
              let closedLine ← peer.nextLine
              failures.eq "WS28 the peer observes the release" "CLOSED" closedLine
            else
              failures.that "WS28 the peer observes the release"
                "not observed because the control response was not delivered" false
          let fallbackOk ←
            match ← IO.wait fallback with
            | .ok () => pure true
            | .error error => do
                failures.that "WS28 the cleanup fallback is joined" (toString error) false
          pure (headOk && queuedOk && sentOk && receivedOk && framesOk && pongOk && closeOk
            && closedOk && fallbackOk)

/-! ## WS29: a close echo queued behind an in-flight application write -/

def case29 : IO Bool :=
  runCase "WS29 a close echo decoded behind an application write is queued and serialized" fun failures => do
    withPeer "close" none fun peer => do
      let config : WebSocketStd.Config :=
        { transport := baseTransport,
          readDeadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
      match ← WebSocketStd.connect config (wsUrl peer.port "/close") with
      | .error error => do
          failures.that "WS29 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let gate ← (IO.Promise.new : IO (IO.Promise Unit))
          let entered ← (OneShot.new : IO (OneShot Unit))
          let gateSeam : TransportStd.InternalTesting.WriteGate := {
            beforeWrite := do
              OneShot.resolve entered ()
              let _ ← IO.wait gate.result? }
          let frames ← IO.mkRef (#[] : Array Nat)
          let closeFrames ← IO.mkRef (#[] : Array (Nat × Nat × Bool))
          let observer : ByteArray → IO Unit := fun bytes => do
            match observedOpcode? bytes with
            | some opcode => do
                frames.modify fun seen => seen.push opcode
                if opcode == 8 && bytes.size >= 2 then
                  let second := (bytes.get! 1).toNat
                  closeFrames.modify fun seen =>
                    seen.push (opcode, second % 128, second >= 128)
            | none => pure ()
          let queuedOpcode ← IO.mkRef (none : Option Http.WebSocket.Opcode)
          let race ← (OneShot.new : IO (OneShot Bool))
          let queueObserver : Http.WebSocket.Opcode → IO Unit := fun opcode => do
            queuedOpcode.set (some opcode)
            OneShot.resolve race true
          let receivedRef ← IO.mkRef
            (none : Option (Except WebSocketStd.Error (Option WebSocketStd.Message)))
          let gated := WebSocketStd.InternalTesting.withControlWriteQueuedObserver
            (WebSocketStd.InternalTesting.withWriteObserver
              (WebSocketStd.InternalTesting.withWriteGate client gateSeam) observer)
            queueObserver
          let sendTask ← IO.asTask (WebSocketStd.sendText gated "first")
          let fallback ← delayTask 1500 do
            OneShot.resolve entered ()
            let _ ← IO.Promise.resolve () gate
            OneShot.resolve race false
          let _ ← IO.wait entered.result?
          let receiveTask ← IO.asTask do
            let outcome ← WebSocketStd.receive? gated
            receivedRef.set (some outcome)
            OneShot.resolve race false
            pure outcome
          let raceResult ← IO.wait race.result?
          let queueWon := raceResult.getD false
          let queuedOpcode? ← queuedOpcode.get
          let _ ← IO.Promise.resolve () gate
          let sendResult ← awaitTask sendTask
          let received ← awaitTask receiveTask
          let framesSeen ← frames.get
          let closeFramesSeen ← closeFrames.get
          let textBeforeClose :=
            match firstIndex? framesSeen.toList 1, firstIndex? framesSeen.toList 8 with
            | some text, some close => text < close
            | _, _ => false
          let queuedOk ← failures.that
            "WS29 the close echo is queued behind the application write instead of failing"
            s!"queue event = {queueWon}, opcode = {reprStr queuedOpcode?}"
            (queueWon
              && (match queuedOpcode? with
                  | some .close => true
                  | _ => false))
          let sentOk ← checkCompleted failures
            "WS29 the application text is written after the gate is released" sendResult
          let receivedOk ← checkMessage failures
            "WS29 the queued echo is followed by the peer's close observation"
            (some (.close (some 1000) "bye")) received
          let framesOk ← failures.that
            "WS29 the close echo is serialized after the application text at the client boundary"
            s!"observed frames = {repr framesSeen}" textBeforeClose
          let echoOk ← failures.that
            "WS29 the Client-to-Takeover boundary sees exactly one empty masked close echo"
            s!"encoded close frames = {repr closeFramesSeen} (opcode, payload length, masked)"
            (closeFramesSeen == #[(8, 0, true)])
          -- When the echo was not delivered, the peer never drains to the release that prints
          -- `CLOSED`; record the missing observation rather than blocking on it.
          let receivedExpected : Bool :=
            match received with
            | .ok (some (.close (some 1000) "bye")) => true
            | _ => false
          let closedOk ←
            if receivedExpected then do
              let closedLine ← peer.nextLine
              failures.eq "WS29 the peer observes the release after the echo" "CLOSED" closedLine
            else
              failures.that "WS29 the peer observes the release after the echo"
                "not observed because the control response was not delivered" false
          let closeResult ← WebSocketStd.close gated
          let closeOk ← checkCompleted failures
            "WS29 the public close after the receive is a no-op" closeResult
          let fallbackOk ←
            match ← IO.wait fallback with
            | .ok () => pure true
            | .error error => do
                failures.that "WS29 the cleanup fallback is joined" (toString error) false
          pure (headOk && queuedOk && sentOk && receivedOk && framesOk && echoOk && closedOk
            && closeOk && fallbackOk)

/-! ## WS30: a close after the peer resets the carrier -/

def case30 : IO Bool :=
  runCase "WS30 a close after the peer's reset reports success" fun failures => do
    withPeer "close-reply-reset" none fun peer => do
      let config : WebSocketStd.Config := { transport := baseTransport }
      match ← WebSocketStd.connect config (wsUrl peer.port "/close-reply") with
      | .error error => do
          failures.that "WS30 the handshake completes" (toString error) false
      | .ok client => do
          let headOk ← checkUpgradeHead failures peer
          let upgradeLine ← peer.nextLine
          let upgradeOk ← failures.eq
            "WS30 the peer upgrades before the caller's close" "UPGRADED" upgradeLine
          let gate ← (IO.Promise.new : IO (IO.Promise Unit))
          let entered ← (OneShot.new : IO (OneShot Unit))
          let hooked := WebSocketStd.InternalTesting.clientWithCloseHooks client {
            beforeRelease := do
              OneShot.resolve entered ()
              let _ ← IO.wait gate.result? }
          let closeTask ← IO.asTask (WebSocketStd.close hooked)
          let _ ← IO.wait entered.result?
          -- The peer prints `RESET` after its abortive close, so this row proves the reset was
          -- sent before the caller's release runs.
          peer.release
          let resetLine ← peer.nextLine
          let resetOk ← failures.eq
            "WS30 the peer resets the carrier before the caller's release" "RESET" resetLine
          let _ ← IO.Promise.resolve () gate
          let closeResult ← awaitTask closeTask
          let closeOk ← checkCompleted failures
            "WS30 the public close after the reset reports success" closeResult
          pure (headOk && upgradeOk && resetOk && closeOk)

/-! ## Case table -/

/-- Every case, in run order. The name is the accepted selection vocabulary. -/
def cases : List (String × IO Bool) := [
  ("WS01", case01),
  ("WS02", case02),
  ("WS03", case03),
  ("WS04", case04),
  ("WS05", case05),
  ("WS06", case06),
  ("WS07", case07),
  ("WS08", case08),
  ("WS09", case09),
  ("WS10", case10),
  ("WS11", case11),
  ("WS12", case12),
  ("WS13", case13),
  ("WS14", case14),
  ("WS15", case15),
  ("WS16", case16),
  ("WS17", case17),
  ("WS18", case18),
  ("WS19", case19),
  ("WS20", case20),
  ("WS21", case21),
  ("WS22", case22),
  ("WS23", case23),
  ("WS24", case24),
  ("WS25", case25),
  ("WS26", case26),
  ("WS27", case27),
  ("WS28", case28),
  ("WS29", case29),
  ("WS30", case30)]

def names : List String := cases.map (fun entry => entry.1)

/-- Run exactly one named case. An unknown name is refused with the supported names. -/
def runOnly (name : String) : IO Bool := do
  match cases.find? (fun entry => entry.1 == name) with
  | some (_, action) => action
  | none => do
      IO.println s!"FAIL {name}: unsupported case; supported names are: {String.intercalate ", " names}"
      pure false

/-- Run every case, or exactly the one named by `WEBSOCKET_STD_CASE`. -/
def runCases : IO UInt32 := do
  let only? ← IO.getEnv "WEBSOCKET_STD_CASE"
  match only? with
  | some name =>
      if names.any (fun entry => entry == name) then do
        let ok ← runOnly name
        pure (if ok then 0 else 1)
      else do
        IO.println s!"FAIL WEBSOCKET_STD_CASE: {reprStr name} is not a supported case name; supported names are: {String.intercalate ", " names}"
        pure 1
  | none => do
      let mut ok := true
      for (_, action) in cases do
        ok := (← action) && ok
      IO.println (if ok then "PASS websocket-std: all cases passed"
        else "FAIL websocket-std: one or more cases failed")
      pure (if ok then 0 else 1)

end WebSocketStdCases

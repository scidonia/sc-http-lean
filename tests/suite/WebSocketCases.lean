/-
  The `WebSocketLeanin` and `TransportStd` upgrade cases for the repository conformance suite.

  Actor: a caller of the public surfaces, holding the package's `Config` and the carrier's
  `TransportLeanin.Controls` for `WebSocketLeanin`, or `TransportStd`'s own carrier for the
  `std` route. Boundary: the public `connect` / `close` surface and `TransportStd.Connection.start`,
  each exercised against the package-local loopback peer over `127.0.0.1`, never a mock transport.

  `closeCase` drives the client-initiated close handshake: the peer records the client's masked
  close, withholds its own close behind a barrier, and reports a carrier end before the answering
  close as `EARLY-EOF`. A client that is still inside the handshake answers the peer's ping probe
  with a pong, so the barrier separates "close is still pending while the peer withholds" from
  "close released the carrier without reading the peer's close" without any elapsed-time check.

  `stdUpgradeCase` drives `TransportStd.Connection.start` with an Upgrade request whose head the
  peer reports. The head must carry exactly one generated `Connection: Upgrade`, and the carrier
  must stay reusable after the keep-alive response is drained.

  `leaninUpgradeCase` drives the same Upgrade request through `TransportLeanin.Connection.start`
  under the caller's normal `.keepAlive`. This is a lifecycle case for a non-switching 200, not a
  WebSocket takeover: the head carries exactly one generated `Connection: Upgrade` and
  `Upgrade: websocket`, the fixed `ok` body completes, `Connection.reusable?` is true, and
  `Connection.close` releases the carrier.
-/
import WebSocketLeanin
import TransportStd
import TransportLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import SuiteReport
import WebSocketStdCases

open Http
open SuiteReport

namespace SuiteWebSocket

/-! ## The package peer -/

/-- The package peer's source, found from the suite directory or the repository root. -/
private def locatePeerSource : IO System.FilePath := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd / ".." / ".." / "packages" / "websocket-leanin" / "peer" / "peer.c",
    cwd / "packages" / "websocket-leanin" / "peer" / "peer.c"]
  let mut found : Option System.FilePath := none
  for candidate in candidates do
    if (← System.FilePath.pathExists candidate) then
      if found.isNone then
        found := some candidate
  match found with
  | some source => pure source
  | none =>
    throw (IO.userError
      s!"the package peer source was not found from {cwd}; run the suite from tests/suite")

/-- Read one line from a pipe one byte at a time, so a read cannot pass the newline. -/
private def readLineFrom (handle : IO.FS.Handle) (limit : Nat) : IO String := do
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

/-- One started package peer: its ephemeral port, its next reported line, the barrier release, and
a stop that kills, reaps and removes its temporary build directory. -/
private structure Peer where
  port : Nat
  nextLine : IO String
  release : IO Unit
  stop : IO Unit

/-- Compile the tracked package peer into a temporary directory, start it in `mode`, and run
`body`. The peer binds only `127.0.0.1`; its standard input is a pipe, which the close barrier uses
as its release channel. The peer and the temporary directory are cleaned up on every path. -/
private def withPeer (mode : String) (body : Peer → IO Bool) : IO Bool := do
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
  let child ←
    try
      IO.Process.spawn {
        cmd := executable.toString
        args := #[mode]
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

private def hexValue? (character : Char) : Option UInt8 :=
  let value := character.toNat
  if 48 ≤ value && value ≤ 57 then
    some (UInt8.ofNat (value - 48))
  else if 97 ≤ value && value ≤ 102 then
    some (UInt8.ofNat (value - 87))
  else if 65 ≤ value && value ≤ 70 then
    some (UInt8.ofNat (value - 55))
  else
    none

private def decodeHex (text : String) : Option ByteArray :=
  let rec go (characters : List Char) (bytes : ByteArray) : Option ByteArray :=
    match characters with
    | [] => some bytes
    | high :: low :: rest => do
        let high ← hexValue? high
        let low ← hexValue? low
        go rest (bytes.push (high * 16 + low))
    | _ => none
  go text.toList ByteArray.empty

private def headFieldValues (head : ByteArray) (name : String) : List String :=
  let text := String.fromUTF8? head |>.getD ""
  (text.splitOn "\r\n").filterMap fun line =>
    match line.splitOn ":" with
    | field :: value :: rest =>
        if field.trimAscii.toString.toLower == name.toLower then
          some (String.intercalate ":" (value :: rest)).trimAscii.toString
        else
          none
    | _ => none

/-! ## The client-initiated close case -/

/-- The public client's close on a live upgraded carrier. The peer records the masked close, keeps
its own close withheld, and the case observes that the close is still pending: the peer's ping
probe is answered while the carrier stays open. Once released, the peer answers and observes the
carrier end, and only then does `close` return. -/
def closeCase (executor : LeanIn.Runtime.Executor 256) : IO Bool :=
  runCase "websocket-close" fun failures => do
    withPeer "close-barrier" fun peer => do
      let completed ← IO.mkRef (none : Option (Except WebSocketLeanin.Error Unit))
      let worker ← IO.asTask (do
        let outcome ←
          try
            let hooks ← LeanIn.Runtime.Hooks.new
            let clock := LeanIn.Runtime.Clock.live hooks
            let controls ← TransportLeanin.Controls.withoutStop hooks clock
            LeanIn.Runtime.run executor (show WebSocketLeanin.EA Unit from do
              let client ← WebSocketLeanin.connect {}
                s!"ws://127.0.0.1:{peer.port}/close-barrier" controls
              WebSocketLeanin.close client)
          catch error => pure (.error (.protocol s!"the close worker threw: {error}"))
        completed.set (some outcome)) _root_.Task.Priority.dedicated
      let headLine ← peer.nextLine
      let headOk ← failures.that "W4-11: the client opens a websocket upgrade"
        s!"the peer printed {reprStr headLine} instead of a request head"
        (headLine.startsWith "HEAD ")
      let upgraded ← peer.nextLine
      let upgradedOk ← failures.eq "W4-11: the upgrade completes" "UPGRADED" upgraded
      let closeLine ← peer.nextLine
      let closeOk ← failures.that
        "W4-11: the client sends a masked close with code 1000"
        s!"the peer printed {reprStr closeLine} instead of the masked close"
        (closeLine == "CLOSE 2 1000")
      let withholding ← peer.nextLine
      let withholdingOk ← failures.eq
        "W4-11: the peer records the close before it answers" "WITHHOLDING" withholding
      let held ← peer.nextLine
      let pending? ← completed.get
      let heldOk ← failures.that
        "W4-11: close remains pending while the peer withholds its close"
        (if held != "PONG" then
           s!"the peer observed `{held}` before it sent its close"
         else match pending? with
           | some _ => "the close returned before the peer's close frame"
           | none => "the close returned without the peer's close frame")
        (held == "PONG" && pending?.isNone)
      peer.release
      let _ ←
        try IO.wait worker
        catch error => pure (.error error)
      let outcome? ← completed.get
      let outcomeOk ←
        match outcome? with
        | some (.ok ()) => pure true
        | some (.error error) => do
            failures.that
              "W4-11: the close completes after the peer's close"
              (WebSocketLeanin.Error.toString error) false
        | none => do
            failures.that
              "W4-11: the close completes after the peer's close"
              "the close did not return" false
      let closedLine ← peer.nextLine
      let closedOk ← failures.eq
        "W4-11: the peer observes the carrier close after its own close" "CLOSED" closedLine
      pure (headOk && upgradedOk && closeOk && withholdingOk && heldOk && outcomeOk && closedOk)

/-! ## The `std` upgrade-head case -/

private def headOf? (events : Array TransportStd.Event) :
    Option Http.Wire.ResponseHead :=
  events.findSome? fun event =>
    match event with
    | .head head => some head
    | _ => none

private def bodyBytes (events : Array TransportStd.Event) : ByteArray :=
  events.foldl (fun accumulated event =>
    match event with
    | .body bytes => accumulated ++ bytes
    | _ => accumulated) ByteArray.empty

private def lastIsComplete (events : Array TransportStd.Event) : Bool :=
  if events.isEmpty then
    false
  else
    match events[events.size - 1]? with
    | some .complete => true
    | _ => false

private partial def drain (stream : TransportStd.Exchange) (events : Array TransportStd.Event)
    (fuel : Nat) : IO (Except TransportStd.Error (Array TransportStd.Event)) := do
  if fuel == 0 then
    pure (.ok events)
  else
    match ← TransportStd.nextEvent stream with
    | .error error => pure (.error error)
    | .ok none => pure (.ok events)
    | .ok (some event) => drain stream (events.push event) (fuel - 1)

/-- `TransportStd.Connection.start` with an Upgrade request: its rendered head carries exactly one
generated `Connection: Upgrade`, and the keep-alive carrier stays reusable after the response is
drained. The peer answers with a fixed 200, so the carrier's reuse disposition is the engine's. -/
def stdUpgradeCase (_executor : LeanIn.Runtime.Executor 256) : IO Bool :=
  runCase "websocket-std-upgrade" fun failures => do
    withPeer "http-keepalive" fun peer => do
      let upgrade ←
        match Header.of? "Upgrade" "websocket" with
        | .ok header => pure header
        | .error error =>
            throw (IO.userError s!"the Upgrade header is invalid: {reprStr error}")
      let request : Request := {
        method := .get
        url := {
          scheme := "http"
          host := "127.0.0.1"
          port := some peer.port
          path := "/upgrade" }
        headers := #[upgrade] }
      match ← TransportStd.connect ({ recvChunkSize := 4096 } : TransportStd.Config) request with
      | .error error => do
          failures.that
            "W4-04: the std carrier opens for an Upgrade request"
            (TransportStd.Error.toString error) false
      | .ok connection => do
          match ← TransportStd.Connection.start connection request .keepAlive with
          | .error error => do
              failures.that
                "W4-04: the std carrier starts the Upgrade request"
                (TransportStd.ConnectionError.toString error) false
          | .ok exchange => do
              let events ← drain exchange #[] 128
              let headLine ← peer.nextLine
              let headOk ←
                if !headLine.startsWith "HEAD " then
                  failures.that "W4-04: the peer observes the request head"
                    s!"the peer printed {reprStr headLine} instead of a HEAD row" false
                else
                  match decodeHex (headLine.drop 5).toString with
                  | none => do
                      failures.that "W4-04: the peer observes the request head"
                        "the HEAD row is not hexadecimal" false
                  | some head => do
                      let a ← failures.eq
                        "W4-04: the upgrade head carries exactly one generated Connection field"
                        ["Upgrade"] (headFieldValues head "connection")
                      let b ← failures.eq
                        "W4-04: the upgrade head names the websocket Upgrade field"
                        ["websocket"] (headFieldValues head "upgrade")
                      pure (a && b)
              let drainedOk ←
                match events with
                | .error error => do
                    failures.that
                      "W4-04: the keep-alive response drains"
                      (TransportStd.Error.toString error) false
                | .ok events => do
                    let a ← match headOf? events with
                      | some head => failures.eq "W4-04: the response status is 200" 200 head.status.code
                      | none => do
                          failures.that "W4-04: the response status is 200"
                            "no head event arrived" false
                    let b ← failures.eqBytes "W4-04: the response body is the fixed `ok`"
                      "ok".toUTF8 (bodyBytes events)
                    let c ← failures.true "W4-04: the response completes"
                      (lastIsComplete events)
                    pure (a && b && c)
              let reusable ← TransportStd.Connection.reusable? connection
              let reusableOk ← failures.true
                "W4-04: the keep-alive carrier stays reusable after the response"
                reusable
              let closeResultOk ←
                match ← TransportStd.Connection.close connection with
                | .error error => do
                    failures.that
                      "W4-04: the std carrier closes without an error"
                      (TransportStd.ConnectionError.toString error) false
                | .ok none => pure true
                | .ok (some note) => do
                    failures.that
                      "W4-04: the std carrier closes without an error"
                      (TransportStd.Error.toString note) false
              let closedLine ← peer.nextLine
              let closedOk ← failures.eq
                "W4-04: the peer observes the carrier close after the exchange"
                "CLOSED" closedLine
              pure (headOk && drainedOk && reusableOk && closeResultOk && closedOk)

/-- `TransportLeanin.Connection.start` with the caller's normal `.keepAlive` on an Upgrade request:
the rendered head carries exactly one generated `Connection: Upgrade` and `Upgrade: websocket`, the
peer's fixed 200 body drains to completion, and the carrier reports itself reusable before the
close releases it. -/
def leaninUpgradeCase (executor : LeanIn.Runtime.Executor 256) : IO Bool :=
  runCase "websocket-leanin-upgrade" fun failures => do
    withPeer "http-keepalive" fun peer => do
      let upgrade ←
        match Header.of? "Upgrade" "websocket" with
        | .ok header => pure header
        | .error error =>
            throw (IO.userError s!"the Upgrade header is invalid: {reprStr error}")
      let request : Request := {
        method := .get
        url := {
          scheme := "http"
          host := "127.0.0.1"
          port := some peer.port
          path := "/upgrade" }
        headers := #[upgrade] }
      let hooks ← LeanIn.Runtime.Hooks.new
      let clock := LeanIn.Runtime.Clock.live hooks
      let controls ← TransportLeanin.Controls.withoutStop hooks clock
      match ← LeanIn.Runtime.run executor
          (TransportLeanin.connect ({} : TransportLeanin.Config) request controls) with
      | .error error => do
          failures.that
            "W4-04: the leanin carrier opens for an Upgrade request"
            (TransportLeanin.Error.toString error) false
      | .ok connection => do
          match ← LeanIn.Runtime.run executor
              (TransportLeanin.Connection.start connection request controls .keepAlive) with
          | .error error => do
              failures.that
                "W4-04: the leanin carrier starts the Upgrade request"
                (TransportLeanin.Error.toString error) false
          | .ok (.error error) => do
              failures.that
                "W4-04: the leanin carrier starts the Upgrade request"
                (TransportLeanin.ConnectionError.toString error) false
          | .ok (.ok stream) => do
              let mut body : ByteArray := ByteArray.empty
              let mut completed := false
              let mut failed : Option String := none
              let mut reading := true
              while reading do
                match ← LeanIn.Runtime.run executor
                    (TransportLeanin.Stream.read? stream) with
                | .error error => do
                    failed := some (TransportLeanin.Error.toString error)
                    reading := false
                | .ok (some (.data bytes)) => body := body ++ bytes
                | .ok (some (.trailers _)) => pure ()
                | .ok none => do
                    completed := true
                    reading := false
              let headLine ← peer.nextLine
              let headOk ←
                if !headLine.startsWith "HEAD " then
                  failures.that "W4-04: the leanin peer observes the request head"
                    s!"the peer printed {reprStr headLine} instead of a HEAD row" false
                else
                  match decodeHex (headLine.drop 5).toString with
                  | none => do
                      failures.that "W4-04: the leanin peer observes the request head"
                        "the HEAD row is not hexadecimal" false
                  | some head => do
                      let a ← failures.eq
                        "W4-04: the leanin upgrade head carries exactly one generated Connection field"
                        ["Upgrade"] (headFieldValues head "connection")
                      let b ← failures.eq
                        "W4-04: the leanin upgrade head names the websocket Upgrade field"
                        ["websocket"] (headFieldValues head "upgrade")
                      pure (a && b)
              let drainedOk ←
                match failed with
                | some message => do
                    failures.that "W4-04: the leanin keep-alive response drains" message false
                | none => do
                    let a ← failures.eq
                      "W4-04: the leanin response status is 200" 200
                      stream.response.status.code
                    let b ← failures.eqBytes
                      "W4-04: the leanin response body is the fixed `ok`" "ok".toUTF8 body
                    let c ← failures.true "W4-04: the leanin response completes" completed
                    pure (a && b && c)
              let reusable? ← LeanIn.Runtime.run executor
                (TransportLeanin.Connection.reusable? connection)
              let reusableOk ←
                match reusable? with
                | .error error => do
                    failures.that
                      "W4-04: the leanin keep-alive carrier stays reusable after the 200 response"
                      (TransportLeanin.Error.toString error) false
                | .ok reusable =>
                    failures.true
                      "W4-04: the leanin keep-alive carrier stays reusable after the 200 response"
                      reusable
              let closed? ← LeanIn.Runtime.run executor
                (TransportLeanin.Connection.close connection)
              let closeOk ←
                match closed? with
                | .error error => do
                    failures.that
                      "W4-04: the leanin carrier closes without an error"
                      (TransportLeanin.Error.toString error) false
                | .ok (.error error) => do
                    failures.that
                      "W4-04: the leanin carrier closes without an error"
                      (TransportLeanin.ConnectionError.toString error) false
                | .ok (.ok ()) => pure true
              let closedLine ← peer.nextLine
              let closedOk ← failures.eq
                "W4-04: the leanin peer observes the carrier close after the exchange"
                "CLOSED" closedLine
              pure (headOk && drainedOk && reusableOk && closeOk && closedOk)

/-! ## The `WebSocketStd` client lane -/

/-- The first nonempty line of a guarded child's output, so a child contributes one case row. -/
private def firstLine (text : String) : Option String :=
  (text.splitOn "\n").find? fun line => !(line.trimAscii.toString.isEmpty)

/-- Run one named `WebSocketStd` case in this process. -/
def runStdCase (name : String) : IO Bool :=
  WebSocketStdCases.runOnly name

/-- Run one named `std` case under the suite's ten-second process bound, so a regression that
parks a read fails that case rather than hanging the suite. The child is this same executable,
resolved inside the shell before `timeout` replaces it. -/
def guardStdCase (name : String) : IO Bool := do
  let script :=
    "exec timeout --kill-after=1s 10s \"/proc/$PPID/exe\" --websocket-std-raw \"$1\""
  let output? ←
    try
      let output ← IO.Process.output {
        cmd := "bash"
        args := #["-c", script, "http-suite-websocket-std", name] }
      pure (some output)
    catch error => do
      IO.println s!"FAIL {name}: the ten-second process guard could not start: {error}"
      pure none
  match output? with
  | none => pure false
  | some output =>
      if output.exitCode == 124 then do
        IO.println s!"FAIL {name}: the ten-second process guard expired"
        pure false
      else
        match firstLine output.stdout with
        | none => do
            IO.println
              s!"FAIL {name}: the guarded case exited {output.exitCode} without a result"
            pure false
        | some line => do
            IO.println line
            pure (output.exitCode == 0 && line.startsWith "PASS ")

/-- Every `WebSocketStd` public-route case, each under its own process bound. -/
def runWebSocketStd : IO Bool := do
  let mut ok := true
  for name in WebSocketStdCases.names do
    ok := (← guardStdCase name) && ok
  pure ok

/-- The suite's WebSocket aggregation: the `std` upgrade-head case, the `leanin` upgrade lifecycle
case, the client-initiated close case, and the `WebSocketStd` public-route lane. -/
def run (executor : LeanIn.Runtime.Executor 256) : IO Bool := do
  let mut ok := true
  ok := (← stdUpgradeCase executor) && ok
  ok := (← leaninUpgradeCase executor) && ok
  ok := (← closeCase executor) && ok
  ok := (← runWebSocketStd) && ok
  pure ok

end SuiteWebSocket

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

/-! ## Std text-send conversion cases -/

/-- Await a spawned result task, surfacing an `IO` failure rather than discarding it. -/
private def awaitStdTask {α : Type} (task : Task (Except IO.Error α)) : IO α := do
  match ← IO.wait task with
  | .ok value => pure value
  | .error error => throw error

/-- Run `action` once after a delay on its own task, so a gated wait fails its row instead of
hanging the focused command. -/
private def stdDelayTask (milliseconds : Nat) (action : IO Unit) :
    IO (Task (Except IO.Error Unit)) :=
  IO.asTask do
    Std.Async.Async.block (Std.Async.sleep (Std.Time.Millisecond.Offset.ofNat milliseconds))
    action

/-- A readable rendering of a received message for a failure row. -/
private def describeStdMessage : Option WebSocketStd.Message → String
  | none => "end of stream"
  | some (.text value) => s!"text {reprStr value}"
  | some (.binary value) => s!"binary {describeBytes value}"
  | some (.close code reason) => s!"close {reprStr code} {reprStr reason}"

/-- A readable rendering of a `sendText` outcome for a failure row. -/
private def describeStdOutcome : Except WebSocketStd.Error Unit → String
  | .ok () => "ok ()"
  | .error error => "error: " ++ toString error

/-- `C1-STD-BUSY-NO-CONVERSION`: a second public `sendText` against a client whose first send is
held at the carrier write gate is refused with `.busy` before its text payload is converted.

The gate holds the admitted first frame inside its carrier write reservation. While it is held, the
first send has converted its text exactly once and has not finished; the second call is awaited
synchronously and must leave the conversion count unchanged. The gate is then released, and the
first send's echoed text, the close, and the carrier release complete the case. -/
def stdBusyNoConversionCase : IO Bool :=
  runCase "C1-STD-BUSY-NO-CONVERSION" fun failures => do
    withPeer "echo" fun peer => do
      let config : WebSocketStd.Config :=
        { transport := { deadline := some (Std.Time.Millisecond.Offset.ofNat 10000) } }
      match ← WebSocketStd.connect config s!"ws://127.0.0.1:{peer.port}/c1-busy" with
      | .error error => do
          failures.that "C1-STD-BUSY-NO-CONVERSION the handshake completes"
            (toString error) false
      | .ok client => do
          let headLine ← peer.nextLine
          let headOk ← failures.that
            "C1-STD-BUSY-NO-CONVERSION the peer observes the upgrade request head"
            s!"the peer printed {reprStr headLine} instead of a HEAD row"
            (headLine.startsWith "HEAD ")
          let conversions ← IO.mkRef (0 : Nat)
          let observed := WebSocketStd.InternalTesting.withTextConversionObserver client
            (fun _ => conversions.modify fun count => count + 1)
          let entered ← (IO.Promise.new : IO (IO.Promise Unit))
          let release ← (IO.Promise.new : IO (IO.Promise Unit))
          let gateReached ← IO.mkRef false
          let gateSignalled ← IO.mkRef false
          let gateReleased ← IO.mkRef false
          let signalGateReached : IO Unit := do
            gateReached.set true
            let already ← gateSignalled.modifyGet fun done => (done, true)
            unless already do
              let _ ← IO.Promise.resolve () entered
          let releaseGate : IO Unit := do
            let already ← gateReleased.modifyGet fun done => (done, true)
            unless already do
              let _ ← IO.Promise.resolve () release
          let gate : TransportStd.InternalTesting.WriteGate :=
            { beforeWrite := do
                signalGateReached
                let _ ← IO.wait release.result? }
          let gated := WebSocketStd.InternalTesting.withWriteGate observed gate
          let firstDone ← IO.mkRef (none : Option (Except WebSocketStd.Error Unit))
          let firstTask ← IO.asTask do
            let outcome ← WebSocketStd.sendText gated "x"
            firstDone.set (some outcome)
            pure outcome
          let guard ← stdDelayTask 1500 do
            let already ← gateSignalled.modifyGet fun done => (done, true)
            unless already do
              let _ ← IO.Promise.resolve () entered
            releaseGate
          let _ ← IO.wait entered.result?
          let gateOk ← failures.that
            "C1-STD-BUSY-NO-CONVERSION the admitted first send is held at the carrier write gate"
            "the write gate was not entered before the cleanup bound"
            (← gateReached.get)
          let pending? ← firstDone.get
          let pendingOk ← failures.that
            "C1-STD-BUSY-NO-CONVERSION the first send is still pending behind the gate"
            (match pending? with
             | none => "the first send was still pending"
             | some outcome => s!"the first send already finished: {describeStdOutcome outcome}")
            pending?.isNone
          let firstCount ← conversions.get
          let firstCountOk ← failures.eq
            "C1-STD-BUSY-NO-CONVERSION the held first send converted its text exactly once"
            1 firstCount
          let beforeSecond ← conversions.get
          let second ← WebSocketStd.sendText gated "refused"
          let afterSecond ← conversions.get
          let secondOk ←
            match second with
            | .error .busy => pure true
            | _ => do
                failures.that
                  "C1-STD-BUSY-NO-CONVERSION the second send is refused with `.busy`"
                  s!"got {repr second}" false
          let unchangedOk ← failures.that
            "C1-STD-BUSY-NO-CONVERSION the refused second send converts nothing"
            s!"beforeSecond = {beforeSecond}, afterSecond = {afterSecond}"
            (beforeSecond == 1 && afterSecond == beforeSecond)
          releaseGate
          let first ← awaitStdTask firstTask
          let firstOk ←
            match first with
            | .ok () => pure true
            | .error error => do
                failures.that
                  "C1-STD-BUSY-NO-CONVERSION the released first send completes"
                  (toString error) false
          let echoed ← WebSocketStd.receive? gated
          let echoedOk ←
            match echoed with
            | .ok (some (.text "x")) => pure true
            | .ok message => do
                failures.that
                  "C1-STD-BUSY-NO-CONVERSION the gate-released text is echoed"
                  s!"got {describeStdMessage message}" false
            | .error error => do
                failures.that
                  "C1-STD-BUSY-NO-CONVERSION the gate-released text is echoed"
                  (toString error) false
          let closed ← WebSocketStd.close gated
          let closeOk ←
            match closed with
            | .ok () => pure true
            | .error error => do
                failures.that
                  "C1-STD-BUSY-NO-CONVERSION the client closes after the exchange"
                  (toString error) false
          let closedLine ← peer.nextLine
          let releasedOk ← failures.eq
            "C1-STD-BUSY-NO-CONVERSION the peer observes the release after the close"
            "CLOSED" closedLine
          let guardOk ←
            match ← IO.wait guard with
            | .ok () => pure true
            | .error error => do
                failures.that
                  "C1-STD-BUSY-NO-CONVERSION the cleanup bound is joined"
                  (toString error) false
          pure (headOk && gateOk && pendingOk && firstCountOk && secondOk && unchangedOk
            && firstOk && echoedOk && closeOk && releasedOk && guardOk)

/-- `C1-STD-CLOSED-NO-CONVERSION`: a public `sendText` after the client's public `close` returned
successfully is refused, and it converts no text.

The same observer counts the affirmative pre-close text send and its echo, so the absence
assertion is made by a detector already shown to observe a real conversion in this run. The
successful close result establishes the completed handshake before the refused call. -/
def stdClosedNoConversionCase : IO Bool :=
  runCase "C1-STD-CLOSED-NO-CONVERSION" fun failures => do
    withPeer "echo" fun peer => do
      let config : WebSocketStd.Config :=
        { transport := { deadline := some (Std.Time.Millisecond.Offset.ofNat 10000) } }
      match ← WebSocketStd.connect config s!"ws://127.0.0.1:{peer.port}/c1-closed" with
      | .error error => do
          failures.that "C1-STD-CLOSED-NO-CONVERSION the handshake completes"
            (toString error) false
      | .ok client => do
          let headLine ← peer.nextLine
          let headOk ← failures.that
            "C1-STD-CLOSED-NO-CONVERSION the peer observes the upgrade request head"
            s!"the peer printed {reprStr headLine} instead of a HEAD row"
            (headLine.startsWith "HEAD ")
          let conversions ← IO.mkRef (0 : Nat)
          let observed := WebSocketStd.InternalTesting.withTextConversionObserver client
            (fun _ => conversions.modify fun count => count + 1)
          let sentControl ← WebSocketStd.sendText observed "c"
          let sentControlOk ←
            match sentControl with
            | .ok () => pure true
            | .error error => do
                failures.that
                  "C1-STD-CLOSED-NO-CONVERSION the affirmative pre-close text send is admitted"
                  (toString error) false
          let echoed ← WebSocketStd.receive? observed
          let echoedOk ←
            match echoed with
            | .ok (some (.text "c")) => pure true
            | .ok message => do
                failures.that
                  "C1-STD-CLOSED-NO-CONVERSION the affirmative pre-close text is echoed"
                  s!"got {describeStdMessage message}" false
            | .error error => do
                failures.that
                  "C1-STD-CLOSED-NO-CONVERSION the affirmative pre-close text is echoed"
                  (toString error) false
          let controlCount ← conversions.get
          let controlCountOk ← failures.eq
            "C1-STD-CLOSED-NO-CONVERSION the pre-close text send converts exactly once"
            1 controlCount
          let closed ← WebSocketStd.close observed
          let closeOk ←
            match closed with
            | .ok () => pure true
            | .error error => do
                failures.that
                  "C1-STD-CLOSED-NO-CONVERSION the close completes"
                  (toString error) false
          let closedLine ← peer.nextLine
          let releasedOk ← failures.eq
            "C1-STD-CLOSED-NO-CONVERSION the peer observes the release before the refused send"
            "CLOSED" closedLine
          let beforeClosedSend ← conversions.get
          let refused ← WebSocketStd.sendText observed "after-close"
          let afterClosedSend ← conversions.get
          let refusedOk ←
            match refused with
            | .error _ => pure true
            | .ok () => do
                failures.that
                  "C1-STD-CLOSED-NO-CONVERSION the send after close is refused"
                  s!"got {describeStdOutcome refused}" false
          let unchangedOk ← failures.that
            "C1-STD-CLOSED-NO-CONVERSION the refused send after close converts nothing"
            s!"beforeClosedSend = {beforeClosedSend}, afterClosedSend = {afterClosedSend}"
            (beforeClosedSend == 1 && afterClosedSend == beforeClosedSend)
          pure (headOk && sentControlOk && echoedOk && controlCountOk && closeOk && releasedOk
            && refusedOk && unchangedOk)

/-! ## LeanIn receive-control cases over an injected carrier -/

/-- Lift one `IO` action into the injected carrier's error channel. -/
private def liftInjectedIO {α : Type} (action : IO α) : TransportLeanin.EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- A stop token this case never sets. -/
private def unsetStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

/-- Resolve a promise once, so a cleanup path cannot race a case that already signalled or
released the same gate. -/
private def resolveGateOnce (signalled : IO.Ref Bool) (promise : IO.Promise Unit) : IO Unit := do
  let already ← signalled.modifyGet fun done => (done, true)
  unless already do
    let _ ← IO.Promise.resolve () promise

/-- One test-owned gate: the signal that a carrier or client step is parked on it, the release the
case owns, and the once-flags that bound both. -/
private structure TestGate where
  entered : IO.Promise Unit
  release : IO.Promise Unit
  enteredOnce : IO.Ref Bool
  releasedOnce : IO.Ref Bool

private def TestGate.new : IO TestGate := do
  let entered ← (IO.Promise.new : IO (IO.Promise Unit))
  let release ← (IO.Promise.new : IO (IO.Promise Unit))
  let enteredOnce ← IO.mkRef false
  let releasedOnce ← IO.mkRef false
  pure { entered, release, enteredOnce, releasedOnce }

private def TestGate.signal (gate : TestGate) : IO Unit :=
  resolveGateOnce gate.enteredOnce gate.entered

private def TestGate.releaseGate (gate : TestGate) : IO Unit :=
  resolveGateOnce gate.releasedOnce gate.release

/-- The fixed `HTTP/1.1 101` head the injected carrier answers with. -/
private def injectedUpgradeHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

/-- An unmasked server ping with no payload. -/
private def serverPingFrame : ByteArray := ByteArray.mk #[0x89, 0x00]

/-- One unmasked server text frame. The cases' messages are shorter than 126 octets, so the
seven-bit length form is exact. -/
private def serverTextFrame (text : String) : ByteArray :=
  let payload := text.toUTF8
  ByteArray.mk (([0x81, UInt8.ofNat payload.size] ++ payload.toList).toArray)

/-- The upgrade request the injected carrier's exchange carries. -/
private def injectedUpgradeRequest : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .error error => .error (reprStr error)
  | .ok header =>
      .ok {
        method := .get
        url := {
          scheme := "http"
          host := "127.0.0.1"
          port := some 9
          path := "/c1-receive" }
        headers := #[header] }

private abbrev ReceiveOutcome :=
  Except WebSocketLeanin.Error (Option WebSocketLeanin.Message)

private abbrev SingleReceiveResult := Except String ReceiveOutcome

private abbrev TwoReceiveResult := Except String (ReceiveOutcome × ReceiveOutcome)

/-- A readable rendering of a public receive result for a failure row. -/
private def describeReceiveOutcome (outcome : ReceiveOutcome) : String :=
  match outcome with
  | .error error => "error: " ++ WebSocketLeanin.Error.toString error
  | .ok none => "end of stream"
  | .ok (some (.text value)) => s!"text {reprStr value}"
  | .ok (some (.binary value)) => s!"binary {describeBytes value}"
  | .ok (some (.close code reason)) => s!"close {reprStr code} {reprStr reason}"

/-- Build a WebSocket client over the injected carrier: the exchange's `101` head is answered by
`link`, and `clientFromTakeover` performs the same initialization `connect` does. -/
private def buildInjectedClient (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor 256)
    (controls : TransportLeanin.Controls) (link : TransportLeanin.Link) :
    IO (Except String WebSocketLeanin.Client) := do
  match injectedUpgradeRequest with
  | .error message => pure (.error s!"the injected upgrade request is invalid: {message}")
  | .ok request =>
      match ← LeanIn.Runtime.runOn lp executor
          (TransportLeanin.InternalTesting.connectionWithLink
            ({} : TransportLeanin.Config) request link) with
      | .error error =>
          pure (.error s!"the injected connection was not built: {error}")
      | .ok connection =>
          match ← LeanIn.Runtime.runOn lp executor
              (TransportLeanin.Connection.start connection request controls .keepAlive) with
          | .error error =>
              pure (.error s!"the injected exchange did not start: {error}")
          | .ok (.error error) =>
              pure (.error s!"the injected exchange did not start: {reprStr error}")
          | .ok (.ok stream) =>
              match ← LeanIn.Runtime.runOn lp executor
                  (TransportLeanin.Stream.takeover? stream) with
              | .error error =>
                  pure (.error s!"the injected takeover failed: {error}")
              | .ok none =>
                  pure (.error "the 101 response did not hand over its carrier")
              | .ok (some takeover) =>
                  match ← LeanIn.Runtime.runOn lp executor
                      (WebSocketLeanin.InternalTesting.clientFromTakeover takeover
                        ({} : WebSocketLeanin.Config)) with
                  | .error error =>
                      pure (.error
                        s!"the injected client was not built: {WebSocketLeanin.Error.toString error}")
                  | .ok client => pure (.ok client)

/-- Advance the injected clock to `instant` nanoseconds by scheduling a no-op timer there and
running the harness's one advance; the receive reads this class's instant through its own
`readOrigin?` and through the read controls it passes to the carrier. -/
private def advanceInjectedClock (clock : LeanIn.Runtime.HarnessClock) (instant : Nat) :
    IO Unit := do
  LeanIn.Runtime.HarnessClock.schedule clock instant (pure ())
  let _ ← LeanIn.Runtime.HarnessClock.advance clock
  pure ()

/-- Run one injected-carrier case under a caller-owned loop. A throw from the loop entry or from
the case body outside the body's own catches is recorded and reported under the case-specific
`label`, so it fails a row naming the throw instead of escaping. The case bodies record a throw
from their own direct `runOn` section in the same cell, so a direct-call throw is reported twice:
through that case's receive-outcome row carrying the throw's message, and through this row
reporting the recorded error. -/
private def withDirectLoop (failures : Failures) (label : String)
    (body : LeanIn.Runtime.Io.CarrierLoop → IO.Ref (Option IO.Error) → IO Bool) :
    IO Bool := do
  let directFailure ← IO.mkRef (none : Option IO.Error)
  let loopOk ←
    try
      LeanIn.Runtime.withCarrierLoop fun lp => body lp directFailure
    catch error => do
      directFailure.set (some error)
      pure false
  let directOk ←
    match ← directFailure.get with
    | none => pure true
    | some error => do
        failures.that label (toString error) false
  pure (loopOk && directOk)

/-- `C1-LEANIN-STOP-RETRY`: a caller-stopped parked receive is the typed transport cancellation,
delivers no message, and leaves the same client able to consume the queued message on a later
receive.

The injected carrier answers the upgrade and parks its first payload read until the case sets the
first receive's caller stop token. It reports `.stopped` only when that supplied token is set, and
it serves the queued text on the next read without having consumed it, so the later receive
observes the message the stopped one did not. The captured connection stop stays unset, so only
the caller's control can produce the cancellation. -/
def leaninStopRetryCase (executor : LeanIn.Runtime.Executor 256) : IO Bool :=
  runCase "C1-LEANIN-STOP-RETRY" fun failures => do
    let clock ← LeanIn.Runtime.HarnessClock.new
    let hooks ← LeanIn.Runtime.Hooks.new
    let capturedStop ← unsetStop
    let callerStop ← unsetStop
    let retryStop ← unsetStop
    let controls : TransportLeanin.Controls :=
      { hooks := hooks
        clock := LeanIn.Runtime.HarnessClock.clockWithWake clock
          (LeanIn.Runtime.sharedPush executor)
        stop := capturedStop }
    let gate ← TestGate.new
    let reads ← IO.mkRef (0 : Nat)
    let closes ← IO.mkRef (0 : Nat)
    let delivered ← IO.mkRef false
    let head := injectedUpgradeHead.toUTF8
    let text := serverTextFrame "later"
    let link : TransportLeanin.Link :=
      { read := fun readControls () => do
          let index ← liftInjectedIO (reads.modifyGet fun count => (count, count + 1))
          if index == 0 then
            pure (.data head)
          else do
            if index == 1 then
              liftInjectedIO do
                gate.signal
                let _ ← IO.wait gate.release.result?
            let stopped ← liftInjectedIO
              (BaseIO.toIO (LeanIn.Task.Cancel.isSet readControls.stop.token))
            if index == 1 && stopped then
              pure (.stopped : TransportLeanin.RawRead)
            else do
              let already ← liftInjectedIO (delivered.modifyGet fun done => (done, true))
              if already then
                pure (.eof : TransportLeanin.RawRead)
              else
                pure (.data text)
        write := fun _ _ => pure ()
        close := fun () => do
          let _ ← liftInjectedIO (closes.modify fun count => count + 1)
          pure none }
    withDirectLoop failures "C1-LEANIN-STOP-RETRY the direct receive call returns a result" fun lp directFailure => do
      let stopper ← IO.asTask do
        try
          let _ ← IO.wait gate.entered.result?
          BaseIO.toIO callerStop.token.set
        finally
          gate.releaseGate
      let guard ← stdDelayTask 1500 do
        gate.signal
        gate.releaseGate
      let result? : TwoReceiveResult ←
        try
          match ← buildInjectedClient lp executor controls link with
          | .error message => pure (.error message)
          | .ok client => do
              let first ← LeanIn.Runtime.runOn lp executor
                (WebSocketLeanin.receiveWith? client { stop := callerStop })
              let second ← LeanIn.Runtime.runOn lp executor
                (WebSocketLeanin.receiveWith? client { stop := retryStop })
              pure (.ok (first, second))
        catch error => do
          directFailure.set (some error)
          pure (.error s!"the direct receive call threw: {error}")
      let stopperOk ←
        match ← IO.wait stopper with
        | .ok () => pure true
        | .error error => do
            failures.that "C1-LEANIN-STOP-RETRY the caller stop is set" (toString error) false
      let guardOk ←
        match ← IO.wait guard with
        | .ok () => pure true
        | .error error => do
            failures.that "C1-LEANIN-STOP-RETRY the cleanup bound is joined"
              (toString error) false
      let parkedOk ← failures.that
        "C1-LEANIN-STOP-RETRY the first receive is parked on its carrier read"
        "the injected read was not entered before the cleanup bound"
        (← gate.enteredOnce.get)
      let resultRecorded ← failures.true
        "C1-LEANIN-STOP-RETRY the case completes with both receive outcomes"
        (match result? with
         | .ok _ => true
         | .error _ => false)
      let outcomeOk ←
        match result? with
        | .error message => do
            failures.that "C1-LEANIN-STOP-RETRY the injected client is built" message false
        | .ok (first, second) => do
            let firstOk ←
              match first with
              | .error error =>
                  failures.that
                    "C1-LEANIN-STOP-RETRY the stopped receive is the typed transport cancellation"
                    s!"got {describeReceiveOutcome first}"
                    (error.isCancelled && error.isTransport)
              | .ok _ =>
                  failures.that
                    "C1-LEANIN-STOP-RETRY the stopped receive is the typed transport cancellation"
                    s!"got {describeReceiveOutcome first}" false
            let secondOk ←
              match second with
              | .ok (some (.text value)) =>
                  failures.that
                    "C1-LEANIN-STOP-RETRY the later receive consumes what the stopped one left"
                    s!"got {describeReceiveOutcome second}"
                    (value == "later")
              | _ =>
                  failures.that
                    "C1-LEANIN-STOP-RETRY the later receive consumes what the stopped one left"
                    s!"got {describeReceiveOutcome second}" false
            pure (firstOk && secondOk)
      let openOk ← failures.eq
        "C1-LEANIN-STOP-RETRY the carrier is not closed before cleanup" 0 (← closes.get)
      pure (resultRecorded && parkedOk && outcomeOk && openOk && guardOk && stopperOk)

/-- `C1-LEANIN-DEADLINE-RELEASE`: a receive whose caller-supplied relative budget expires while
its payload read is parked is the typed transport deadline, delivers no message, and leaves read
admission available so the same client's later receive consumes the queued message.

The injected carrier records the supplied read bound and the clock instant at read entry, parks
the read until the case advances the injected clock past the bound, and reports `.deadline` only
when a bound was supplied and is spent. The captured connection controls carry no read bound, so
only the caller's per-receive budget can produce the deadline. -/
def leaninDeadlineReleaseCase (executor : LeanIn.Runtime.Executor 256) : IO Bool :=
  runCase "C1-LEANIN-DEADLINE-RELEASE" fun failures => do
    let clock ← LeanIn.Runtime.HarnessClock.new
    let hooks ← LeanIn.Runtime.Hooks.new
    let capturedStop ← unsetStop
    let callerStop ← unsetStop
    let retryStop ← unsetStop
    let controls : TransportLeanin.Controls :=
      { hooks := hooks
        clock := LeanIn.Runtime.HarnessClock.clockWithWake clock
          (LeanIn.Runtime.sharedPush executor)
        stop := capturedStop }
    let gate ← TestGate.new
    let reads ← IO.mkRef (0 : Nat)
    let closes ← IO.mkRef (0 : Nat)
    let delivered ← IO.mkRef false
    let head := injectedUpgradeHead.toUTF8
    let text := serverTextFrame "after-deadline"
    let link : TransportLeanin.Link :=
      { read := fun readControls () => do
          let index ← liftInjectedIO (reads.modifyGet fun count => (count, count + 1))
          if index == 0 then
            pure (.data head)
          else do
            let entry ← liftInjectedIO readControls.clock.now
            let bound := readControls.readDeadline
            if index == 1 then
              liftInjectedIO do
                gate.signal
                let _ ← IO.wait gate.release.result?
            let now ← liftInjectedIO readControls.clock.now
            let spent :=
              match bound with
              | some limit => entry + limit.toInt.toNat * 1000000 ≤ now
              | none => false
            if index == 1 && spent then
              pure (.deadline : TransportLeanin.RawRead)
            else do
              let already ← liftInjectedIO (delivered.modifyGet fun done => (done, true))
              if already then
                pure (.eof : TransportLeanin.RawRead)
              else
                pure (.data text)
        write := fun _ _ => pure ()
        close := fun () => do
          let _ ← liftInjectedIO (closes.modify fun count => count + 1)
          pure none }
    withDirectLoop failures "C1-LEANIN-DEADLINE-RELEASE the direct receive call returns a result" fun lp directFailure => do
      let driver ← IO.asTask do
        try
          let _ ← IO.wait gate.entered.result?
          advanceInjectedClock clock 250000000
        finally
          gate.releaseGate
      let guard ← stdDelayTask 1500 do
        gate.signal
        gate.releaseGate
      let result? : TwoReceiveResult ←
        try
          match ← buildInjectedClient lp executor controls link with
          | .error message => pure (.error message)
          | .ok client => do
              let first ← LeanIn.Runtime.runOn lp executor
                (WebSocketLeanin.receiveWith? client
                  { stop := callerStop, readDeadline := some (Std.Time.Millisecond.Offset.ofNat 100) })
              let second ← LeanIn.Runtime.runOn lp executor
                (WebSocketLeanin.receiveWith? client { stop := retryStop })
              pure (.ok (first, second))
        catch error => do
          directFailure.set (some error)
          pure (.error s!"the direct receive call threw: {error}")
      let driverOk ←
        match ← IO.wait driver with
        | .ok () => pure true
        | .error error => do
            failures.that "C1-LEANIN-DEADLINE-RELEASE the clock advance completes"
              (toString error) false
      let guardOk ←
        match ← IO.wait guard with
        | .ok () => pure true
        | .error error => do
            failures.that "C1-LEANIN-DEADLINE-RELEASE the cleanup bound is joined"
              (toString error) false
      let parkedOk ← failures.that
        "C1-LEANIN-DEADLINE-RELEASE the bounded receive is parked on its carrier read"
        "the injected read was not entered before the cleanup bound"
        (← gate.enteredOnce.get)
      let resultRecorded ← failures.true
        "C1-LEANIN-DEADLINE-RELEASE the case completes with both receive outcomes"
        (match result? with
         | .ok _ => true
         | .error _ => false)
      let outcomeOk ←
        match result? with
        | .error message => do
            failures.that "C1-LEANIN-DEADLINE-RELEASE the injected client is built" message false
        | .ok (first, second) => do
            let firstOk ←
              match first with
              | .error error =>
                  failures.that
                    "C1-LEANIN-DEADLINE-RELEASE the expired receive is the typed transport deadline"
                    s!"got {describeReceiveOutcome first}"
                    (error.isDeadlineExpired && error.isTransport)
              | .ok _ =>
                  failures.that
                    "C1-LEANIN-DEADLINE-RELEASE the expired receive is the typed transport deadline"
                    s!"got {describeReceiveOutcome first}" false
            let secondOk ←
              match second with
              | .ok (some (.text value)) =>
                  failures.that
                    "C1-LEANIN-DEADLINE-RELEASE the later receive is admitted and consumes the queued text"
                    s!"got {describeReceiveOutcome second}"
                    (value == "after-deadline")
              | _ =>
                  failures.that
                    "C1-LEANIN-DEADLINE-RELEASE the later receive is admitted and consumes the queued text"
                    s!"got {describeReceiveOutcome second}" false
            pure (firstOk && secondOk)
      let openOk ← failures.eq
        "C1-LEANIN-DEADLINE-RELEASE the carrier is not closed before cleanup" 0 (← closes.get)
      pure (resultRecorded && parkedOk && outcomeOk && openOk && guardOk && driverOk)

/-- `C1-LEANIN-PING-BUDGET`: a server ping answered during a bounded receive consumes that same
receive's budget, so the receive ends as the typed transport deadline rather than delivering the
next text frame.

The injected carrier answers the upgrade with its head only, serves an unmasked ping on the next
read, and holds the client's pong write at a gate. The case advances the injected clock past the
receive's 100 ms budget while the pong is held, then releases it; a fresh budget for the next read
would deliver the scripted text instead. -/
def leaninPingBudgetCase (executor : LeanIn.Runtime.Executor 256) : IO Bool :=
  runCase "C1-LEANIN-PING-BUDGET" fun failures => do
    let clock ← LeanIn.Runtime.HarnessClock.new
    let hooks ← LeanIn.Runtime.Hooks.new
    let capturedStop ← unsetStop
    let callerStop ← unsetStop
    let controls : TransportLeanin.Controls :=
      { hooks := hooks
        clock := LeanIn.Runtime.HarnessClock.clockWithWake clock
          (LeanIn.Runtime.sharedPush executor)
        stop := capturedStop }
    let gate ← TestGate.new
    let reads ← IO.mkRef (0 : Nat)
    let closes ← IO.mkRef (0 : Nat)
    let pong ← IO.mkRef (none : Option ByteArray)
    let head := injectedUpgradeHead.toUTF8
    let text := serverTextFrame "after-ping"
    let link : TransportLeanin.Link :=
      { read := fun _ () => do
          let index ← liftInjectedIO (reads.modifyGet fun count => (count, count + 1))
          match index with
          | 0 => pure (.data head)
          | 1 => pure (.data serverPingFrame)
          | _ => pure (.data text)
        write := fun _ bytes => do
            let isPong := bytes.size > 0 && bytes.get! 0 == (0x8A : UInt8)
            if isPong then
              liftInjectedIO do
                pong.set (some bytes)
                gate.signal
                let _ ← IO.wait gate.release.result?
            else
              pure ()
        close := fun () => do
          let _ ← liftInjectedIO (closes.modify fun count => count + 1)
          pure none }
    withDirectLoop failures "C1-LEANIN-PING-BUDGET the direct receive call returns a result" fun lp directFailure => do
      let pongAtGate ← IO.mkRef (none : Option ByteArray)
      let driver ← IO.asTask do
        try
          let _ ← IO.wait gate.entered.result?
          pongAtGate.set (← pong.get)
          advanceInjectedClock clock 250000000
        finally
          gate.releaseGate
      let guard ← stdDelayTask 1500 do
        gate.signal
        gate.releaseGate
      let result? : SingleReceiveResult ←
        try
          match ← buildInjectedClient lp executor controls link with
          | .error message => pure (.error message)
          | .ok client =>
              pure (.ok (← LeanIn.Runtime.runOn lp executor
                (WebSocketLeanin.receiveWith? client
                  { stop := callerStop, readDeadline := some (Std.Time.Millisecond.Offset.ofNat 100) })))
        catch error => do
          directFailure.set (some error)
          pure (.error s!"the direct receive call threw: {error}")
      let driverOk ←
        match ← IO.wait driver with
        | .ok () => pure true
        | .error error => do
            failures.that "C1-LEANIN-PING-BUDGET the pong probe and clock advance complete"
              (toString error) false
      let guardOk ←
        match ← IO.wait guard with
        | .ok () => pure true
        | .error error => do
            failures.that "C1-LEANIN-PING-BUDGET the cleanup bound is joined"
              (toString error) false
      let pongOk ←
        match ← pongAtGate.get with
        | some bytes =>
            failures.that
              "C1-LEANIN-PING-BUDGET the answered ping is a pong frame"
              s!"the client wrote {describeBytes bytes}"
              (bytes.size > 0 && bytes.get! 0 == (0x8A : UInt8))
        | none =>
            failures.that
              "C1-LEANIN-PING-BUDGET the answered ping is a pong frame"
              "the client wrote no pong before the cleanup bound" false
      let resultRecorded ← failures.true
        "C1-LEANIN-PING-BUDGET the case completes with a receive outcome"
        (match result? with
         | .ok _ => true
         | .error _ => false)
      let outcomeOk ←
        match result? with
        | .error message => do
            failures.that "C1-LEANIN-PING-BUDGET the injected client is built" message false
        | .ok result =>
            match result with
            | .error error =>
                failures.that
                  "C1-LEANIN-PING-BUDGET the ping-answered receive is the typed deadline, not the next text"
                  s!"got {describeReceiveOutcome result}"
                  (error.isDeadlineExpired && error.isTransport)
            | .ok _ =>
                failures.that
                  "C1-LEANIN-PING-BUDGET the ping-answered receive is the typed deadline, not the next text"
                  s!"got {describeReceiveOutcome result}" false
      let openOk ← failures.eq
        "C1-LEANIN-PING-BUDGET the carrier is not closed before cleanup" 0 (← closes.get)
      pure (resultRecorded && pongOk && outcomeOk && openOk && guardOk && driverOk)

/-- `C1-LEANIN-PREFETCHED-PING-BUDGET`: a ping already prefetched by the upgrade response is
answered from the receive's budget measured at call entry, so the receive ends as the typed
transport deadline rather than delivering the text that follows the ping.

The upgrade response carries the ping in its prefetched suffix, so no payload read precedes it.
The client's pong write is held at the gate while the case advances the injected clock past the
100 ms budget; a budget started only at the first payload read could not have expired yet. -/
def leaninPrefetchedPingBudgetCase (executor : LeanIn.Runtime.Executor 256) : IO Bool :=
  runCase "C1-LEANIN-PREFETCHED-PING-BUDGET" fun failures => do
    let clock ← LeanIn.Runtime.HarnessClock.new
    let hooks ← LeanIn.Runtime.Hooks.new
    let capturedStop ← unsetStop
    let callerStop ← unsetStop
    let controls : TransportLeanin.Controls :=
      { hooks := hooks
        clock := LeanIn.Runtime.HarnessClock.clockWithWake clock
          (LeanIn.Runtime.sharedPush executor)
        stop := capturedStop }
    let gate ← TestGate.new
    let reads ← IO.mkRef (0 : Nat)
    let closes ← IO.mkRef (0 : Nat)
    let pong ← IO.mkRef (none : Option ByteArray)
    let head := injectedUpgradeHead.toUTF8
    let response := head ++ serverPingFrame
    let text := serverTextFrame "after-prefetched-ping"
    let link : TransportLeanin.Link :=
      { read := fun _ () => do
          let index ← liftInjectedIO (reads.modifyGet fun count => (count, count + 1))
          if index == 0 then
            pure (.data response)
          else
            pure (.data text)
        write := fun _ bytes => do
            let isPong := bytes.size > 0 && bytes.get! 0 == (0x8A : UInt8)
            if isPong then
              liftInjectedIO do
                pong.set (some bytes)
                gate.signal
                let _ ← IO.wait gate.release.result?
            else
              pure ()
        close := fun () => do
          let _ ← liftInjectedIO (closes.modify fun count => count + 1)
          pure none }
    withDirectLoop failures "C1-LEANIN-PREFETCHED-PING-BUDGET the direct receive call returns a result" fun lp directFailure => do
      let pongAtGate ← IO.mkRef (none : Option ByteArray)
      let driver ← IO.asTask do
        try
          let _ ← IO.wait gate.entered.result?
          pongAtGate.set (← pong.get)
          advanceInjectedClock clock 250000000
        finally
          gate.releaseGate
      let guard ← stdDelayTask 1500 do
        gate.signal
        gate.releaseGate
      let result? : SingleReceiveResult ←
        try
          match ← buildInjectedClient lp executor controls link with
          | .error message => pure (.error message)
          | .ok client =>
              pure (.ok (← LeanIn.Runtime.runOn lp executor
                (WebSocketLeanin.receiveWith? client
                  { stop := callerStop, readDeadline := some (Std.Time.Millisecond.Offset.ofNat 100) })))
        catch error => do
          directFailure.set (some error)
          pure (.error s!"the direct receive call threw: {error}")
      let driverOk ←
        match ← IO.wait driver with
        | .ok () => pure true
        | .error error => do
            failures.that
              "C1-LEANIN-PREFETCHED-PING-BUDGET the pong probe and clock advance complete"
              (toString error) false
      let guardOk ←
        match ← IO.wait guard with
        | .ok () => pure true
        | .error error => do
            failures.that "C1-LEANIN-PREFETCHED-PING-BUDGET the cleanup bound is joined"
              (toString error) false
      let pongOk ←
        match ← pongAtGate.get with
        | some bytes =>
            failures.that
              "C1-LEANIN-PREFETCHED-PING-BUDGET the answered prefetched ping is a pong frame"
              s!"the client wrote {describeBytes bytes}"
              (bytes.size > 0 && bytes.get! 0 == (0x8A : UInt8))
        | none =>
            failures.that
              "C1-LEANIN-PREFETCHED-PING-BUDGET the answered prefetched ping is a pong frame"
              "the client wrote no pong before the cleanup bound" false
      let resultRecorded ← failures.true
        "C1-LEANIN-PREFETCHED-PING-BUDGET the case completes with a receive outcome"
        (match result? with
         | .ok _ => true
         | .error _ => false)
      let outcomeOk ←
        match result? with
        | .error message => do
            failures.that "C1-LEANIN-PREFETCHED-PING-BUDGET the injected client is built"
              message false
        | .ok result =>
            match result with
            | .error error =>
                failures.that
                  "C1-LEANIN-PREFETCHED-PING-BUDGET the prefetched-ping receive is the typed deadline, not the next text"
                  s!"got {describeReceiveOutcome result}"
                  (error.isDeadlineExpired && error.isTransport)
            | .ok _ =>
                failures.that
                  "C1-LEANIN-PREFETCHED-PING-BUDGET the prefetched-ping receive is the typed deadline, not the next text"
                  s!"got {describeReceiveOutcome result}" false
      let openOk ← failures.eq
        "C1-LEANIN-PREFETCHED-PING-BUDGET the carrier is not closed before cleanup"
        0 (← closes.get)
      pure (resultRecorded && pongOk && outcomeOk && openOk && guardOk && driverOk)

/-! ## The client-initiated close case -/

/-- The public client's close on a live upgraded carrier. The peer records the masked close, keeps
its own close withheld, and the case observes that the close is still pending: the peer's ping
probe is answered while the carrier stays open. Once released, the peer answers and observes the
carrier end, and only then does `close` return. -/
def closeCase (executor : LeanIn.Runtime.Executor 256) : IO Bool :=
  runCase "websocket-close" fun failures => do
    let handshakeOk ← withPeer "close-barrier" fun peer => do
      let completed ← IO.mkRef (none : Option (Except WebSocketLeanin.Error Unit))
      let lines ← IO.mkRef (#[] : Array String)
      let pendingAtWithhold ← IO.mkRef false
      let observer ← IO.asTask do
        try
          let push : String → IO Unit := fun line =>
            lines.modify fun seen => seen.push line
          push (← peer.nextLine)
          push (← peer.nextLine)
          push (← peer.nextLine)
          push (← peer.nextLine)
          push (← peer.nextLine)
          pendingAtWithhold.set (← completed.get).isNone
        finally
          peer.release
      let worker ← IO.asTask (do
        let outcome ←
          try
            LeanIn.Runtime.withCarrierLoop fun lp => do
              let hooks ← LeanIn.Runtime.Hooks.new
              let clock := LeanIn.Runtime.Clock.live hooks
              let controls ← TransportLeanin.Controls.withoutStop hooks clock
              let result : Except WebSocketLeanin.Error Unit ←
                try
                  LeanIn.Runtime.runOn lp executor (show WebSocketLeanin.EA Unit from do
                    let client ← WebSocketLeanin.connect {}
                      s!"ws://127.0.0.1:{peer.port}/close-barrier" controls
                    WebSocketLeanin.close client)
                catch error => pure (.error (.protocol s!"the close worker threw: {error}"))
              completed.set (some result)
              pure result
          catch error => do
            let result : Except WebSocketLeanin.Error Unit :=
              .error (.protocol s!"the close worker threw: {error}")
            completed.set (some result)
            pure result
        pure outcome) _root_.Task.Priority.dedicated
      let observerOk ←
        match ← IO.wait observer with
        | .ok () => pure true
        | .error error => do
            failures.that "W4-11: the close observer completes" (toString error) false
      let _ ← IO.wait worker
      let seen ← lines.get
      let headLine := seen.getD 0 ""
      let headOk ← failures.that "W4-11: the client opens a websocket upgrade"
        s!"the peer printed {reprStr headLine} instead of a request head"
        (headLine.startsWith "HEAD ")
      let upgraded := seen.getD 1 ""
      let upgradedOk ← failures.eq "W4-11: the upgrade completes" "UPGRADED" upgraded
      let closeLine := seen.getD 2 ""
      let closeOk ← failures.that
        "W4-11: the client sends a masked close with code 1000"
        s!"the peer printed {reprStr closeLine} instead of the masked close"
        (closeLine == "CLOSE 2 1000")
      let withholding := seen.getD 3 ""
      let withholdingOk ← failures.eq
        "W4-11: the peer records the close before it answers" "WITHHOLDING" withholding
      let held := seen.getD 4 ""
      let pending := ← pendingAtWithhold.get
      let heldOk ← failures.that
        "W4-11: close remains pending while the peer withholds its close"
        (if held != "PONG" then
           s!"the peer observed `{held}` before it sent its close"
         else
           "the close returned before the peer's close frame")
        (held == "PONG" && pending)
      let outcomeOk ←
        match ← completed.get with
        | none => do
            failures.that
              "W4-11: the close completes after the peer's close"
              "the close did not return" false
        | some (.ok ()) => pure true
        | some (.error error) => do
            failures.that
              "W4-11: the close completes after the peer's close"
              (WebSocketLeanin.Error.toString error) false
      let closedLine ← peer.nextLine
      let closedOk ← failures.eq
        "W4-11: the peer observes the carrier close after its own close" "CLOSED" closedLine
      pure (headOk && upgradedOk && closeOk && withholdingOk && heldOk && outcomeOk
        && closedOk && observerOk)
    let busyOk ← stdBusyNoConversionCase
    let closedSendOk ← stdClosedNoConversionCase
    let stopRetryOk ← leaninStopRetryCase executor
    let deadlineReleaseOk ← leaninDeadlineReleaseCase executor
    let pingBudgetOk ← leaninPingBudgetCase executor
    let prefetchedPingBudgetOk ← leaninPrefetchedPingBudgetCase executor
    pure (handshakeOk && busyOk && closedSendOk && stopRetryOk && deadlineReleaseOk
      && pingBudgetOk && prefetchedPingBudgetOk)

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
    withPeer "http-keepalive" fun peer =>
      LeanIn.Runtime.withCarrierLoop fun lp => do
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
        match ← LeanIn.Runtime.runOn lp executor
            (TransportLeanin.connect ({} : TransportLeanin.Config) request controls) with
        | .error error => do
            failures.that
              "W4-04: the leanin carrier opens for an Upgrade request"
              (TransportLeanin.Error.toString error) false
        | .ok connection => do
            match ← LeanIn.Runtime.runOn lp executor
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
                  match ← LeanIn.Runtime.runOn lp executor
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
                let reusable? ← LeanIn.Runtime.runOn lp executor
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
                let closed? ← LeanIn.Runtime.runOn lp executor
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

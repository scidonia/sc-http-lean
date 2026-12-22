/-
  C3: close while a receive is parked is refused `.busy`; stopping the receive ends it as the
  typed cancellation with no byte consumed; the pending frame remains deliverable; a recorded
  deferred pong is written before the local close frame; and the close handshake completes with
  the peer close info, one empty echo, and one release.

  Actor: the `websocket-leanin` check, as a caller of the public `Client.receiveWith?`,
  `Client.receive?`, `Client.close`, and state predicates in `check/CloseWhileReadContract.lean`,
  over a client built through the public test seam
  `WebSocketLeanin.InternalTesting.clientFromTakeover` with a scripted stop-aware
  `TransportLeanin.Link` and a `HarnessClock`.

  Boundary: the public Client receive/close surface and the carrier write log and close count;
  the stop token is supplied through `ReceiveControls`.

  Given: a scripted in-memory carrier in the package's `failingLink` idiom whose read closure
  answers the fixed `101` head (with prefetched frames in Scenario B), whose first post-handoff
  read parks and either awaits the caller's `controls.stop.cell` (returning `.stopped` without
  consuming the queued pending frame) or awaits a release cell (returning the released bytes),
  whose later reads serve the queued pending frames in order, whose write closure appends every
  written `ByteArray` to a log, and whose close closure counts releases. The harness clock is at a
  fixed virtual instant; stop tokens are fresh `LeanIn.Task.Cancel`/`Join` values; no socket, peer
  process, wall-clock sleep, or timer is used.

  When:
    * Scenario A: a stop-token-unset `receiveWith?` parks on the carrier read; `close` is called
      while it is parked; the stop is set and the receive awaited; a later `receive?` consumes the
      pending text frame; then `close` runs with a peer close answer queued; then `close` runs a
      second time.
    * Scenario B: a zero-budget `receiveWith?` on a prefetched ping `"probe"` throws the typed
      deadline and records the deferred pong; then `close` runs directly with a peer close answer
      queued on the next link read (no intervening receive); then `close` runs a second time.
    * Scenario C: a parked `receive?` receives a released peer close frame; then `close` runs a
      second time.

  Then:
    * A: the close while parked is exactly `Error.busy` with an empty write log, no release, and
      `localClose?`/`ended?`/`closed?`/`peerClosed?` all false; the stop ends the receive as
      exactly `.transport (.protocolFailed .cancelled)` with no byte consumed; the later
      `receive?` delivers exactly `.text "pending-after-stop"`; close succeeds, writes exactly
      one close frame, releases once, reports exact `peerCloseInfo` 1001/`peer-bye`, and sets
      `ended?`/`closed?`/`peerClosed?`; a second close succeeds with no extra write or release.
    * B: the zero-budget receive is the exact typed deadline with the write log still empty;
      close succeeds with the write log exactly `[pong("probe"), close(1000 "")]`, each entry one
      complete client frame, releases once, reports exact `peerCloseInfo` 1001/`peer-bye`, sets
      `ended?`/`closed?`/`peerClosed?`, and a second close succeeds with no extra write or release.
    * C: the parked receive returns the peer close message, writes exactly one empty close echo,
      reports exact `peerCloseInfo` 1008/`policy-close`, sets `ended?`/`closed?`/`peerClosed?`
      with `localClose?` false, releases once, and a later close succeeds with no second echo,
      write, or release.
    * Every logged entry across every scenario decodes via `Http.WebSocket.decodeClient` as
      exactly one complete client frame with no trailing bytes.

  Why: a parked receive refuses close without mutation, stop-then-close consumes no pending frame,
  and a deferred pong must be written before the local close frame rather than lost at close.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/CloseWhileReadContract.lean

  The plain `lake env lean --run` shape fails before the check starts for this package with the
  missing native implementation of `LeanIn.Runtime.AtomicUInt64.new`; the loader flag above
  supplies the already-built LeanIn library the interpreter needs.
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex

open WebSocketLeanin

namespace CloseWhileReadContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def runTransportEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : TransportLeanin.EA α) : IO (Except TransportLeanin.Error α) :=
  LeanIn.Runtime.runOn lp e program

def liftIOE {ε α : Type} (action : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def ioEA {α : Type} (action : IO α) : EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def awaitJoin {ε α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync
    ⟨fun k ctx =>
      (LeanIn.Task.Async.await (⟨cell, ctx.cancel⟩ : LeanIn.Task.Task α)).step k ctx⟩

def resolveJoin {ε α : Type} (cell : LeanIn.Task.Join α) (value : α) :
    LeanIn.Task.EAsync ε Unit := do
  let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
    LeanIn.Task.EAsync ε (LeanIn.Task.Item → BaseIO Unit))
  liftIOE (ε := ε) (LeanIn.Task.Join.resolveFirst cell push value)

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

def checkEqNat (label : String) (expected actual : Nat) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {expected}, got {actual}"
    pure false

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

def utf8 (text : String) : ByteArray := text.toUTF8

def capture {α : Type} (action : EA α) : EA (Except Error α) := do
  try
    let value ← action
    pure (.ok value)
  catch error => pure (.error error)

def readBoolEA (action : BaseIO Bool) : EA Bool := ioEA (BaseIO.toIO action)

def readNatEA (ref : IO.Ref Nat) : EA Nat := ioEA ref.get

def readLogEA (log : IO.Ref (List ByteArray)) : EA (List ByteArray) := ioEA log.get

/-! ## Expected frames -/

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

def clientCloseFrame : Except String Http.WebSocket.Frame :=
  match Http.WebSocket.closeFrame (some 1000) "" with
  | .ok frame => .ok frame
  | .error error => .error (reprStr error)

def serverCloseFrame (code : Nat) (reason : String) : Except String Http.WebSocket.Frame :=
  match Http.WebSocket.closeFrame (some code) reason with
  | .ok frame => .ok frame
  | .error error => .error (reprStr error)

def peerCloseBytes (code : Nat) (reason : String) : Except String ByteArray := do
  let frame ← serverCloseFrame code reason
  serverFrame frame

def textFrameBytes (value : String) : Except String ByteArray :=
  serverFrame { fin := true, opcode := .text, payload := utf8 value }

def pingFrameBytes (payload : ByteArray) : Except String ByteArray :=
  serverFrame { fin := true, opcode := .ping, payload := payload }

def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

/-! ## Scripted stop-aware carrier -/

inductive ParkMode where
  | onStop
  | onRelease
  | immediate

structure Gate where
  /-- How the first post-handoff read parks. -/
  mode : ParkMode
  /-- Resolved from inside the parked carrier read once the receive read is in flight. -/
  entered : LeanIn.Task.Join Unit
  /-- Completed by Scenario C with the released peer close bytes. -/
  release : LeanIn.Task.Join (Option ByteArray)
  /-- Frames the carrier still owes, in order. A stopped read consumes none. -/
  pending : IO.Ref (List ByteArray)
  /-- Every frame the client writes over the taken-over carrier, in order. -/
  log : IO.Ref (List ByteArray)
  /-- The carrier's total read count: the handshake read plus post-handoff reads. -/
  reads : IO.Ref Nat
  /-- How many times the carrier was released. -/
  closes : IO.Ref Nat

def newGate (mode : ParkMode) (pending : List ByteArray) : IO Gate := do
  let entered ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let release ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Option ByteArray)))
  let pendingRef ← IO.mkRef pending
  let log ← IO.mkRef ([] : List ByteArray)
  let reads ← IO.mkRef (0 : Nat)
  let closes ← IO.mkRef (0 : Nat)
  pure { mode, entered, release, pending := pendingRef, log, reads, closes }

def deliverPending (gate : Gate) : TransportLeanin.EA TransportLeanin.RawRead := do
  let queue ← liftIOE (ε := TransportLeanin.Error) gate.pending.get
  match queue with
  | [] => pure .eof
  | bytes :: rest => do
      liftIOE (ε := TransportLeanin.Error) (gate.pending.set rest)
      pure (.data bytes)

/-- A scripted carrier `Link`: its handshake read answers the fixed `101` head plus any prefetched
bytes; its first post-handoff read parks and either awaits the caller's stop cell (returning a
stopped read without consuming pending bytes) or awaits the release cell; later reads deliver the
remaining pending frames in order. Every write appends to the log and succeeds; close counts its
calls and succeeds. -/
def gatedLink (gate : Gate) (response : ByteArray) : TransportLeanin.Link :=
  { read := fun controls () => do
      let n ← liftIOE (ε := TransportLeanin.Error)
        (gate.reads.modifyGet fun n => (n, n + 1))
      if n == 0 then
        pure (.data response)
      else if n == 1 then
        match gate.mode with
        | .onStop => do
            let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
              LeanIn.Task.EAsync TransportLeanin.Error
                (LeanIn.Task.Item → BaseIO Unit))
            liftIOE (ε := TransportLeanin.Error)
              (LeanIn.Task.Join.resolveFirst gate.entered push ())
            let _ ← awaitJoin (ε := TransportLeanin.Error) controls.stop.cell
            pure (.stopped : TransportLeanin.RawRead)
        | .onRelease => do
            let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
              LeanIn.Task.EAsync TransportLeanin.Error
                (LeanIn.Task.Item → BaseIO Unit))
            liftIOE (ε := TransportLeanin.Error)
              (LeanIn.Task.Join.resolveFirst gate.entered push ())
            let released ← awaitJoin (ε := TransportLeanin.Error) gate.release
            match released with
            | some bytes => pure (.data bytes : TransportLeanin.RawRead)
            | none => pure (.eof : TransportLeanin.RawRead)
        | .immediate => deliverPending gate
      else
        deliverPending gate
    write := fun _ bytes => do
      liftIOE (ε := TransportLeanin.Error)
        (gate.log.modify fun entries => entries ++ [bytes])
      pure ()
    close := fun () => do
      let _ ← liftIOE (ε := TransportLeanin.Error)
        (gate.closes.modifyGet fun n => (n + 1, n + 1))
      pure none }

/-- Build a `Connection` over the gated link, start the exchange to its `101`, and take over the
carrier under a harness clock at a fixed virtual instant. The handshake request write is not a
frame, so the log is cleared once the carrier is taken over. -/
def startGatedTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (gate : Gate) (response : ByteArray) :
    IO (Except String TransportLeanin.Takeover) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/close-while-read" }
  match upgradeRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let link := gatedLink gate response
      let hooks ← LeanIn.Runtime.Hooks.new
      let hc ← LeanIn.Runtime.HarnessClock.new
      let clock := LeanIn.Runtime.HarnessClock.clock hc
      let controls ← TransportLeanin.Controls.withoutStop hooks clock
      match ← runTransportEA lp e
          (TransportLeanin.InternalTesting.connectionWithLink
            ({} : TransportLeanin.Config) request link) with
      | .error error => pure (.error (toString error))
      | .ok connection =>
          match ← runTransportEA lp e
              (TransportLeanin.Connection.start connection request controls .keepAlive) with
          | .error error => pure (.error (toString error))
          | .ok (.error error) => pure (.error (reprStr error))
          | .ok (.ok stream) =>
              match ← runTransportEA lp e (TransportLeanin.Stream.takeover? stream) with
              | .error error => pure (.error (toString error))
              | .ok none => pure (.error "the 101 response did not hand over its carrier")
              | .ok (some takeover) => do
                  gate.log.set []
                  pure (.ok takeover)

def makeClient (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (gate : Gate)
    (response : ByteArray) : IO (Except String Client) := do
  match ← startGatedTakeover lp e gate response with
  | .error message => pure (.error message)
  | .ok takeover =>
      match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
      | .error error => pure (.error (reprStr error))
      | .ok client => pure (.ok client)

def freshStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure ⟨cell, token⟩

def fireStop (stop : LeanIn.Task.Task Unit) : EA Unit := do
  ioEA (BaseIO.toIO (LeanIn.Task.Cancel.set stop.token))
  resolveJoin (ε := Error) stop.cell ()

/-! ## Write-log and outcome observation -/

def decodeLoggedFrames (entries : List ByteArray) :
    Except String (List Http.WebSocket.Frame) := do
  let mut frames : List Http.WebSocket.Frame := []
  for entry in entries do
    match Http.WebSocket.decodeClient entry with
    | .ok (.complete frame rest) =>
        if !rest.isEmpty then
          throw "a client write carried bytes after its frame"
        frames := frames ++ [frame]
    | .ok .incomplete =>
        throw "a client write was an incomplete frame"
    | .error error =>
        throw s!"a client write did not decode as a client frame: {reprStr error}"
  pure frames

def describeFrame (frame : Http.WebSocket.Frame) : String :=
  s!"fin={frame.fin} opcode={reprStr frame.opcode} payload={reprStr frame.payload.toList}"

def describeFrameList (frames : List Http.WebSocket.Frame) : String :=
  "[" ++ String.intercalate ", " (frames.map describeFrame) ++ "]"

def checkFrameList (label : String) (expected : List Http.WebSocket.Frame)
    (entries : List ByteArray) : IO Bool := do
  match decodeLoggedFrames entries with
  | .error message => do
      reportFailure s!"{label}: every logged entry decodes as exactly one complete client frame"
        message
      pure false
  | .ok frames =>
      if frames == expected then do
        IO.println s!"PASS {label}: the write log is exactly the expected frames"
        pure true
      else do
        reportFailure s!"{label}: the write log is exactly the expected frames"
          s!"expected {describeFrameList expected}, got {describeFrameList frames}"
        pure false

def describeUnitOutcome : Except Error Unit → String
  | .ok () => ".ok ()"
  | .error error => s!"error {reprStr error}"

def checkOk (label : String) (outcome : Except Error Unit) : IO Bool :=
  match outcome with
  | .ok () => do
      IO.println s!"PASS {label}"
      pure true
  | .error error => do
      reportFailure label s!"expected .ok (), got error {reprStr error}"
      pure false

def checkBusy (label : String) (outcome : Except Error Unit) : IO Bool :=
  match outcome with
  | .error .busy => do
      IO.println s!"PASS {label}"
      pure true
  | other => do
      reportFailure label s!"expected exactly Error.busy, got {describeUnitOutcome other}"
      pure false

def describeOutcome : Except Error (Option Message) → String
  | .error error => s!"error {reprStr error}"
  | .ok none => "end of stream"
  | .ok (some (.text value)) => s!"text {reprStr value}"
  | .ok (some (.binary value)) => s!"binary {value.size} octets"
  | .ok (some (.close code reason)) => s!"close {reprStr code} {reprStr reason}"

def checkCancelled (label : String) (outcome : Except Error (Option Message)) : IO Bool :=
  match outcome with
  | .error (.transport (.protocolFailed .cancelled)) => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label
        s!"expected the typed transport cancellation, got {describeOutcome outcome}"
      pure false

def checkDeadline (label : String) (outcome : Except Error (Option Message)) : IO Bool :=
  match outcome with
  | .error (.transport (.protocolFailed .deadlineExpired)) => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label
        s!"expected the typed transport deadline, got {describeOutcome outcome}"
      pure false

def checkText (label : String) (expected : String)
    (outcome : Except Error (Option Message)) : IO Bool :=
  match outcome with
  | .ok (some (.text value)) =>
      if value == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label s!"expected text {reprStr expected}, got text {reprStr value}"
        pure false
  | _ => do
      reportFailure label s!"expected text {reprStr expected}, got {describeOutcome outcome}"
      pure false

def checkPeerCloseMessage (label : String) (expectedCode : Nat) (expectedReason : String)
    (outcome : Except Error (Option Message)) : IO Bool :=
  match outcome with
  | .ok (some (.close (some code) reason)) =>
      if code == expectedCode && reason == expectedReason then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected close {expectedCode} {reprStr expectedReason}, got close {code} {reprStr reason}"
        pure false
  | _ => do
      reportFailure label
        s!"expected close {expectedCode} {reprStr expectedReason}, got {describeOutcome outcome}"
      pure false

def checkPred (label : String) (expected : Bool) (action : BaseIO Bool) : IO Bool := do
  let actual ← BaseIO.toIO action
  checkEq label expected actual

def checkCloseInfo (label : String) (expectedCode : Nat) (expectedReason : String)
    (info : Option Http.WebSocket.CloseInfo) : IO Bool :=
  match info with
  | none => do
      reportFailure s!"{label}: the accessor names an observed peer close" "got none"
      pure false
  | some closeInfo => do
      IO.println s!"PASS {label}: the accessor names an observed peer close"
      let codeOk ←
        match closeInfo.code with
        | some code => checkEqNat s!"{label}: the close code is {expectedCode}" expectedCode code
        | none => do
            reportFailure s!"{label}: the close code is {expectedCode}" "got no close code"
            pure false
      let reasonOk ←
        checkEq s!"{label}: the close reason is {reprStr expectedReason}"
          expectedReason closeInfo.reason
      pure (codeOk && reasonOk)

/-! ## Scenario A: close refused while a receive is parked, stop-then-close -/

structure ScenarioAResult where
  busyClose : Except Error Unit
  localAtClose : Bool
  endedAtClose : Bool
  closedAtClose : Bool
  peerAtClose : Bool
  logAtClose : List ByteArray
  closesAtClose : Nat
  stopOutcome : Except Error (Option Message)
  logAfterStop : List ByteArray
  laterReceive : Except Error (Option Message)
  closeOutcome : Except Error Unit
  logAfterClose : List ByteArray
  closesAfterClose : Nat
  endedAfterClose : Bool
  closedAfterClose : Bool
  peerClosedAfterClose : Bool
  infoAfterClose : Option Http.WebSocket.CloseInfo
  secondClose : Except Error Unit
  logAfterSecond : List ByteArray
  closesAfterSecond : Nat

def scenarioAProgram (client : Client) (gate : Gate) (stop : LeanIn.Task.Task Unit) :
    EA ScenarioAResult := do
  let controls : ReceiveControls := { stop := stop, readDeadline := none }
  let receiveTask ← LeanIn.Task.MonadAsync.spawn (capture (receiveWith? client controls))
  awaitJoin (ε := Error) gate.entered
  let busyClose ← capture (close client)
  let localAtClose ← readBoolEA (localClose? client)
  let endedAtClose ← readBoolEA (ended? client)
  let closedAtClose ← readBoolEA (closed? client)
  let peerAtClose ← readBoolEA (peerClosed? client)
  let logAtClose ← readLogEA gate.log
  let closesAtClose ← readNatEA gate.closes
  fireStop stop
  let stopOutcome ← LeanIn.Task.Async.await receiveTask
  let logAfterStop ← readLogEA gate.log
  let laterReceive ← capture (receive? client)
  let closeOutcome ← capture (close client)
  let logAfterClose ← readLogEA gate.log
  let closesAfterClose ← readNatEA gate.closes
  let endedAfterClose ← readBoolEA (ended? client)
  let closedAfterClose ← readBoolEA (closed? client)
  let peerClosedAfterClose ← readBoolEA (peerClosed? client)
  let infoAfterClose ← ioEA (BaseIO.toIO (peerCloseInfo? client))
  let secondClose ← capture (close client)
  let logAfterSecond ← readLogEA gate.log
  let closesAfterSecond ← readNatEA gate.closes
  pure ⟨busyClose, localAtClose, endedAtClose, closedAtClose, peerAtClose, logAtClose,
    closesAtClose, stopOutcome, logAfterStop, laterReceive, closeOutcome, logAfterClose,
    closesAfterClose, endedAfterClose, closedAfterClose, peerClosedAfterClose, infoAfterClose,
    secondClose, logAfterSecond, closesAfterSecond⟩

def runScenarioA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match clientCloseFrame with
  | .error message => do
      reportFailure "scenario A: the production close frame encodes" message
      pure false
  | .ok expectedClose =>
      match peerCloseBytes 1001 "peer-bye" with
      | .error message => do
          reportFailure "scenario A: the peer close frame encodes" message
          pure false
      | .ok peerClose =>
          match textFrameBytes "pending-after-stop" with
          | .error message => do
              reportFailure "scenario A: the pending text frame encodes" message
              pure false
          | .ok pendingText => do
              let response := utf8 switchingHead
              let gate ← newGate .onStop [pendingText, peerClose]
              let stop ← freshStop
              match ← makeClient lp e gate response with
              | .error message => do
                  reportFailure "scenario A: the scripted client is built" message
                  pure false
              | .ok client => do
                  match ← runEA lp e (scenarioAProgram client gate stop) with
                  | .error error => do
                      reportFailure "scenario A: the program completes" (reprStr error)
                      pure false
                  | .ok result => do
                      let busyOk ←
                        checkBusy "A: close while a receive is parked is exactly Error.busy"
                          result.busyClose
                      let localOk ←
                        checkTrue "A: localClose? stays false at the refused close"
                          (!result.localAtClose)
                      let endedOk ←
                        checkTrue "A: ended? stays false at the refused close"
                          (!result.endedAtClose)
                      let closedOk ←
                        checkTrue "A: closed? stays false at the refused close"
                          (!result.closedAtClose)
                      let peerOk ←
                        checkTrue "A: peerClosed? stays false at the refused close"
                          (!result.peerAtClose)
                      let logAtCloseOk ←
                        checkFrameList "A: the write log at the refused close" [] result.logAtClose
                      let closesAtCloseOk ←
                        checkEqNat "A: the carrier is not released at the refused close"
                          0 result.closesAtClose
                      let stopOk ←
                        checkCancelled "A: setting stop ends the receive as the typed cancellation"
                          result.stopOutcome
                      let logAfterStopOk ←
                        checkFrameList "A: the stopped receive writes no frame" []
                          result.logAfterStop
                      let receiveOk ←
                        checkText "A: the later receive delivers the pending text"
                          "pending-after-stop" result.laterReceive
                      let closeOk ←
                        checkOk "A: close succeeds after stop-then-close" result.closeOutcome
                      let logCloseOk ←
                        checkFrameList "A: the close writes exactly one close frame"
                          [expectedClose] result.logAfterClose
                      let closesOk ←
                        checkEqNat "A: the carrier is released exactly once" 1
                          result.closesAfterClose
                      let endedAfterOk ←
                        checkTrue "A: ended? is true after close" result.endedAfterClose
                      let closedAfterOk ←
                        checkTrue "A: closed? is true after close" result.closedAfterClose
                      let peerAfterOk ←
                        checkTrue "A: peerClosed? is true after close"
                          result.peerClosedAfterClose
                      let infoOk ←
                        checkCloseInfo "A: peerCloseInfo?" 1001 "peer-bye" result.infoAfterClose
                      let secondOk ←
                        checkOk "A: a second close succeeds" result.secondClose
                      let logSecondOk ←
                        checkFrameList "A: a second close writes no frame"
                          [expectedClose] result.logAfterSecond
                      let closesSecondOk ←
                        checkEqNat "A: a second close releases no carrier again" 1
                          result.closesAfterSecond
                      pure (busyOk && localOk && endedOk && closedOk && peerOk &&
                        logAtCloseOk && closesAtCloseOk && stopOk && logAfterStopOk &&
                        receiveOk && closeOk && logCloseOk && closesOk && endedAfterOk &&
                        closedAfterOk && peerAfterOk && infoOk && secondOk && logSecondOk &&
                        closesSecondOk)

/-! ## Scenario B: deferred pong is written before the close frame -/

structure ScenarioBResult where
  zeroBudgetOutcome : Except Error (Option Message)
  logAfterZero : List ByteArray
  closeOutcome : Except Error Unit
  logAfterClose : List ByteArray
  closesAfterClose : Nat
  endedAfterClose : Bool
  closedAfterClose : Bool
  peerClosedAfterClose : Bool
  infoAfterClose : Option Http.WebSocket.CloseInfo
  secondClose : Except Error Unit
  logAfterSecond : List ByteArray
  closesAfterSecond : Nat

def scenarioBProgram (client : Client) (gate : Gate)
    (zeroStop : LeanIn.Task.Task Unit) : EA ScenarioBResult := do
  let zeroControls : ReceiveControls :=
    { stop := zeroStop, readDeadline := some (Std.Time.Millisecond.Offset.ofNat 0) }
  let zeroBudgetOutcome ← capture (receiveWith? client zeroControls)
  let logAfterZero ← readLogEA gate.log
  let closeOutcome ← capture (close client)
  let logAfterClose ← readLogEA gate.log
  let closesAfterClose ← readNatEA gate.closes
  let endedAfterClose ← readBoolEA (ended? client)
  let closedAfterClose ← readBoolEA (closed? client)
  let peerClosedAfterClose ← readBoolEA (peerClosed? client)
  let infoAfterClose ← ioEA (BaseIO.toIO (peerCloseInfo? client))
  let secondClose ← capture (close client)
  let logAfterSecond ← readLogEA gate.log
  let closesAfterSecond ← readNatEA gate.closes
  pure ⟨zeroBudgetOutcome, logAfterZero, closeOutcome, logAfterClose, closesAfterClose,
    endedAfterClose, closedAfterClose, peerClosedAfterClose, infoAfterClose, secondClose,
    logAfterSecond, closesAfterSecond⟩

def runScenarioB (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let pingPayload := utf8 "probe"
  match clientCloseFrame with
  | .error message => do
      reportFailure "scenario B: the production close frame encodes" message
      pure false
  | .ok expectedClose =>
      match pingFrameBytes pingPayload with
      | .error message => do
          reportFailure "scenario B: the ping frame encodes" message
          pure false
      | .ok pingBytes =>
          match peerCloseBytes 1001 "peer-bye" with
          | .error message => do
              reportFailure "scenario B: the peer close frame encodes" message
              pure false
          | .ok peerClose => do
              let headBytes := utf8 switchingHead
              let response := ByteArray.mk (headBytes.toList ++ pingBytes.toList).toArray
              let gate ← newGate .immediate [peerClose]
              let zeroStop ← freshStop
              match ← makeClient lp e gate response with
              | .error message => do
                  reportFailure "scenario B: the scripted client is built" message
                  pure false
              | .ok client => do
                  match ← runEA lp e (scenarioBProgram client gate zeroStop) with
                  | .error error => do
                      reportFailure "scenario B: the program completes" (reprStr error)
                      pure false
                  | .ok result => do
                      let zeroOk ←
                        checkDeadline
                          "B: a zero-budget receive on the prefetched ping is the typed deadline"
                          result.zeroBudgetOutcome
                      let logZeroOk ←
                        checkFrameList "B: the deferred pong is not written by the spent receive"
                          [] result.logAfterZero
                      let expectedPong : Http.WebSocket.Frame :=
                        { fin := true, opcode := .pong, payload := pingPayload }
                      let closeOk ←
                        checkOk "B: close succeeds with the deferred pong recorded" result.closeOutcome
                      let logCloseOk ←
                        checkFrameList "B: the write log is exactly [pong, close]"
                          [expectedPong, expectedClose] result.logAfterClose
                      let closesOk ←
                        checkEqNat "B: the carrier is released exactly once" 1
                          result.closesAfterClose
                      let endedAfterOk ←
                        checkTrue "B: ended? is true after close" result.endedAfterClose
                      let closedAfterOk ←
                        checkTrue "B: closed? is true after close" result.closedAfterClose
                      let peerAfterOk ←
                        checkTrue "B: peerClosed? is true after close"
                          result.peerClosedAfterClose
                      let infoOk ←
                        checkCloseInfo "B: peerCloseInfo?" 1001 "peer-bye" result.infoAfterClose
                      let secondOk ←
                        checkOk "B: a second close succeeds" result.secondClose
                      let logSecondOk ←
                        checkFrameList "B: a second close writes no frame"
                          [expectedPong, expectedClose] result.logAfterSecond
                      let closesSecondOk ←
                        checkEqNat "B: a second close releases no carrier again" 1
                          result.closesAfterSecond
                      pure (zeroOk && logZeroOk && closeOk && logCloseOk && closesOk &&
                        endedAfterOk && closedAfterOk && peerAfterOk && infoOk && secondOk &&
                        logSecondOk && closesSecondOk)

/-! ## Scenario C: peer-initiated close through a parked read -/

structure ScenarioCResult where
  receiveOutcome : Except Error (Option Message)
  logAfterReceive : List ByteArray
  closesAfterReceive : Nat
  localAfterReceive : Bool
  endedAfterReceive : Bool
  closedAfterReceive : Bool
  peerClosedAfterReceive : Bool
  infoAfterReceive : Option Http.WebSocket.CloseInfo
  closeOutcome : Except Error Unit
  logAfterClose : List ByteArray
  closesAfterClose : Nat

def scenarioCProgram (client : Client) (gate : Gate) (peerClose : ByteArray) :
    EA ScenarioCResult := do
  let receiveTask ← LeanIn.Task.MonadAsync.spawn (capture (receive? client))
  awaitJoin (ε := Error) gate.entered
  resolveJoin (ε := Error) gate.release (some peerClose)
  let receiveOutcome ← LeanIn.Task.Async.await receiveTask
  let logAfterReceive ← readLogEA gate.log
  let closesAfterReceive ← readNatEA gate.closes
  let localAfterReceive ← readBoolEA (localClose? client)
  let endedAfterReceive ← readBoolEA (ended? client)
  let closedAfterReceive ← readBoolEA (closed? client)
  let peerClosedAfterReceive ← readBoolEA (peerClosed? client)
  let infoAfterReceive ← ioEA (BaseIO.toIO (peerCloseInfo? client))
  let closeOutcome ← capture (close client)
  let logAfterClose ← readLogEA gate.log
  let closesAfterClose ← readNatEA gate.closes
  pure ⟨receiveOutcome, logAfterReceive, closesAfterReceive, localAfterReceive,
    endedAfterReceive, closedAfterReceive, peerClosedAfterReceive, infoAfterReceive,
    closeOutcome, logAfterClose, closesAfterClose⟩

def runScenarioC (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match peerCloseBytes 1008 "policy-close" with
  | .error message => do
      reportFailure "scenario C: the peer close frame encodes" message
      pure false
  | .ok peerClose => do
      let response := utf8 switchingHead
      let gate ← newGate .onRelease []
      match ← makeClient lp e gate response with
      | .error message => do
          reportFailure "scenario C: the scripted client is built" message
          pure false
      | .ok client => do
          match ← runEA lp e (scenarioCProgram client gate peerClose) with
          | .error error => do
              reportFailure "scenario C: the program completes" (reprStr error)
              pure false
          | .ok result => do
              let echo : Http.WebSocket.Frame :=
                { fin := true, opcode := .close, payload := ByteArray.empty }
              let receiveOk ←
                checkPeerCloseMessage "C: the parked receive delivers the peer close" 1008
                  "policy-close" result.receiveOutcome
              let logOk ←
                checkFrameList "C: the write log holds exactly one empty close echo"
                  [echo] result.logAfterReceive
              let closesOk ←
                checkEqNat "C: the carrier is released once" 1 result.closesAfterReceive
              let localOk ←
                checkTrue "C: localClose? stays false for a peer-initiated close"
                  (!result.localAfterReceive)
              let endedOk ←
                checkTrue "C: ended? is true after the peer close" result.endedAfterReceive
              let closedOk ←
                checkTrue "C: closed? is true after the peer close" result.closedAfterReceive
              let peerOk ←
                checkTrue "C: peerClosed? is true after the peer close"
                  result.peerClosedAfterReceive
              let infoOk ←
                checkCloseInfo "C: peerCloseInfo?" 1008 "policy-close"
                  result.infoAfterReceive
              let closeOk ←
                checkOk "C: a later close succeeds" result.closeOutcome
              let logAfterOk ←
                checkFrameList "C: a later close writes no second echo" [echo]
                  result.logAfterClose
              let closesAfterOk ←
                checkEqNat "C: a later close releases no carrier again" 1 result.closesAfterClose
              pure (receiveOk && logOk && closesOk && localOk && endedOk && closedOk &&
                peerOk && infoOk && closeOk && logAfterOk && closesAfterOk)

end CloseWhileReadContract

open CloseWhileReadContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let scenarioA ← LeanIn.Runtime.withCarrierLoop fun lp => runScenarioA lp executor
  let scenarioB ← LeanIn.Runtime.withCarrierLoop fun lp => runScenarioB lp executor
  let scenarioC ← LeanIn.Runtime.withCarrierLoop fun lp => runScenarioC lp executor
  LeanIn.Runtime.Io.stop
  if scenarioA && scenarioB && scenarioC then do
    IO.println "CloseWhileRead contract: all assertions passed"
    pure 0
  else do
    IO.println "CloseWhileRead contract: at least one assertion failed"
    pure 1

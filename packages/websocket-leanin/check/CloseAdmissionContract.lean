/-
  C2: carrier writes are serialized and close is fenced against an active application write and
  against later sends.

  Actor: the `websocket-leanin` check, as a caller of the public `Client.sendBinary`,
  `Client.sendText`, `Client.close`, and state predicates, over a client built through the public
  test seam `WebSocketLeanin.InternalTesting.clientFromTakeover` with a scripted gated
  `TransportLeanin.Link` and a `HarnessClock`.

  Boundary: the public Client write/close admission over the taken-over carrier, observed through
  typed results, the scripted link's write log, its release count, and the state predicates.

  Given: a scripted in-memory carrier in the package's `failingLink` idiom whose `read` closure
  serves the fixed `101` head and gates each post-handoff read on a loop-native Join, whose
  `write` closure rejects a second concurrent write with a typed `TransportLeanin.Error.sendFailed`
  and logs every successful `ByteArray`, and whose `close` closure counts its calls. The harness
  clock is fixed at a virtual instant; no socket, peer process, wall-clock sleep, or timer is used.

  When:
    * Scenario A: a `sendBinary` task parks in flight inside the carrier write; `close` is called
      while the write is parked; the write gate is then released and the send awaited; then
      `close` is called with a peer close answer available.
    * Scenario B: `close` commits and parks while awaiting the peer's close answer; `sendText` and
      `sendBinary` are called while close is parked; the peer close answer is then released; after
      close completes a further `sendBinary` and a second `close` are called.
    * Scenario C: `close` writes its close frame and parks awaiting the peer's answer; a peer ping
      frame is released while that read is parked, so the client answers with a pong; the peer
      close answer then completes the close.

  Then:
    * A: the close returns exactly `Error.busy`; the write log holds no close frame; the carrier
      was not released; `localClose?`, `ended?`, `closed?` are all false. After release the send
      returns `.ok ()`, the close succeeds with one close frame, and the carrier is released once;
      the write log decodes as exactly one binary frame with the sent payload followed by one close
      frame.
    * B: while close is parked `localClose? = true`, `ended? = false`, `closed? = false`, and the
      write log holds only the close frame; both sends return exactly `Error.busy` with the write
      log unchanged. Releasing the peer close completes close with exact `peerCloseInfo` and one
      release; a post-close send returns the existing closed error
      `Error.transport (TransportLeanin.Error.receiveFailed "the websocket client is closed")`;
      a second close succeeds with no extra write or release.
    * C: the write log decodes as exactly `[close frame, pong frame]`, each one complete client
      frame with no trailing bytes, and the pong is final `.pong` with the ping's exact payload;
      the carrier is released once.
    * Every logged entry across all three scenarios decodes with `Http.WebSocket.decodeClient` as
      exactly one complete client frame, and the scripted carrier never rejects a concurrent write.

  Why: close must not race an active application write and must fence later sends locally with the
  typed `.busy` refusal before any carrier write, while control frames share the same serialized
  write admission.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/CloseAdmissionContract.lean

  The plain `lake env lean --run` shape fails before the check starts for this package with the
  missing native implementation of `LeanIn.Runtime.AtomicUInt64.new`; the loader flag above
  supplies the already-built LeanIn library the interpreter needs.
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io

open WebSocketLeanin

namespace CloseAdmissionContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def runTransportEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : TransportLeanin.EA α) : IO (Except TransportLeanin.Error α) :=
  LeanIn.Runtime.runOn lp e program

def releaseEA {α : Type} (action : IO α) : TransportLeanin.EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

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

/-! ## Expected frames -/

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

def clientCloseFrame : Except String Http.WebSocket.Frame :=
  match Http.WebSocket.closeFrame (some 1000) "" with
  | .ok frame => .ok frame
  | .error error => .error (reprStr error)

def peerCloseBytes (code : Nat) (reason : String) : Except String ByteArray := do
  let frame ←
    match Http.WebSocket.closeFrame (some code) reason with
    | .ok frame => pure frame
    | .error error => throw (reprStr error)
  serverFrame frame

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

/-! ## Scripted gated carrier -/

structure ReadGate where
  entered : LeanIn.Task.Join Unit
  release : LeanIn.Task.Join (Option ByteArray)

structure Gate where
  writeEntered : LeanIn.Task.Join Unit
  writeRelease : LeanIn.Task.Join Unit
  /-- Whether the first post-handoff carrier write parks on the write gate. -/
  gateFirstWrite : Bool
  postReads : List ReadGate
  log : IO.Ref (List ByteArray)
  closes : IO.Ref Nat
  reads : IO.Ref Nat
  writes : IO.Ref Nat
  inFlight : IO.Ref Bool
  overlaps : IO.Ref Nat
  /-- Whether the carrier has been taken over and post-handoff gating is armed. -/
  armed : IO.Ref Bool

def newReadGate : IO ReadGate := do
  let entered ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let release ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Option ByteArray)))
  pure { entered, release }

partial def makeReadGates : Nat → IO (List ReadGate)
  | 0 => pure []
  | count + 1 => do
      let gate ← newReadGate
      let rest ← makeReadGates count
      pure (gate :: rest)

def newGate (gateFirstWrite : Bool) (readCount : Nat) : IO Gate := do
  let writeEntered ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let writeRelease ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let postReads ← makeReadGates readCount
  let log ← IO.mkRef ([] : List ByteArray)
  let closes ← IO.mkRef (0 : Nat)
  let reads ← IO.mkRef (0 : Nat)
  let writes ← IO.mkRef (0 : Nat)
  let inFlight ← IO.mkRef (false : Bool)
  let overlaps ← IO.mkRef (0 : Nat)
  let armed ← IO.mkRef (false : Bool)
  pure ⟨writeEntered, writeRelease, gateFirstWrite, postReads, log, closes, reads, writes,
    inFlight, overlaps, armed⟩

/-- The scripted carrier: the handshake read answers the fixed `101` head; every post-handoff read
parks on its `ReadGate`, signals `entered` from inside the read, and returns the released bytes or
a clean end. A write first checks for an overlapping write and rejects it with a typed transport
failure; otherwise it optionally parks on the first post-handoff write gate, appends the buffer to
the log, and clears the in-flight marker. Close counts its calls and succeeds. -/
def gatedLink (gate : Gate) (response : ByteArray) : TransportLeanin.Link :=
  { read := fun _ () => do
      let n ← releaseEA (gate.reads.modifyGet fun n => (n, n + 1))
      if n == 0 then
        pure (.data response)
      else
        match gate.postReads[n - 1]? with
        | some readGate => do
            let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
              LeanIn.Task.EAsync TransportLeanin.Error (LeanIn.Task.Item → BaseIO Unit))
            releaseEA (LeanIn.Task.Join.resolveFirst readGate.entered push ())
            let released ← awaitJoin (ε := TransportLeanin.Error) readGate.release
            pure (match released with
              | some bytes => (.data bytes : TransportLeanin.RawRead)
              | none => (.eof : TransportLeanin.RawRead))
        | none => pure (.eof : TransportLeanin.RawRead)
    write := fun _ bytes => do
      let overlapped ← releaseEA (gate.inFlight.modifyGet fun busy => (busy, true))
      if overlapped then do
        let _ ← releaseEA (gate.overlaps.modify fun n => n + 1)
        throw (.sendFailed "concurrent carrier write")
      else do
        let n ← releaseEA (gate.writes.modifyGet fun n => (n, n + 1))
        let armed ← releaseEA gate.armed.get
        if armed && gate.gateFirstWrite && n == 0 then do
          let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
            LeanIn.Task.EAsync TransportLeanin.Error (LeanIn.Task.Item → BaseIO Unit))
          releaseEA (LeanIn.Task.Join.resolveFirst gate.writeEntered push ())
          let _ ← awaitJoin (ε := TransportLeanin.Error) gate.writeRelease
          pure ()
        else pure ()
        releaseEA (gate.log.modify fun entries => entries ++ [bytes])
        releaseEA (gate.inFlight.set false)
        pure ()
    close := fun () => do
      let _ ← releaseEA (gate.closes.modifyGet fun n => (n + 1, n + 1))
      pure none }

/-- Build a `Connection` over the gated link, start the exchange to its `101`, and take over the
carrier under a harness clock at a fixed virtual instant. The handshake request write is not a
frame, so the write log and write counter are reset once the carrier is taken over. -/
def startGatedTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (gate : Gate) : IO (Except String TransportLeanin.Takeover) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/close-admission" }
  match upgradeRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let link := gatedLink gate (utf8 switchingHead)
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
                  gate.writes.set 0
                  gate.overlaps.set 0
                  gate.inFlight.set false
                  gate.armed.set true
                  pure (.ok takeover)

def makeClient (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (gate : Gate) :
    IO (Except String Client) := do
  match ← startGatedTakeover lp e gate with
  | .error message => pure (.error message)
  | .ok takeover =>
      match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
      | .error error => pure (.error (reprStr error))
      | .ok client => pure (.ok client)

/-! ## Observation helpers -/

def readBoolEA (action : BaseIO Bool) : EA Bool := ioEA (BaseIO.toIO action)

def readNatEA (ref : IO.Ref Nat) : EA Nat := ioEA ref.get

def readLogEA (log : IO.Ref (List ByteArray)) : EA (List ByteArray) := ioEA log.get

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

def decodedFrames (label : String) (entries : List ByteArray) :
    IO (Option (List Http.WebSocket.Frame)) := do
  match decodeLoggedFrames entries with
  | .error message => do
      reportFailure s!"{label}: every logged entry decodes as exactly one complete client frame"
        message
      pure none
  | .ok frames => pure (some frames)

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

def closedClientError : Error :=
  .transport (.receiveFailed "the websocket client is closed")

def checkClosedError (label : String) (outcome : Except Error Unit) : IO Bool :=
  match outcome with
  | .error error =>
      if error == closedClientError then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected exactly the closed transport error, got {reprStr error}"
        pure false
  | .ok () => do
      reportFailure label "expected exactly the closed transport error, got .ok ()"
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

def checkLogEmpty (label : String) (entries : List ByteArray) : IO Bool := do
  let frames ← decodedFrames label entries
  let emptyByFrames :=
    match frames with
    | some [] => true
    | _ => false
  if emptyByFrames then do
    IO.println s!"PASS {label}: the write log holds no frame"
    pure true
  else do
    reportFailure s!"{label}: the write log holds no frame"
      s!"found {entries.length} written entr(ies)"
    pure false

def checkBinaryOnly (label : String) (expected : ByteArray)
    (entries : List ByteArray) : IO Bool := do
  match ← decodedFrames label entries with
  | none => pure false
  | some frames =>
      let expectedFrame : Http.WebSocket.Frame :=
        { fin := true, opcode := .binary, payload := expected }
      match frames with
      | [frame] =>
          if frame == expectedFrame then do
            IO.println s!"PASS {label}: the write log holds exactly the sent binary frame"
            pure true
          else do
            reportFailure s!"{label}: the write log holds exactly the sent binary frame"
              s!"got fin={frame.fin} opcode={reprStr frame.opcode} payload size={frame.payload.size}"
            pure false
      | _ => do
          reportFailure s!"{label}: the write log holds exactly the sent binary frame"
            s!"found {frames.length} frame(s)"
          pure false

def checkCloseFrameOnly (label : String) (expectedClose : Http.WebSocket.Frame)
    (entries : List ByteArray) : IO Bool := do
  match ← decodedFrames label entries with
  | none => pure false
  | some frames =>
      match frames with
      | [frame] =>
          if frame == expectedClose then do
            IO.println s!"PASS {label}: the write log holds exactly one close frame"
            pure true
          else do
            reportFailure s!"{label}: the write log holds exactly one close frame"
              s!"got fin={frame.fin} opcode={reprStr frame.opcode} payload size={frame.payload.size}"
            pure false
      | _ => do
          reportFailure s!"{label}: the write log holds exactly one close frame"
            s!"found {frames.length} frame(s)"
          pure false

def checkBinaryThenClose (label : String) (payload : ByteArray)
    (expectedClose : Http.WebSocket.Frame) (entries : List ByteArray) : IO Bool := do
  match ← decodedFrames label entries with
  | none => pure false
  | some frames =>
      let expectedBinary : Http.WebSocket.Frame :=
        { fin := true, opcode := .binary, payload := payload }
      match frames with
      | [binary, close] =>
          let binaryOk ←
            if binary == expectedBinary then do
              IO.println s!"PASS {label}: the application frame in the log is exact"
              pure true
            else do
              reportFailure s!"{label}: the application frame in the log is exact"
                s!"got opcode={reprStr binary.opcode} payload size={binary.payload.size}"
              pure false
          let closeOk ←
            if close == expectedClose then do
              IO.println s!"PASS {label}: the close frame in the log is exact"
              pure true
            else do
              reportFailure s!"{label}: the close frame in the log is exact"
                s!"got opcode={reprStr close.opcode} payload size={close.payload.size}"
              pure false
          pure (binaryOk && closeOk)
      | _ => do
          reportFailure s!"{label}: the write log holds the application frame then one close frame"
            s!"found {frames.length} frame(s)"
          pure false

def checkCloseThenPong (label : String) (expectedClose : Http.WebSocket.Frame)
    (pingPayload : ByteArray) (entries : List ByteArray) : IO Bool := do
  match ← decodedFrames label entries with
  | none => pure false
  | some frames =>
      let expectedPong : Http.WebSocket.Frame :=
        { fin := true, opcode := .pong, payload := pingPayload }
      match frames with
      | [close, pong] =>
          let closeOk ←
            if close == expectedClose then do
              IO.println s!"PASS {label}: the first logged frame is the close frame"
              pure true
            else do
              reportFailure s!"{label}: the first logged frame is the close frame"
                s!"got fin={close.fin} opcode={reprStr close.opcode} payload size={close.payload.size}"
              pure false
          let pongOk ←
            if pong == expectedPong then do
              IO.println s!"PASS {label}: the second logged frame is the final pong with the ping payload"
              pure true
            else do
              reportFailure s!"{label}: the second logged frame is the final pong with the ping payload"
                s!"got fin={pong.fin} opcode={reprStr pong.opcode} payload size={pong.payload.size}"
              pure false
          pure (closeOk && pongOk)
      | _ => do
          reportFailure s!"{label}: the write log holds exactly [close, pong]"
            s!"found {frames.length} frame(s)"
          pure false

def checkNoOverlap (label : String) (overlaps : Nat) : IO Bool :=
  checkEqNat label 0 overlaps

/-! ## Scenario A: close refused while an application write is in flight -/

structure ScenarioAResult where
  firstClose : Except Error Unit
  endedAtClose : Bool
  closedAtClose : Bool
  localAtClose : Bool
  peerAtClose : Bool
  logAtClose : List ByteArray
  closesAtClose : Nat
  overlapsAtClose : Nat
  sendOutcome : Except Error Unit
  logAfterSend : List ByteArray
  secondClose : Except Error Unit
  closesAfter : Nat
  endedAfter : Bool
  closedAfter : Bool
  peerClosedAfter : Bool
  infoAfter : Option Http.WebSocket.CloseInfo
  overlapsAfter : Nat
  logAfter : List ByteArray

def scenarioAProgram (client : Client) (gate : Gate) (sendPayload : ByteArray)
    (peerClose : ByteArray) : EA ScenarioAResult := do
  let sendTask ← LeanIn.Task.MonadAsync.spawn (capture (sendBinary client sendPayload))
  awaitJoin (ε := Error) gate.writeEntered
  let firstClose ← capture (close client)
  let endedAtClose ← readBoolEA (ended? client)
  let closedAtClose ← readBoolEA (closed? client)
  let localAtClose ← readBoolEA (localClose? client)
  let peerAtClose ← readBoolEA (peerClosed? client)
  let logAtClose ← readLogEA gate.log
  let closesAtClose ← readNatEA gate.closes
  let overlapsAtClose ← readNatEA gate.overlaps
  resolveJoin (ε := Error) gate.writeRelease ()
  let sendOutcome ← LeanIn.Task.Async.await sendTask
  let logAfterSend ← readLogEA gate.log
  match gate.postReads[0]? with
  | some readGate => resolveJoin (ε := Error) readGate.release (some peerClose)
  | none => pure ()
  let secondClose ← capture (close client)
  let closesAfter ← readNatEA gate.closes
  let endedAfter ← readBoolEA (ended? client)
  let closedAfter ← readBoolEA (closed? client)
  let peerClosedAfter ← readBoolEA (peerClosed? client)
  let infoAfter ← ioEA (BaseIO.toIO (peerCloseInfo? client))
  let overlapsAfter ← readNatEA gate.overlaps
  let logAfter ← readLogEA gate.log
  pure ⟨firstClose, endedAtClose, closedAtClose, localAtClose, peerAtClose, logAtClose,
    closesAtClose, overlapsAtClose, sendOutcome, logAfterSend, secondClose, closesAfter,
    endedAfter, closedAfter, peerClosedAfter, infoAfter, overlapsAfter, logAfter⟩

def runScenarioA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let sendPayload := utf8 "parked-send"
  match clientCloseFrame with
  | .error message => do
      reportFailure "scenario A: the production close frame encodes" message
      pure false
  | .ok expectedClose =>
      match peerCloseBytes 1001 "peer-bye" with
      | .error message => do
          reportFailure "scenario A: the peer close frame encodes" message
          pure false
      | .ok peerClose => do
          let gate ← newGate true 1
          match ← makeClient lp e gate with
          | .error message => do
              reportFailure "scenario A: the scripted client is built" message
              pure false
          | .ok client => do
              match ← runEA lp e (scenarioAProgram client gate sendPayload peerClose) with
              | .error error => do
                  reportFailure "scenario A: the program completes" (reprStr error)
                  pure false
              | .ok result => do
                  let closeOk ←
                    checkBusy "A: close with an active application write is exactly Error.busy"
                      result.firstClose
                  let logBeforeOk ←
                    checkLogEmpty "A: the write log before release" result.logAtClose
                  let releasesOk ←
                    checkEqNat "A: the carrier is not released while close is refused"
                      0 result.closesAtClose
                  let endedOk ←
                    checkTrue "A: ended? stays false at the refused close" (!result.endedAtClose)
                  let closedOk ←
                    checkTrue "A: closed? stays false at the refused close" (!result.closedAtClose)
                  let localOk ←
                    checkTrue "A: localClose? stays false at the refused close"
                      (!result.localAtClose)
                  let peerOk ←
                    checkTrue "A: peerClosed? stays false at the refused close"
                      (!result.peerAtClose)
                  let overlapBeforeOk ←
                    checkNoOverlap "A: no overlapping carrier write before release"
                      result.overlapsAtClose
                  let sendOk ← checkOk "A: releasing the write gate lets the parked send succeed"
                    result.sendOutcome
                  let logSendOk ←
                    checkBinaryOnly "A: after the send" sendPayload result.logAfterSend
                  let close2Ok ←
                    checkOk "A: the later close succeeds" result.secondClose
                  let closesAfterOk ←
                    checkEqNat "A: the carrier is released exactly once" 1 result.closesAfter
                  let endedAfterOk ←
                    checkTrue "A: ended? is true after close" result.endedAfter
                  let closedAfterOk ←
                    checkTrue "A: closed? is true after close" result.closedAfter
                  let peerAfterOk ←
                    checkTrue "A: peerClosed? is true after close" result.peerClosedAfter
                  let infoOk ←
                    checkCloseInfo "A: peerCloseInfo?" 1001 "peer-bye" result.infoAfter
                  let logFinalOk ←
                    checkBinaryThenClose "A: final write log" sendPayload expectedClose
                      result.logAfter
                  let overlapAfterOk ←
                    checkNoOverlap "A: no overlapping carrier write after completion"
                      result.overlapsAfter
                  pure (closeOk && logBeforeOk && releasesOk && endedOk && closedOk &&
                    localOk && peerOk && overlapBeforeOk && sendOk && logSendOk && close2Ok &&
                    closesAfterOk && endedAfterOk && closedAfterOk && peerAfterOk && infoOk &&
                    logFinalOk && overlapAfterOk)

/-! ## Scenario B: application sends fenced after close commits -/

structure ScenarioBResult where
  closeOutcome : Except Error Unit
  localAtParked : Bool
  endedAtParked : Bool
  closedAtParked : Bool
  logAtParked : List ByteArray
  sendTextOutcome : Except Error Unit
  logAfterText : List ByteArray
  endedAfterText : Bool
  sendBinaryOutcome : Except Error Unit
  logAfterBinary : List ByteArray
  localAfterBinary : Bool
  endedAfterBinary : Bool
  closedAfterBinary : Bool
  closesAfterClose : Nat
  logAfterClose : List ByteArray
  infoAfterClose : Option Http.WebSocket.CloseInfo
  endedAfterClose : Bool
  closedAfterClose : Bool
  peerClosedAfterClose : Bool
  postSendOutcome : Except Error Unit
  logAfterPostSend : List ByteArray
  secondCloseOutcome : Except Error Unit
  logAfterSecondClose : List ByteArray
  closesAfterSecondClose : Nat
  overlaps : Nat

def scenarioBProgram (client : Client) (gate : Gate) (peerClose : ByteArray) :
    EA ScenarioBResult := do
  let closeTask ← LeanIn.Task.MonadAsync.spawn (capture (close client))
  match gate.postReads[0]? with
  | some readGate => awaitJoin (ε := Error) readGate.entered
  | none => pure ()
  let localAtParked ← readBoolEA (localClose? client)
  let endedAtParked ← readBoolEA (ended? client)
  let closedAtParked ← readBoolEA (closed? client)
  let logAtParked ← readLogEA gate.log
  let sendTextOutcome ← capture (sendText client "fenced-text")
  let logAfterText ← readLogEA gate.log
  let endedAfterText ← readBoolEA (ended? client)
  let sendBinaryOutcome ← capture (sendBinary client (utf8 "fenced-binary"))
  let logAfterBinary ← readLogEA gate.log
  let localAfterBinary ← readBoolEA (localClose? client)
  let endedAfterBinary ← readBoolEA (ended? client)
  let closedAfterBinary ← readBoolEA (closed? client)
  match gate.postReads[0]? with
  | some readGate => resolveJoin (ε := Error) readGate.release (some peerClose)
  | none => pure ()
  let closeOutcome ← LeanIn.Task.Async.await closeTask
  let closesAfterClose ← readNatEA gate.closes
  let logAfterClose ← readLogEA gate.log
  let infoAfterClose ← ioEA (BaseIO.toIO (peerCloseInfo? client))
  let endedAfterClose ← readBoolEA (ended? client)
  let closedAfterClose ← readBoolEA (closed? client)
  let peerClosedAfterClose ← readBoolEA (peerClosed? client)
  let postSendOutcome ← capture (sendBinary client (utf8 "after-close"))
  let logAfterPostSend ← readLogEA gate.log
  let secondCloseOutcome ← capture (close client)
  let logAfterSecondClose ← readLogEA gate.log
  let closesAfterSecondClose ← readNatEA gate.closes
  let overlaps ← readNatEA gate.overlaps
  pure ⟨closeOutcome, localAtParked, endedAtParked, closedAtParked, logAtParked,
    sendTextOutcome, logAfterText, endedAfterText, sendBinaryOutcome, logAfterBinary,
    localAfterBinary, endedAfterBinary, closedAfterBinary, closesAfterClose, logAfterClose,
    infoAfterClose, endedAfterClose, closedAfterClose, peerClosedAfterClose, postSendOutcome,
    logAfterPostSend, secondCloseOutcome, logAfterSecondClose, closesAfterSecondClose,
    overlaps⟩

def runScenarioB (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match clientCloseFrame with
  | .error message => do
      reportFailure "scenario B: the production close frame encodes" message
      pure false
  | .ok expectedClose =>
      match peerCloseBytes 1001 "peer-bye" with
      | .error message => do
          reportFailure "scenario B: the peer close frame encodes" message
          pure false
      | .ok peerClose => do
          let gate ← newGate false 1
          match ← makeClient lp e gate with
          | .error message => do
              reportFailure "scenario B: the scripted client is built" message
              pure false
          | .ok client => do
              match ← runEA lp e (scenarioBProgram client gate peerClose) with
              | .error error => do
                  reportFailure "scenario B: the program completes" (reprStr error)
                  pure false
              | .ok result => do
                  let localParkedOk ←
                    checkTrue "B: localClose? is true while close is parked"
                      result.localAtParked
                  let endedParkedOk ←
                    checkTrue "B: ended? is false while close is parked"
                      (!result.endedAtParked)
                  let closedParkedOk ←
                    checkTrue "B: closed? is false while close is parked"
                      (!result.closedAtParked)
                  let logParkedOk ←
                    checkCloseFrameOnly "B: while close is parked" expectedClose
                      result.logAtParked
                  let sendTextOk ←
                    checkBusy "B: sendText after close committed is exactly Error.busy"
                      result.sendTextOutcome
                  let logTextOk ←
                    checkTrue "B: sendText changes no carrier write"
                      (result.logAfterText == result.logAtParked)
                  let endedTextOk ←
                    checkTrue "B: sendText does not mark the client failed"
                      (!result.endedAfterText)
                  let sendBinaryOk ←
                    checkBusy "B: sendBinary after close committed is exactly Error.busy"
                      result.sendBinaryOutcome
                  let logBinaryOk ←
                    checkTrue "B: sendBinary changes no carrier write"
                      (result.logAfterBinary == result.logAtParked)
                  let localBinaryOk ←
                    checkTrue "B: localClose? stays true after the refused sends"
                      result.localAfterBinary
                  let endedBinaryOk ←
                    checkTrue "B: ended? stays false after the refused sends"
                      (!result.endedAfterBinary)
                  let closedBinaryOk ←
                    checkTrue "B: closed? stays false after the refused sends"
                      (!result.closedAfterBinary)
                  let closeOk ← checkOk "B: close completes after the peer close answer"
                    result.closeOutcome
                  let closesOk ←
                    checkEqNat "B: the carrier is released exactly once" 1
                      result.closesAfterClose
                  let logCloseOk ←
                    checkCloseFrameOnly "B: after close" expectedClose result.logAfterClose
                  let infoOk ←
                    checkCloseInfo "B: peerCloseInfo?" 1001 "peer-bye" result.infoAfterClose
                  let endedCloseOk ←
                    checkTrue "B: ended? is true after close" result.endedAfterClose
                  let closedCloseOk ←
                    checkTrue "B: closed? is true after close" result.closedAfterClose
                  let peerCloseOk ←
                    checkTrue "B: peerClosed? is true after close" result.peerClosedAfterClose
                  let postSendOk ←
                    checkClosedError "B: a post-close send is the existing closed error"
                      result.postSendOutcome
                  let logPostOk ←
                    checkTrue "B: a post-close send changes no carrier write"
                      (result.logAfterPostSend == result.logAfterClose)
                  let close2Ok ←
                    checkOk "B: a second close succeeds" result.secondCloseOutcome
                  let logSecondOk ←
                    checkTrue "B: a second close changes no carrier write"
                      (result.logAfterSecondClose == result.logAfterClose)
                  let closesSecondOk ←
                    checkEqNat "B: a second close releases nothing more" 1
                      result.closesAfterSecondClose
                  let overlapOk ←
                    checkNoOverlap "B: no overlapping carrier write" result.overlaps
                  pure (localParkedOk && endedParkedOk && closedParkedOk && logParkedOk &&
                    sendTextOk && logTextOk && endedTextOk && sendBinaryOk && logBinaryOk &&
                    localBinaryOk && endedBinaryOk && closedBinaryOk && closeOk && closesOk &&
                    logCloseOk && infoOk && endedCloseOk && closedCloseOk && peerCloseOk &&
                    postSendOk && logPostOk && close2Ok && logSecondOk && closesSecondOk &&
                    overlapOk)

/-! ## Scenario C: pong serialized during the close wait -/

structure ScenarioCResult where
  closeOutcome : Except Error Unit
  logAtParked : List ByteArray
  logAfter : List ByteArray
  closes : Nat
  overlaps : Nat
  ended : Bool
  closed : Bool
  peerClosed : Bool

def scenarioCProgram (client : Client) (gate : Gate) (pingBytes : ByteArray)
    (peerClose : ByteArray) : EA ScenarioCResult := do
  match gate.postReads[0]? with
  | some pingGate => resolveJoin (ε := Error) pingGate.release (some pingBytes)
  | none => pure ()
  let closeTask ← LeanIn.Task.MonadAsync.spawn (capture (close client))
  match gate.postReads[1]? with
  | some peerGate => awaitJoin (ε := Error) peerGate.entered
  | none => pure ()
  let logAtParked ← readLogEA gate.log
  match gate.postReads[1]? with
  | some peerGate => resolveJoin (ε := Error) peerGate.release (some peerClose)
  | none => pure ()
  let closeOutcome ← LeanIn.Task.Async.await closeTask
  let logAfter ← readLogEA gate.log
  let closes ← readNatEA gate.closes
  let overlaps ← readNatEA gate.overlaps
  let ended ← readBoolEA (ended? client)
  let closed ← readBoolEA (closed? client)
  let peerClosed ← readBoolEA (peerClosed? client)
  pure { closeOutcome, logAtParked, logAfter, closes, overlaps, ended, closed, peerClosed }

def runScenarioC (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let pingPayload := utf8 "probe"
  match clientCloseFrame with
  | .error message => do
      reportFailure "scenario C: the production close frame encodes" message
      pure false
  | .ok expectedClose =>
      match pingFrameBytes pingPayload with
      | .error message => do
          reportFailure "scenario C: the ping frame encodes" message
          pure false
      | .ok pingBytes =>
          match peerCloseBytes 1000 "close-by-peer" with
          | .error message => do
              reportFailure "scenario C: the peer close frame encodes" message
              pure false
          | .ok peerClose => do
              let gate ← newGate false 2
              match ← makeClient lp e gate with
              | .error message => do
                  reportFailure "scenario C: the scripted client is built" message
                  pure false
              | .ok client => do
                  match ← runEA lp e
                      (scenarioCProgram client gate pingBytes peerClose) with
                  | .error error => do
                      reportFailure "scenario C: the program completes" (reprStr error)
                      pure false
                  | .ok result => do
                      let closeOk ← checkOk "C: close completes after the ping and peer close"
                        result.closeOutcome
                      let logParkedOk ←
                        checkCloseThenPong "C: while the peer-close read is parked"
                          expectedClose pingPayload result.logAtParked
                      let logFinalOk ←
                        checkCloseThenPong "C: final write log"
                          expectedClose pingPayload result.logAfter
                      let closesOk ←
                        checkEqNat "C: the carrier is released exactly once" 1 result.closes
                      let overlapOk ←
                        checkNoOverlap "C: no overlapping carrier write" result.overlaps
                      let endedOk ← checkTrue "C: ended? is true after close" result.ended
                      let closedOk ← checkTrue "C: closed? is true after close" result.closed
                      let peerOk ←
                        checkTrue "C: peerClosed? is true after close" result.peerClosed
                      pure (closeOk && logParkedOk && logFinalOk && closesOk && overlapOk &&
                        endedOk && closedOk && peerOk)

end CloseAdmissionContract

open CloseAdmissionContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let scenarioA ← LeanIn.Runtime.withCarrierLoop fun lp => runScenarioA lp executor
  let scenarioB ← LeanIn.Runtime.withCarrierLoop fun lp => runScenarioB lp executor
  let scenarioC ← LeanIn.Runtime.withCarrierLoop fun lp => runScenarioC lp executor
  LeanIn.Runtime.Io.stop
  if scenarioA && scenarioB && scenarioC then do
    IO.println "CloseAdmission contract: all assertions passed"
    pure 0
  else do
    IO.println "CloseAdmission contract: at least one assertion failed"
    pure 1

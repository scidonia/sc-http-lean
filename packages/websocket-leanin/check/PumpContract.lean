/-
  Background pump, keepalive, owner-lane admission, and terminal propagation.

  Actor: the `websocket-leanin` check, as a caller of the public `WebSocketLeanin.startPump`/`Pump`
  APIs and the existing `Client`/`Socket` operations over a client built through the public test
  seam `WebSocketLeanin.InternalTesting.clientFromTakeover` on the carrier loop's owner worker,
  with a scripted in-memory `TransportLeanin.Link` and a `HarnessClock` at a fixed virtual instant.

  Boundary: public `WebSocketLeanin.PumpConfig`, `PumpTerminal`, the opaque `Pump` and its
  `maxBatch`/`terminal?`/`next?`/`nextBatch?`/`stop`/`close` operations, `Client.startPump`,
  `pumpActive?`, and the existing `Client`/`Socket` operations whose `.busy` admission changes
  while a pump owns read admission.

  Given: a fresh scripted in-memory `TransportLeanin.Link` per case with a fixed
  `HTTP/1.1 101 Switching Protocols` response and a scripted post-handoff read sequence, a write
  log, a post-handoff read count, recorded read deadlines and stop-token state, a release count,
  and an optional injected write failure. Server frames are built with
  `Http.WebSocket.encodeServer`/`closeFrame`; client frames are observed by decoding recorded
  writes with `Http.WebSocket.decodeClient`. Non-owner calls run on another executor instance or
  another worker of a started carrier.

  When: scenarios P1-P5 over those boundaries, each asserting parsed frames, exact message
  sequences, typed `PumpTerminal`/`Error`/`CloseInfo` values, read/write/release counts, and
  recorded control state.

  Then: all assertions the cases describe hold and every scenario releases its carrier; one
  `PASS` or `FAIL` line is printed per assertion and the process exits nonzero on any failure.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/PumpContract.lean
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex

open WebSocketLeanin

namespace PumpContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def runEAWith (lp : LeanIn.Runtime.Io.CarrierLoop) {cap : Nat}
    (e : LeanIn.Runtime.Executor cap) {α : Type} (program : EA α) :
    IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def runTransportEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : TransportLeanin.EA α) :
    IO (Except TransportLeanin.Error α) :=
  LeanIn.Runtime.runOn lp e program

def runStreamEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync StreamError α) :
    IO (Except StreamError α) :=
  LeanIn.Runtime.runOn lp e program

def liftIOE {ε α : Type} (action : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def liftIO {α : Type} (action : IO α) : EA α :=
  liftIOE (ε := Error) action

def liftBase {α : Type} (action : BaseIO α) : EA α :=
  liftIO (BaseIO.toIO action)

def captureEA {α : Type} (action : EA α) : EA (Except Error α) := do
  try
    let value ← action
    pure (.ok value)
  catch error => pure (.error error)

def captureStream {α : Type} (action : LeanIn.Task.EAsync StreamError α) :
    EA (Except StreamError α) :=
  LeanIn.Task.EAsync.ofAsync action

def flattenCaptured {α : Type} : Except Error (Except Error α) → Except Error α
  | .ok inner => inner
  | .error error => .error error

def awaitJoin {ε α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync
    ⟨fun k ctx =>
      (LeanIn.Task.Async.await (⟨cell, ctx.cancel⟩ : LeanIn.Task.Task α)).step k ctx⟩

def resolveJoin {ε α : Type} (cell : LeanIn.Task.Join α) (value : α) :
    LeanIn.Task.EAsync ε Unit := do
  let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
    LeanIn.Task.EAsync ε (LeanIn.Task.Item → BaseIO Unit))
  liftIOE (ε := ε) (LeanIn.Task.Join.resolveFirst cell push value)

def awaitTaskUnit {ε : Type} (task : LeanIn.Task.Task Unit) :
    LeanIn.Task.EAsync ε Unit :=
  LeanIn.Task.EAsync.ofAsync
    ⟨fun k ctx =>
      (LeanIn.Task.Async.await (⟨task.cell, ctx.cancel⟩ : LeanIn.Task.Task Unit)).step k ctx⟩

def newJoinUnit : IO (LeanIn.Task.Join Unit) :=
  LeanIn.Task.Join.new

def newJoinRead : IO (LeanIn.Task.Join TransportLeanin.RawRead) :=
  LeanIn.Task.Join.new

def yieldBarrier : EA Unit := do
  let task ← LeanIn.Task.MonadAsync.spawn (pure () : EA Unit)
  let _ ← LeanIn.Task.MonadAwait.await task
  pure ()

def freshControls : IO ReceiveControls := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { stop := { cell, token }, readDeadline := none }

def utf8 (text : String) : ByteArray := text.toUTF8

def offsetOf (milliseconds : Nat) : Std.Time.Millisecond.Offset :=
  Std.Time.Millisecond.Offset.ofNat milliseconds

def boundNat : Option Std.Time.Millisecond.Offset → Option Nat
  | none => none
  | some offset => some offset.toInt.toNat

/-! ## Assertions -/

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

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      s!"<{bytes.size} octets: "
        ++ String.intercalate " " (bytes.toList.map fun byte => toString byte.toNat)
        ++ ">"

def checkBytesEq (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

def describeFrame (frame : Http.WebSocket.Frame) : String :=
  s!"(fin={frame.fin}, opcode={reprStr frame.opcode}, payload={describeBytes frame.payload})"

def describeFrames (frames : Array Http.WebSocket.Frame) : String :=
  "[" ++ String.intercalate ", " (frames.toList.map describeFrame) ++ "]"

def describeMessage : Message → String
  | .text value => s!"text {reprStr value}"
  | .binary value => s!"binary {describeBytes value}"
  | .close code reason => s!"close {reprStr code} {reprStr reason}"

def describeMessages (messages : Array Message) : String :=
  "[" ++ String.intercalate ", " (messages.toList.map describeMessage) ++ "]"

def checkMessagesEq (label : String) (expected actual : Array Message) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"expected {describeMessages expected}, got {describeMessages actual}"
    pure false

def checkMsgOpt (label : String) (expected : Option Message)
    (outcome : Except Error (Option Message)) : IO Bool :=
  match outcome with
  | .ok actual =>
      match expected, actual with
      | none, none => do
          IO.println s!"PASS {label}"
          pure true
      | some e, some a =>
          if e == a then do
            IO.println s!"PASS {label}"
            pure true
          else do
            reportFailure label
              s!"expected {describeMessage e}, got {describeMessage a}"
            pure false
      | some e, none => do
          reportFailure label s!"expected {describeMessage e}, got none"
          pure false
      | none, some a => do
          reportFailure label s!"expected none, got {describeMessage a}"
          pure false
  | .error error => do
      reportFailure label s!"expected a message outcome, got error {reprStr error}"
      pure false

def checkBatchMessages (label : String) (expected : Array Message)
    (outcome : Except Error (Array Message)) : IO Bool :=
  match outcome with
  | .ok actual => checkMessagesEq label expected actual
  | .error error => do
      reportFailure label
        s!"expected {describeMessages expected}, got error {reprStr error}"
      pure false

def checkErrorEq {α : Type} (label : String) (expected : Error)
    (outcome : Except Error α) : IO Bool :=
  match outcome with
  | .error error => checkEq label expected error
  | .ok _ => do
      reportFailure label s!"expected error {reprStr expected}, got success"
      pure false

def checkStreamErrorEq {α : Type} (label : String) (expected : StreamError)
    (outcome : Except StreamError α) : IO Bool :=
  match outcome with
  | .error error => checkEq label expected error
  | .ok _ => do
      reportFailure label s!"expected error {reprStr expected}, got success"
      pure false

def checkOkUnit (label : String) (outcome : Except Error Unit) : IO Bool :=
  match outcome with
  | .ok () => do
      IO.println s!"PASS {label}"
      pure true
  | .error error => do
      reportFailure label s!"expected .ok (), got error {reprStr error}"
      pure false

def checkTerminal (label : String) (expected : Option PumpTerminal)
    (actual : Option PumpTerminal) : IO Bool :=
  checkEq label expected actual

/-! ## Client frame decoding -/

inductive Collected where
  | ok (frames : Array Http.WebSocket.Frame)
  | incomplete
  | failed (error : Http.WebSocket.FrameError)

def collectClientFrames (fuel : Nat) (bytes : ByteArray)
    (acc : Array Http.WebSocket.Frame) : Collected :=
  match fuel with
  | 0 => .incomplete
  | fuel + 1 =>
      if bytes.isEmpty then .ok acc
      else
        match Http.WebSocket.decodeClient bytes with
        | .error error => .failed error
        | .ok .incomplete => .incomplete
        | .ok (.complete frame rest) => collectClientFrames fuel rest (acc.push frame)

def checkEntryFrames (label : String) (expected : Array Http.WebSocket.Frame)
    (entry : ByteArray) : IO Bool :=
  match collectClientFrames 1024 entry #[] with
  | .ok frames =>
      if frames == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected {describeFrames expected}, got {describeFrames frames}"
        pure false
  | .incomplete => do
      reportFailure label "the entry was an incomplete client frame sequence"
      pure false
  | .failed error => do
      reportFailure label s!"the entry did not decode: {reprStr error}"
      pure false

def checkLogEntriesLoop (label : String) (expected : List (Array Http.WebSocket.Frame))
    (log : List ByteArray) : IO Bool :=
  match expected, log with
  | [], [] => pure true
  | expectedHead :: expectedRest, entry :: entryRest => do
      let headOk ← checkEntryFrames label expectedHead entry
      let restOk ← checkLogEntriesLoop label expectedRest entryRest
      pure (headOk && restOk)
  | _, _ => do
      reportFailure label s!"expected {expected.length} writes, got {log.length}"
      pure false

def checkLogEntries (label : String) (expected : List (Array Http.WebSocket.Frame))
    (log : List ByteArray) : IO Bool := do
  let countOk ← checkEqNat s!"{label}: write count" expected.length log.length
  let shapesOk ← checkLogEntriesLoop label expected log
  pure (countOk && shapesOk)

def checkEmptyLog (label : String) (log : List ByteArray) : IO Bool :=
  checkEqNat s!"{label}: write log is empty" 0 log.length

/-! ## Server frames -/

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

def textFrameBytes (value : String) : Except String ByteArray :=
  serverFrame { fin := true, opcode := .text, payload := value.toUTF8 }

def binaryFrameBytes (bytes : ByteArray) : Except String ByteArray :=
  serverFrame { fin := true, opcode := .binary, payload := bytes }

def pingFrameBytes (payload : ByteArray) : Except String ByteArray :=
  serverFrame { fin := true, opcode := .ping, payload := payload }

def pongFrameBytes (payload : ByteArray) : Except String ByteArray :=
  serverFrame { fin := true, opcode := .pong, payload := payload }

def closeFrameBytes (code : Nat) (reason : String) : Except String ByteArray := do
  let frame ←
    match Http.WebSocket.closeFrame (some code) reason with
    | .ok frame => pure frame
    | .error error => throw (reprStr error)
  serverFrame frame

def closePayload (code : Nat) (reason : String) : ByteArray :=
  match Http.WebSocket.closeFrame (some code) reason with
  | .ok frame => frame.payload
  | .error _ => ByteArray.empty

def mustBytes (outcome : Except String ByteArray) : ByteArray :=
  match outcome with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

def concatBytes (arrays : List ByteArray) : ByteArray :=
  arrays.foldl (fun acc bytes => acc ++ bytes) ByteArray.empty

def closeEchoFrame : Http.WebSocket.Frame :=
  { fin := true, opcode := .close, payload := ByteArray.empty }

def closeClientFrame : Http.WebSocket.Frame :=
  { fin := true, opcode := .close, payload := closePayload 1000 "" }

/-! ## Scripted in-memory carrier -/

inductive ReadStep where
  | raw (value : TransportLeanin.RawRead)
  | rawSignal (value : TransportLeanin.RawRead) (signal : LeanIn.Task.Join Unit)
  | park (entered : LeanIn.Task.Join Unit)
         (release : LeanIn.Task.Join TransportLeanin.RawRead)
         (signal : Option (LeanIn.Task.Join Unit))
  | parkStop (entered : LeanIn.Task.Join Unit) (observed : LeanIn.Task.Join Unit)

structure Gate where
  hc : LeanIn.Runtime.HarnessClock
  response : ByteArray
  steps : IO.Ref (List ReadStep)
  log : IO.Ref (List ByteArray)
  calls : IO.Ref Nat
  postReads : IO.Ref Nat
  closes : IO.Ref Nat
  writeCount : IO.Ref Nat
  failWriteAt : IO.Ref (Option Nat)
  bounds : IO.Ref (List (Option Std.Time.Millisecond.Offset))
  stopsAtRead : IO.Ref (List Bool)
  stopWokeSet : IO.Ref (List Bool)
  writesAtStopWake : IO.Ref (Option Nat)

def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

def newGate (steps : List ReadStep := []) : IO Gate := do
  let hc ← LeanIn.Runtime.HarnessClock.new
  let response := utf8 switchingHead
  let stepsRef ← IO.mkRef steps
  let log ← IO.mkRef ([] : List ByteArray)
  let calls ← IO.mkRef (0 : Nat)
  let postReads ← IO.mkRef (0 : Nat)
  let closes ← IO.mkRef (0 : Nat)
  let writeCount ← IO.mkRef (0 : Nat)
  let failWriteAt ← IO.mkRef (none : Option Nat)
  let bounds ← IO.mkRef ([] : List (Option Std.Time.Millisecond.Offset))
  let stopsAtRead ← IO.mkRef ([] : List Bool)
  let stopWokeSet ← IO.mkRef ([] : List Bool)
  let writesAtStopWake ← IO.mkRef (none : Option Nat)
  pure ⟨hc, response, stepsRef, log, calls, postReads, closes, writeCount,
    failWriteAt, bounds, stopsAtRead, stopWokeSet, writesAtStopWake⟩

def resolveTransportJoin (cell : LeanIn.Task.Join Unit) : TransportLeanin.EA Unit :=
  resolveJoin (ε := TransportLeanin.Error) cell ()

def serveStep (gate : Gate) (controls : TransportLeanin.Controls) :
    TransportLeanin.EA TransportLeanin.RawRead := do
  let current ← liftIOE (ε := TransportLeanin.Error) gate.steps.get
  match current with
  | [] => pure (.eof : TransportLeanin.RawRead)
  | step :: rest => do
      liftIOE (ε := TransportLeanin.Error) (gate.steps.set rest)
      match step with
      | .raw value => pure value
      | .rawSignal value signal => do
          resolveTransportJoin signal
          pure value
      | .park entered release signal? => do
          resolveTransportJoin entered
          let raw ← awaitJoin (ε := TransportLeanin.Error) release
          match signal? with
          | some signal => resolveTransportJoin signal
          | none => pure ()
          pure raw
      | .parkStop entered observed => do
          resolveTransportJoin entered
          awaitTaskUnit (ε := TransportLeanin.Error) controls.stop
          let set ← liftIOE (ε := TransportLeanin.Error)
            (BaseIO.toIO (LeanIn.Task.Cancel.isSet controls.stop.token))
          liftIOE (ε := TransportLeanin.Error)
            (gate.stopWokeSet.modify fun entries => entries ++ [set])
          let written ← liftIOE (ε := TransportLeanin.Error) gate.log.get
          liftIOE (ε := TransportLeanin.Error)
            (gate.writesAtStopWake.set (some written.length))
          resolveTransportJoin observed
          pure (.stopped : TransportLeanin.RawRead)

def gateRead (gate : Gate) (controls : TransportLeanin.Controls) :
    TransportLeanin.EA TransportLeanin.RawRead := do
  let n ← liftIOE (ε := TransportLeanin.Error)
    (gate.calls.modifyGet fun n => (n, n + 1))
  if n == 0 then
    pure (.data gate.response)
  else do
    liftIOE (ε := TransportLeanin.Error)
      (gate.postReads.modify fun m => m + 1)
    liftIOE (ε := TransportLeanin.Error)
      (gate.bounds.modify fun entries => entries ++ [controls.readDeadline])
    let set ← liftIOE (ε := TransportLeanin.Error)
      (BaseIO.toIO (LeanIn.Task.Cancel.isSet controls.stop.token))
    liftIOE (ε := TransportLeanin.Error)
      (gate.stopsAtRead.modify fun entries => entries ++ [set])
    serveStep gate controls

def gateLink (gate : Gate) : TransportLeanin.Link :=
  { read := fun controls () => gateRead gate controls
    write := fun _ bytes => do
      let index ← liftIOE (ε := TransportLeanin.Error)
        (gate.writeCount.modifyGet fun n => (n, n + 1))
      let failAt ← liftIOE (ε := TransportLeanin.Error) gate.failWriteAt.get
      match failAt with
      | some failIndex =>
          if failIndex == index then
            throw (TransportLeanin.Error.sendFailed "scripted write failure")
          else do
            liftIOE (ε := TransportLeanin.Error)
              (gate.log.modify fun entries => entries ++ [bytes])
            pure ()
      | none => do
          liftIOE (ε := TransportLeanin.Error)
            (gate.log.modify fun entries => entries ++ [bytes])
          pure ()
    close := fun () => do
      let _ ← liftIOE (ε := TransportLeanin.Error)
        (gate.closes.modifyGet fun n => (n + 1, n + 1))
      pure none }

def startTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (gate : Gate) : IO (Except String TransportLeanin.Takeover) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/pump" }
  match upgradeRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let hooks ← LeanIn.Runtime.Hooks.new
      let clock := LeanIn.Runtime.HarnessClock.clock gate.hc
      let controls ← TransportLeanin.Controls.withoutStop hooks clock
      let link := gateLink gate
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
                  gate.writeCount.set 0
                  gate.failWriteAt.set none
                  pure (.ok takeover)

def withClientGate (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (config : Config) (label : String) (steps : List ReadStep)
    (body : Client → Gate → IO Bool) : IO Bool := do
  let gate ← newGate steps
  match ← startTakeover lp e gate with
  | .error message => do
      reportFailure s!"{label}: the scripted client is built" message
      pure false
  | .ok takeover =>
      match ← runEA lp e (InternalTesting.clientFromTakeover takeover config) with
      | .error error => do
          reportFailure s!"{label}: the client is built" (reprStr error)
          pure false
      | .ok client => body client gate

def pumpActive (client : Client) : IO Bool := BaseIO.toIO (pumpActive? client)
def terminalOf (pump : Pump) : IO (Option PumpTerminal) :=
  BaseIO.toIO (Pump.terminal? pump)
def clientEnded (client : Client) : IO Bool := BaseIO.toIO (ended? client)
def clientClosed (client : Client) : IO Bool := BaseIO.toIO (closed? client)
def clientLocalClose (client : Client) : IO Bool := BaseIO.toIO (localClose? client)
def clientPeerClosed (client : Client) : IO Bool := BaseIO.toIO (peerClosed? client)

def runProgram (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (label : String) (program : EA Bool) : IO Bool := do
  match ← runEA lp e program with
  | .ok ok => pure ok
  | .error error => do
      reportFailure s!"{label}: unexpected error" (reprStr error)
      pure false

def checkBounds (label : String) (expected : List (Option Nat))
    (actual : List (Option Std.Time.Millisecond.Offset)) : IO Bool :=
  checkEq label expected (actual.map boundNat)

def checkStopsUnset (label : String) (stops : List Bool) : IO Bool :=
  checkTrue label (stops.all fun set => !set)

/-! ## Scenario P1: startPump validation, owner admission, and busy admission -/

def checkPumpDefaults : IO Bool := do
  let cfg : PumpConfig := {}
  let mut ok := true
  ok := (← checkEqNat "P1 default PumpConfig capacity is 64" 64 cfg.capacity) && ok
  ok := (← checkEq "P1 default PumpConfig pingInterval is none"
    (none : Option Std.Time.Millisecond.Offset) cfg.pingInterval) && ok
  ok := (← checkBytesEq "P1 default PumpConfig pingPayload is keepalive"
    (utf8 "keepalive") cfg.pingPayload) && ok
  ok := (← checkEqNat "P1 default PumpConfig maxBatch is 16" 16 cfg.maxBatch) && ok
  pure ok

def p1DefaultProgram (client : Client) (e : CheckExecutor)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0
  awaitJoin entered
  let active ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P1 owner-lane startPump with default config activates the pump"
    active)) && ok
  ok := (← liftIO (checkEqNat "P1 default Pump.maxBatch reports 16"
    16 (Pump.maxBatch pump))) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P1 default pump closes cleanly" closeOut)) && ok
  let activeAfter ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P1 pumpActive? is false after Pump.close"
    (activeAfter == false))) && ok
  pure ok

def p1ValidationProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let badCap ← captureEA (startPump client e 0 ({ capacity := 0 } : PumpConfig))
  ok := (← liftIO (checkErrorEq "P1 capacity=0 is the typed protocol refusal"
    (.protocol "pump capacity must be positive") badCap)) && ok
  let active1 ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P1 capacity=0 leaves pumpActive? false"
    (active1 == false))) && ok
  let bigPayload : ByteArray :=
    ByteArray.mk (Array.mk (List.replicate 126 (0x41 : UInt8)))
  let badPayload ← captureEA (startPump client e 0 ({ pingPayload := bigPayload } : PumpConfig))
  ok := (← liftIO (checkErrorEq "P1 126-octet pingPayload is the typed protocol refusal"
    (.protocol "ping payload exceeds 125 octets") badPayload)) && ok
  let active2 ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P1 126-octet pingPayload leaves pumpActive? false"
    (active2 == false))) && ok
  let reads ← liftIO gate.postReads.get
  let writes ← liftIO gate.log.get
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P1 refused configurations perform no carrier read"
    0 reads)) && ok
  ok := (← liftIO (checkEmptyLog "P1 refused configurations write nothing" writes)) && ok
  ok := (← liftIO (checkEqNat "P1 refused configurations release nothing" 0 closes)) && ok
  let pump ← startPump client e 0
    ({ capacity := 4, maxBatch := 2, pingInterval := some (offsetOf 50),
       pingPayload := utf8 "pk" } : PumpConfig)
  awaitJoin entered
  let active3 ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P1 valid explicit config still starts after refusals"
    active3)) && ok
  ok := (← liftIO (checkEqNat "P1 explicit config maxBatch is reported by Pump.maxBatch"
    2 (Pump.maxBatch pump))) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P1 pump with explicit config closes cleanly" closeOut)) && ok
  pure ok

def p1SecondPumpProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0
  awaitJoin entered
  let readsBefore ← liftIO gate.postReads.get
  let writesBefore ← liftIO gate.log.get
  let second ← captureEA (startPump client e 0)
  ok := (← liftIO (checkErrorEq "P1 second startPump while active is .busy"
    .busy second)) && ok
  let active ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P1 second startPump leaves the first pump active"
    active)) && ok
  let readsAfter ← liftIO gate.postReads.get
  let writesAfter ← liftIO gate.log.get
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P1 second startPump performs no carrier read"
    readsBefore readsAfter)) && ok
  ok := (← liftIO (checkEqNat "P1 second startPump writes nothing"
    0 (writesAfter.length - writesBefore.length))) && ok
  ok := (← liftIO (checkEqNat "P1 second startPump releases nothing" 0 closes)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P1 closing the active pump succeeds" closeOut)) && ok
  pure ok

def p1DirectReceiveActiveProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered : LeanIn.Task.Join Unit)
    (release : LeanIn.Task.Join TransportLeanin.RawRead) : EA Bool := do
  let mut ok := true
  let task ← LeanIn.Task.MonadAsync.spawn (captureEA (receive? client))
  awaitJoin entered
  let readsBefore ← liftIO gate.postReads.get
  let start ← captureEA (startPump client e 0)
  ok := (← liftIO (checkErrorEq "P1 startPump while a direct receive is active is .busy"
    .busy start)) && ok
  let active ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P1 refused startPump during direct receive leaves pumpActive? false"
    (active == false))) && ok
  let readsAfter ← liftIO gate.postReads.get
  ok := (← liftIO (checkEqNat "P1 refused startPump during direct receive performs no read"
    readsBefore readsAfter)) && ok
  resolveJoin (ε := Error) release (.data (mustBytes (textFrameBytes "during-receive")))
  let received ← LeanIn.Task.MonadAwait.await task
  ok := (← liftIO (checkMsgOpt "P1 the parked direct receive still completes after the refusal"
    (some (.text "during-receive")) received)) && ok
  let closeOut ← captureEA (close client)
  ok := (← liftIO (checkOkUnit "P1 closing after the parked receive completes" closeOut)) && ok
  pure ok

def p1CloseActiveProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered : LeanIn.Task.Join Unit)
    (release : LeanIn.Task.Join TransportLeanin.RawRead) : EA Bool := do
  let mut ok := true
  let peerClose := mustBytes (closeFrameBytes 1000 "")
  let task ← LeanIn.Task.MonadAsync.spawn (captureEA (close client))
  awaitJoin entered
  let localSet ← liftBase (localClose? client)
  ok := (← liftIO (checkTrue "P1 close has committed its local close while parked"
    localSet)) && ok
  let start ← captureEA (startPump client e 0)
  ok := (← liftIO (checkErrorEq "P1 startPump while Client.close is active is .busy"
    .busy start)) && ok
  let active ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P1 refused startPump during close leaves pumpActive? false"
    (active == false))) && ok
  let reads ← liftIO gate.postReads.get
  ok := (← liftIO (checkEqNat "P1 startPump during close performs no carrier read"
    1 reads)) && ok
  resolveJoin (ε := Error) release (.data peerClose)
  let closeOut ← LeanIn.Task.MonadAwait.await task
  ok := (← liftIO (checkOkUnit "P1 the parked close completes after the refusal"
    closeOut)) && ok
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P1 close releases the carrier once" 1 closes)) && ok
  pure ok

def p1AdmissionProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0
  awaitJoin entered
  let readsBefore ← liftIO gate.postReads.get
  let r1 ← captureEA (receive? client)
  ok := (← liftIO (checkErrorEq "P1 direct receive? while pump active is .busy"
    .busy r1)) && ok
  let controls ← liftIO freshControls
  let r2 ← captureEA (receiveWith? client controls)
  ok := (← liftIO (checkErrorEq "P1 direct receiveWith? while pump active is .busy"
    .busy r2)) && ok
  let r3 ← captureEA (receiveBatch? client 4)
  ok := (← liftIO (checkErrorEq "P1 direct receiveBatch? while pump active is .busy"
    .busy r3)) && ok
  let r4 ← captureEA (receiveBatch? client 0)
  ok := (← liftIO (checkErrorEq "P1 direct receiveBatch? 0 while pump active is .busy"
    .busy r4)) && ok
  let sock ← liftIO (BaseIO.toIO (Socket.over client))
  let controls2 ← liftIO freshControls
  let s1 ← captureStream (Socket.read? sock 8)
  ok := (← liftIO (checkStreamErrorEq "P1 Socket.read? while pump active is .busy"
    (.busy : StreamError) s1)) && ok
  let s2 ← captureStream (Socket.readWith? sock controls2 8)
  ok := (← liftIO (checkStreamErrorEq "P1 Socket.readWith? while pump active is .busy"
    (.busy : StreamError) s2)) && ok
  let s3 ← captureStream (Socket.readView? sock 8)
  ok := (← liftIO (checkStreamErrorEq "P1 Socket.readView? while pump active is .busy"
    (.busy : StreamError) s3)) && ok
  let s4 ← captureStream (Socket.readWithView? sock controls2 8)
  ok := (← liftIO (checkStreamErrorEq "P1 Socket.readWithView? while pump active is .busy"
    (.busy : StreamError) s4)) && ok
  let closeDirect ← captureEA (close client)
  ok := (← liftIO (checkErrorEq "P1 direct Client.close while pump active is .busy"
    .busy closeDirect)) && ok
  let active ← liftBase (pumpActive? client)
  let ended ← liftBase (ended? client)
  let closed ← liftBase (closed? client)
  let localSet ← liftBase (localClose? client)
  let peerClosed ← liftBase (peerClosed? client)
  ok := (← liftIO (checkTrue "P1 direct refusals leave the pump active" active)) && ok
  ok := (← liftIO (checkTrue "P1 direct refusals leave the client not ended"
    (ended == false))) && ok
  ok := (← liftIO (checkTrue "P1 direct refusals leave the client not closed"
    (closed == false))) && ok
  ok := (← liftIO (checkTrue "P1 direct close refusal leaves localClose unset"
    (localSet == false))) && ok
  ok := (← liftIO (checkTrue "P1 direct close refusal leaves peerClosed unset"
    (peerClosed == false))) && ok
  let readsAfter ← liftIO gate.postReads.get
  let writes ← liftIO gate.log.get
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P1 direct refusals perform no carrier read"
    readsBefore readsAfter)) && ok
  ok := (← liftIO (checkEmptyLog "P1 direct refusals write nothing" writes)) && ok
  ok := (← liftIO (checkEqNat "P1 direct close refusal releases nothing" 0 closes)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P1 Pump.close after direct refusals succeeds" closeOut)) && ok
  let activeAfter ← liftBase (pumpActive? client)
  let endedAfter ← liftBase (ended? client)
  let closedAfter ← liftBase (closed? client)
  ok := (← liftIO (checkTrue "P1 pumpActive? is false after Pump.close"
    (activeAfter == false))) && ok
  ok := (← liftIO (checkTrue "P1 ended? is true after Pump.close" endedAfter)) && ok
  ok := (← liftIO (checkTrue "P1 closed? is true after Pump.close" closedAfter)) && ok
  let logAfter ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries "P1 Pump.close writes one close frame"
    [ #[closeClientFrame] ] logAfter)) && ok
  let closesAfter ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P1 Pump.close releases the carrier once" 1 closesAfter)) && ok
  pure ok

def p1RetryProgram (client : Client) (e : CheckExecutor)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0
  awaitJoin entered
  let active ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P1 valid owner-lane startPump succeeds after a non-owner refusal"
    active)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P1 retry pump closes cleanly" closeOut)) && ok
  pure ok

def runP1 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let defaultsOk ← checkPumpDefaults
  let defaultOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P1 default startPump"
      [.parkStop entered observed, .raw (.data peerClose)]
      fun client _gate =>
        runProgram lp e "P1 default startPump" (p1DefaultProgram client e entered observed)
  let validationOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P1 invalid pump config"
      [.parkStop entered observed, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P1 invalid pump config"
          (p1ValidationProgram client e gate entered observed)
  let secondPumpOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P1 second startPump"
      [.parkStop entered observed, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P1 second startPump"
          (p1SecondPumpProgram client e gate entered observed)
  let directReceiveOk ← do
    let entered ← newJoinUnit
    let release ← newJoinRead
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P1 startPump during direct receive"
      [.park entered release none, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P1 startPump during direct receive"
          (p1DirectReceiveActiveProgram client e gate entered release)
  let closeActiveOk ← do
    let entered ← newJoinUnit
    let release ← newJoinRead
    withClientGate lp e ({} : Config) "P1 startPump during close"
      [.park entered release none]
      fun client gate =>
        runProgram lp e "P1 startPump during close"
          (p1CloseActiveProgram client e gate entered release)
  let admissionOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P1 direct admission while pump active"
      [.parkStop entered observed, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P1 direct admission while pump active"
          (p1AdmissionProgram client e gate entered observed)
  let otherExecutorOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P1 startPump on another executor"
      [.parkStop entered observed, .raw (.data peerClose)]
      fun client gate => do
        let other ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let out1 ← runEAWith lp other
          (captureEA (startPump client other 0 ({} : PumpConfig)))
        let mut ok := true
        match out1 with
        | .ok inner =>
            ok := (← checkErrorEq
              "P1 startPump on a different executor instance is .busy"
              .busy inner) && ok
        | .error error => do
            reportFailure "P1 startPump on a different executor instance" (reprStr error)
            ok := false
        let out2 ← runEAWith lp other
          (captureEA (startPump client e 0 ({} : PumpConfig)))
        match out2 with
        | .ok inner =>
            ok := (← checkErrorEq
              "P1 startPump with owner executor from another lane is .busy"
              .busy inner) && ok
        | .error error => do
            reportFailure "P1 startPump with owner executor from another lane" (reprStr error)
            ok := false
        let active ← pumpActive client
        let reads ← gate.postReads.get
        let writes ← gate.log.get
        let closes ← gate.closes.get
        ok := (← checkTrue "P1 non-owner executor refusals leave pumpActive? false"
          (active == false)) && ok
        ok := (← checkEqNat "P1 non-owner executor refusals perform no read" 0 reads) && ok
        ok := (← checkEmptyLog "P1 non-owner executor refusals write nothing" writes) && ok
        ok := (← checkEqNat "P1 non-owner executor refusals release nothing" 0 closes) && ok
        let retryOk ← runProgram lp e "P1 retry after non-owner executor"
          (p1RetryProgram client e entered observed)
        pure (ok && retryOk)
  let otherWorkerOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    let steps : List ReadStep :=
      [.parkStop entered observed, .raw (.data peerClose)]
    let gate ← newGate steps
    let eSide ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    match ← startTakeover lp eSide gate with
    | .error message => do
        reportFailure "P1 startPump on another worker: scripted client" message
        pure false
    | .ok takeover =>
        match ← runEA lp eSide (InternalTesting.clientFromTakeover takeover ({} : Config)) with
        | .error error => do
            reportFailure "P1 startPump on another worker: client build" (reprStr error)
            pure false
        | .ok client => do
            let carriers ← LeanIn.Runtime.startCarriersFrom eSide 1 1
            let refusalOk ← runProgram lp eSide "P1 startPump on another worker"
              (do
                let mut ok := true
                let placed ← liftIO (LeanIn.Runtime.Spawn.spawnOn eSide 1
                  (captureEA (startPump client eSide 1 ({} : PumpConfig))))
                match placed with
                | .error _ => do
                    ok := (← liftIO (checkTrue
                      "P1 spawnOn worker 1 is accepted" false)) && ok
                    pure ()
                | .ok task => do
                    let inner ← LeanIn.Task.MonadAwait.await task
                    ok := (← liftIO (checkErrorEq
                      "P1 startPump on a different worker of the same executor is .busy"
                      .busy inner)) && ok
                let active ← liftBase (pumpActive? client)
                ok := (← liftIO (checkTrue
                  "P1 different-worker refusal leaves pumpActive? false" (active == false))) && ok
                let reads ← liftIO gate.postReads.get
                let writes ← liftIO gate.log.get
                let closes ← liftIO gate.closes.get
                ok := (← liftIO (checkEqNat
                  "P1 different-worker refusal performs no read" 0 reads)) && ok
                ok := (← liftIO (checkEmptyLog
                  "P1 different-worker refusal writes nothing" writes)) && ok
                ok := (← liftIO (checkEqNat
                  "P1 different-worker refusal releases nothing" 0 closes)) && ok
                pure ok)
            let retryOk ← runProgram lp eSide "P1 retry after different worker" (do
              let placed ← liftIO (LeanIn.Runtime.Spawn.spawnOn eSide 0
                (captureEA (p1RetryProgram client eSide entered observed)))
              match placed with
              | .error _ => do
                  liftIO (reportFailure
                    "P1 retry after different worker"
                    "spawnOn worker 0 was refused")
                  pure false
              | .ok task => do
                  let result ← LeanIn.Task.MonadAwait.await task
                  match result with
                  | .ok ok => pure ok
                  | .error error => do
                      liftIO (reportFailure
                        "P1 retry after different worker"
                        (reprStr error))
                      pure false)
            try LeanIn.Runtime.Carriers.stop carriers catch _ => pure ()
            try LeanIn.Runtime.Carriers.join carriers catch _ => pure ()
            pure (refusalOk && retryOk)
  pure (defaultsOk && defaultOk && validationOk && secondPumpOk && directReceiveOk &&
    closeActiveOk && admissionOk && otherExecutorOk && otherWorkerOk)

/-! ## Scenario P2: FIFO delivery, next?/nextBatch?, and terminal propagation -/

def p2BatchOrderProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let m1 : Message := .text "m1"
  let m2 : Message := .text "m2"
  let m3 : Message := .text "m3"
  let m4 : Message := .text "m4"
  let m5 : Message := .text "m5"
  let pump ← startPump client e 0
    ({ capacity := 8, maxBatch := 2, pingInterval := none } : PumpConfig)
  awaitJoin entered
  let zero ← captureEA (Pump.nextBatch? pump 0)
  ok := (← liftIO (checkBatchMessages "P2 explicit nextBatch? 0 returns #[] without consuming"
    #[] zero)) && ok
  let b1 ← captureEA (Pump.nextBatch? pump)
  ok := (← liftIO (checkBatchMessages "P2 omitted nextBatch? uses maxBatch=2 (first batch)"
    #[m1, m2] b1)) && ok
  let b2 ← captureEA (Pump.nextBatch? pump)
  ok := (← liftIO (checkBatchMessages "P2 omitted nextBatch? uses maxBatch=2 (second batch)"
    #[m3, m4] b2)) && ok
  let b3 ← captureEA (Pump.nextBatch? pump)
  ok := (← liftIO (checkBatchMessages "P2 omitted nextBatch? yields the remaining one message"
    #[m5] b3)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P2 batch-order pump closes cleanly" closeOut)) && ok
  pure ok

def p2ExplicitCapProgram (client : Client) (e : CheckExecutor)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let m1 : Message := .text "a1"
  let m2 : Message := .text "a2"
  let m3 : Message := .text "a3"
  let pump ← startPump client e 0
    ({ capacity := 8, maxBatch := 5, pingInterval := none } : PumpConfig)
  awaitJoin entered
  let b1 ← captureEA (Pump.nextBatch? pump 2)
  ok := (← liftIO (checkBatchMessages "P2 explicit positive cap bounds the batch to 2"
    #[m1, m2] b1)) && ok
  let b2 ← captureEA (Pump.nextBatch? pump 4)
  ok := (← liftIO (checkBatchMessages "P2 explicit positive cap returns the remaining message"
    #[m3] b2)) && ok
  let zero ← captureEA (Pump.nextBatch? pump 0)
  ok := (← liftIO (checkBatchMessages "P2 explicit 0 returns #[] on an empty mailbox"
    #[] zero)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P2 explicit-cap pump closes cleanly" closeOut)) && ok
  pure ok

def p2NextFifoProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let bin : ByteArray := ByteArray.mk #[0x00, 0xFF, 0x7F]
  let pump ← startPump client e 0
    ({ capacity := 8, maxBatch := 16, pingInterval := none } : PumpConfig)
  awaitJoin entered
  let log ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries "P2 ping is answered with one pong before delivery"
    [ #[{ fin := true, opcode := .pong, payload := ByteArray.mk #[0x70] }] ] log)) && ok
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P2 next? delivers the first message FIFO"
    (some (.text "first")) r1)) && ok
  let r2 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P2 next? delivers the binary message second"
    (some (.binary bin)) r2)) && ok
  let r3 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P2 next? delivers the text after the ping"
    (some (.text "last")) r3)) && ok
  let stopOut ← captureEA (Pump.stop pump)
  ok := (← liftIO (checkOkUnit "P2 Pump.stop succeeds after draining" stopOut)) && ok
  awaitJoin observed
  let r4 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P2 next? returns none after stopped and drained"
    none r4)) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P2 stopped terminal is reported"
    (some .stopped) term)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P2 FIFO pump closes cleanly" closeOut)) && ok
  pure ok

def p2NextParkProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered : LeanIn.Task.Join Unit)
    (release : LeanIn.Task.Join TransportLeanin.RawRead) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 4, pingInterval := none } : PumpConfig)
  awaitJoin entered
  let task ← LeanIn.Task.MonadAsync.spawn (captureEA (Pump.next? pump))
  yieldBarrier
  resolveJoin (ε := Error) release (.data (mustBytes (textFrameBytes "arrived")))
  let result ← LeanIn.Task.MonadAwait.await task
  ok := (← liftIO (checkMsgOpt "P2 next? on an empty mailbox parks until a message arrives"
    (some (.text "arrived")) result)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P2 parked next? pump closes cleanly" closeOut)) && ok
  pure ok

def p2BatchParkProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered : LeanIn.Task.Join Unit)
    (release : LeanIn.Task.Join TransportLeanin.RawRead) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 4, pingInterval := none } : PumpConfig)
  awaitJoin entered
  let task ← LeanIn.Task.MonadAsync.spawn (captureEA (Pump.nextBatch? pump 3))
  yieldBarrier
  resolveJoin (ε := Error) release (.data (mustBytes (textFrameBytes "batch-arrived")))
  let result ← LeanIn.Task.MonadAwait.await task
  ok := (← liftIO (checkBatchMessages "P2 positive nextBatch? parks until the first message arrives"
    #[.text "batch-arrived"] result)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P2 parked nextBatch? pump closes cleanly" closeOut)) && ok
  pure ok

def p2PeerCloseProgram (client : Client) (e : CheckExecutor) : EA Bool := do
  let mut ok := true
  let m1 : Message := .text "one"
  let m2 : Message := .text "two"
  let pump ← startPump client e 0 ({ capacity := 4, maxBatch := 4 } : PumpConfig)
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P2 buffered message drains before the peer-close terminal"
    (some m1) r1)) && ok
  let r2 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P2 second buffered message drains before terminal"
    (some m2) r2)) && ok
  let r3 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P2 next? returns none once the peer-close terminal is reached"
    none r3)) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P2 peer close exposes the exact CloseInfo"
    (some (.peerClose { code := some 1000, reason := "bye" })) term)) && ok
  let stopOut ← captureEA (Pump.stop pump)
  ok := (← liftIO (checkOkUnit "P2 Pump.stop after peer close succeeds" stopOut)) && ok
  let termAfterStop ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P2 Pump.stop preserves the peer-close terminal"
    (some (.peerClose { code := some 1000, reason := "bye" })) termAfterStop)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P2 Pump.close after peer close is a no-op success"
    closeOut)) && ok
  let termAfterClose ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P2 Pump.close preserves the peer-close terminal"
    (some (.peerClose { code := some 1000, reason := "bye" })) termAfterClose)) && ok
  pure ok

def p2EofProgram (client : Client) (e : CheckExecutor) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 4 } : PumpConfig)
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P2 message before clean EOF is delivered"
    (some (.text "before-eof")) r1)) && ok
  let r2 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P2 next? returns none at clean EOF terminal"
    none r2)) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P2 clean carrier end exposes the eof terminal"
    (some .eof) term)) && ok
  let active ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P2 pumpActive? is false after the eof terminal"
    (active == false))) && ok
  let stopOut ← captureEA (Pump.stop pump)
  ok := (← liftIO (checkOkUnit "P2 Pump.stop after eof succeeds" stopOut)) && ok
  let termAfter ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P2 Pump.stop preserves the eof terminal"
    (some .eof) termAfter)) && ok
  pure ok

def p2FailedProgram (client : Client) (e : CheckExecutor) (gate : Gate) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 4 } : PumpConfig)
  let nextOut ← captureEA (Pump.next? pump)
  let term ← liftIO (terminalOf pump)
  let active ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P2 failed terminal leaves pumpActive? false"
    (active == false))) && ok
  match nextOut with
  | .error error => do
      ok := (← liftIO (checkTrue "P2 failed terminal error is a typed protocol failure"
        (match error with | .protocol _ => true | _ => false))) && ok
      ok := (← liftIO (checkEq "P2 failed terminal exposes the same typed error"
        (some (.failed error)) term)) && ok
      let stopOut ← captureEA (Pump.stop pump)
      ok := (← liftIO (checkOkUnit "P2 Pump.stop after failure succeeds" stopOut)) && ok
      let termAfter ← liftIO (terminalOf pump)
      ok := (← liftIO (checkEq "P2 Pump.stop preserves the failed terminal"
        (some (.failed error)) termAfter)) && ok
      let closeOut ← captureEA (Pump.close pump)
      ok := (← liftIO (checkOkUnit "P2 Pump.close after failure is a no-op success"
        closeOut)) && ok
  | .ok _ => do
      liftIO (reportFailure "P2 failed terminal" "expected error, got a message outcome")
      ok := false
  let closes ← liftIO gate.closes.get
  let log ← liftIO gate.log.get
  ok := (← liftIO (checkEqNat "P2 failed terminal releases the carrier once" 1 closes)) && ok
  ok := (← liftIO (checkEmptyLog "P2 failed terminal writes no frame" log)) && ok
  pure ok

def p2BatchPeerCloseProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (sig : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let m1 : Message := .text "batch-close-one"
  let m2 : Message := .text "batch-close-two"
  let pump ← startPump client e 0 ({ capacity := 8, maxBatch := 4 } : PumpConfig)
  awaitJoin sig
  let first ← captureEA (Pump.nextBatch? pump 4)
  ok := (← liftIO (checkBatchMessages
    "P2 nextBatch? returns buffered messages before the peer-close terminal"
    #[m1, m2] first)) && ok
  let second ← captureEA (Pump.nextBatch? pump 4)
  ok := (← liftIO (checkBatchMessages
    "P2 nextBatch? returns #[] at the peer-close terminal without hanging"
    #[] second)) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P2 nextBatch? terminal? reports the exact peer-close terminal"
    (some (.peerClose { code := some 1000, reason := "batch-close" })) term)) && ok
  let log ← liftIO gate.log.get
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkLogEntries "P2 nextBatch? peer-close echo is written once"
    [ #[closeEchoFrame] ] log)) && ok
  ok := (← liftIO (checkEqNat "P2 nextBatch? peer-close releases the carrier once"
    1 closes)) && ok
  pure ok

def p2BatchFailedProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (sig : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let m1 : Message := .text "batch-fail-one"
  let pump ← startPump client e 0 ({ capacity := 8, maxBatch := 4 } : PumpConfig)
  awaitJoin sig
  let first ← captureEA (Pump.nextBatch? pump 4)
  ok := (← liftIO (checkBatchMessages
    "P2 nextBatch? returns the buffered message before a typed failure terminal"
    #[m1] first)) && ok
  let second ← captureEA (Pump.nextBatch? pump 4)
  let term ← liftIO (terminalOf pump)
  match second with
  | .error error => do
      ok := (← liftIO (checkTrue
        "P2 nextBatch? failure terminal error is a typed protocol failure"
        (match error with | .protocol _ => true | _ => false))) && ok
      ok := (← liftIO (checkEq
        "P2 nextBatch? rethrows the same typed error exposed by terminal?"
        (some (.failed error)) term)) && ok
  | .ok _ => do
      liftIO (reportFailure
        "P2 nextBatch? failure terminal"
        "expected the typed failure error, got a batch")
      ok := false
  let closes ← liftIO gate.closes.get
  let log ← liftIO gate.log.get
  ok := (← liftIO (checkEqNat
    "P2 nextBatch? failure terminal releases the carrier once" 1 closes)) && ok
  ok := (← liftIO (checkEmptyLog
    "P2 nextBatch? failure terminal writes no frame" log)) && ok
  pure ok

def runP2 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let batchOrderOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let frames := concatBytes [
      mustBytes (textFrameBytes "m1"),
      mustBytes (textFrameBytes "m2"),
      mustBytes (textFrameBytes "m3"),
      mustBytes (textFrameBytes "m4"),
      mustBytes (textFrameBytes "m5")]
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P2 nextBatch? order"
      [.raw (.data frames), .parkStop entered observed, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P2 nextBatch? order"
          (p2BatchOrderProgram client e gate entered observed)
  let explicitCapOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let frames := concatBytes [
      mustBytes (textFrameBytes "a1"),
      mustBytes (textFrameBytes "a2"),
      mustBytes (textFrameBytes "a3")]
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P2 explicit nextBatch? cap"
      [.raw (.data frames), .parkStop entered observed, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P2 explicit nextBatch? cap"
          (p2ExplicitCapProgram client e entered observed)
  let nextFifoOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let bin : ByteArray := ByteArray.mk #[0x00, 0xFF, 0x7F]
    let frames := concatBytes [
      mustBytes (textFrameBytes "first"),
      mustBytes (binaryFrameBytes bin),
      mustBytes (pingFrameBytes (ByteArray.mk #[0x70])),
      mustBytes (textFrameBytes "last")]
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P2 next? FIFO"
      [.raw (.data frames), .parkStop entered observed, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P2 next? FIFO"
          (p2NextFifoProgram client e gate entered observed)
  let nextParkOk ← do
    let entered ← newJoinUnit
    let release ← newJoinRead
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P2 next? parks"
      [.park entered release none, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P2 next? parks"
          (p2NextParkProgram client e gate entered release)
  let batchParkOk ← do
    let entered ← newJoinUnit
    let release ← newJoinRead
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P2 nextBatch? parks"
      [.park entered release none, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P2 nextBatch? parks"
          (p2BatchParkProgram client e gate entered release)
  let peerCloseOk ← do
    let f1 := mustBytes (textFrameBytes "one")
    let f2 := mustBytes (textFrameBytes "two")
    let closeF := mustBytes (closeFrameBytes 1000 "bye")
    withClientGate lp e ({} : Config) "P2 peer-close terminal"
      [.raw (.data f1), .raw (.data f2), .raw (.data closeF)]
      fun client gate => do
        let ok ← runProgram lp e "P2 peer-close terminal"
          (p2PeerCloseProgram client e)
        let log ← gate.log.get
        let closes ← gate.closes.get
        let logOk ← checkLogEntries "P2 peer-close echo is written once"
          [ #[closeEchoFrame] ] log
        let closesOk ← checkEqNat "P2 peer-close release count is one" 1 closes
        pure (ok && logOk && closesOk)
  let eofOk ← do
    let f1 := mustBytes (textFrameBytes "before-eof")
    withClientGate lp e ({} : Config) "P2 eof terminal"
      [.raw (.data f1)]
      fun client gate => do
        let ok ← runProgram lp e "P2 eof terminal" (p2EofProgram client e)
        let log ← gate.log.get
        let closes ← gate.closes.get
        let logOk ← checkEmptyLog "P2 eof writes nothing" log
        let closesOk ← checkEqNat "P2 eof releases the carrier once" 1 closes
        pure (ok && logOk && closesOk)
  let failedOk ← do
    let bad : ByteArray :=
      mustBytes (serverFrame { fin := true, opcode := .text, payload := ByteArray.mk #[0xFF] })
    withClientGate lp e ({} : Config) "P2 failed terminal"
      [.raw (.data bad)]
      fun client gate => runProgram lp e "P2 failed terminal"
        (p2FailedProgram client e gate)
  let batchPeerCloseOk ← do
    let sig ← newJoinUnit
    let frames := concatBytes [
      mustBytes (textFrameBytes "batch-close-one"),
      mustBytes (textFrameBytes "batch-close-two")]
    let closeF := mustBytes (closeFrameBytes 1000 "batch-close")
    withClientGate lp e ({} : Config) "P2 nextBatch? peer-close terminal"
      [.raw (.data frames), .rawSignal (.data closeF) sig]
      fun client gate =>
        runProgram lp e "P2 nextBatch? peer-close terminal"
          (p2BatchPeerCloseProgram client e gate sig)
  let batchFailedOk ← do
    let sig ← newJoinUnit
    let bad : ByteArray :=
      mustBytes (serverFrame { fin := true, opcode := .text, payload := ByteArray.mk #[0xFF] })
    withClientGate lp e ({} : Config) "P2 nextBatch? failed terminal"
      [.raw (.data (mustBytes (textFrameBytes "batch-fail-one"))),
       .rawSignal (.data bad) sig]
      fun client gate =>
        runProgram lp e "P2 nextBatch? failed terminal"
          (p2BatchFailedProgram client e gate sig)
  pure (batchOrderOk && explicitCapOk && nextFifoOk && nextParkOk && batchParkOk &&
    peerCloseOk && eofOk && failedOk && batchPeerCloseOk && batchFailedOk)

/-! ## Scenario P3: bounded mailbox backpressure, control processing, and stop -/

def p3BackpressureProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (sig : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 1 } : PumpConfig)
  awaitJoin sig
  let reads ← liftIO gate.postReads.get
  ok := (← liftIO (checkEqNat "P3 backpressure reads stop at capacity plus one held message"
    2 reads)) && ok
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P3 first buffered message delivers FIFO"
    (some (.text "one")) r1)) && ok
  let r2 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P3 freeing one slot delivers the held message second"
    (some (.text "two")) r2)) && ok
  let r3 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P3 the next message is read and delivered after space"
    (some (.text "three")) r3)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P3 backpressure pump closes cleanly" closeOut)) && ok
  pure ok

def p3PingWhileFullProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (sig : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 1 } : PumpConfig)
  awaitJoin sig
  let reads ← liftIO gate.postReads.get
  ok := (← liftIO (checkEqNat "P3 ping while full consumes its read and the held read"
    3 reads)) && ok
  let log ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries "P3 ping while the mailbox is full is answered with a matching pong"
    [ #[{ fin := true, opcode := .pong, payload := ByteArray.mk #[0x70, 0x71] }] ] log)) && ok
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P3 first message is delivered after the pong"
    (some (.text "full-one")) r1)) && ok
  let r2 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P3 the held message follows and the ping is never data"
    (some (.text "full-two")) r2)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P3 ping-full pump closes cleanly" closeOut)) && ok
  pure ok

def p3PeerCloseWhileFullProgram (client : Client) (e : CheckExecutor) (gate : Gate) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 1 } : PumpConfig)
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P3 buffered message drains even though the mailbox was full at close"
    (some (.text "queued")) r1)) && ok
  let r2 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P3 next? returns none after the peer-close terminal"
    none r2)) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P3 peer close while full records the terminal without mailbox room"
    (some (.peerClose { code := some 1000, reason := "full" })) term)) && ok
  let log ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries "P3 peer-close echo is written once while the mailbox was full"
    [ #[closeEchoFrame] ] log)) && ok
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P3 peer close releases the carrier once" 1 closes)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P3 Pump.close after peer close is a no-op success"
    closeOut)) && ok
  let logAfter ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries "P3 no frame is written after the peer-close echo"
    [ #[closeEchoFrame] ] logAfter)) && ok
  let closesAfter ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P3 no second release after peer close" 1 closesAfter)) && ok
  pure ok

def p3StopParkedReadProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 4 } : PumpConfig)
  awaitJoin entered
  let stopsBefore ← liftIO gate.stopsAtRead.get
  ok := (← liftIO (checkStopsUnset "P3 the parked pump read enters with the stop token unset"
    stopsBefore)) && ok
  let stopOut ← captureEA (Pump.stop pump)
  ok := (← liftIO (checkOkUnit "P3 Pump.stop succeeds on a parked read" stopOut)) && ok
  awaitJoin observed
  let woke ← liftIO gate.stopWokeSet.get
  ok := (← liftIO (checkTrue "P3 Pump.stop sets the receive stop token that wakes the parked read"
    (woke.all fun set => set && !woke.isEmpty))) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P3 stop on a parked read exposes the stopped terminal"
    (some .stopped) term)) && ok
  let active ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P3 pumpActive? is false after the stopped child settles"
    (active == false))) && ok
  let reads ← liftIO gate.postReads.get
  let log ← liftIO gate.log.get
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P3 the cancelled parked read is the only carrier read"
    1 reads)) && ok
  ok := (← liftIO (checkEmptyLog "P3 Pump.stop alone writes nothing" log)) && ok
  ok := (← liftIO (checkEqNat "P3 Pump.stop alone releases nothing" 0 closes)) && ok
  let pending ← captureEA (receive? client)
  ok := (← liftIO (checkMsgOpt "P3 no byte is lost: the pending frame is consumed after stop"
    (some (.text "pending")) pending)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P3 Pump.close after stop completes" closeOut)) && ok
  let closesAfter ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P3 Pump.close releases the carrier once" 1 closesAfter)) && ok
  pure ok

def p3StopDropsHeldProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (sig : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 1 } : PumpConfig)
  awaitJoin sig
  let stopOut ← captureEA (Pump.stop pump)
  ok := (← liftIO (checkOkUnit "P3 Pump.stop while holding a message succeeds" stopOut)) && ok
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P3 buffered accepted message still drains after stop"
    (some (.text "accepted")) r1)) && ok
  let r2 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P3 the held-but-unadmitted message is not delivered after stop"
    none r2)) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P3 stop with a held message exposes the stopped terminal"
    (some .stopped) term)) && ok
  let reads ← liftIO gate.postReads.get
  ok := (← liftIO (checkEqNat "P3 no further read occurs after stop drops the held message"
    2 reads)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P3 Pump.close after held-message stop completes" closeOut)) && ok
  pure ok

def p3StopWakesWaitersProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 2 } : PumpConfig)
  awaitJoin entered
  let tNext ← LeanIn.Task.MonadAsync.spawn (captureEA (Pump.next? pump))
  let tBatch ← LeanIn.Task.MonadAsync.spawn (captureEA (Pump.nextBatch? pump 2))
  yieldBarrier
  let stopOut ← captureEA (Pump.stop pump)
  ok := (← liftIO (checkOkUnit "P3 Pump.stop wakes parked delivery waiters" stopOut)) && ok
  awaitJoin observed
  let nextResult ← LeanIn.Task.MonadAwait.await tNext
  let batchResult ← LeanIn.Task.MonadAwait.await tBatch
  ok := (← liftIO (checkMsgOpt "P3 stop wakes a parked next? with none"
    none nextResult)) && ok
  ok := (← liftIO (checkBatchMessages "P3 stop wakes a parked nextBatch? with #[]"
    #[] batchResult)) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P3 stop-woken waiters observe the stopped terminal"
    (some .stopped) term)) && ok
  let active ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P3 pumpActive? is false after stop wakes waiters"
    (active == false))) && ok
  let reads ← liftIO gate.postReads.get
  let log ← liftIO gate.log.get
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P3 stop-woken waiters perform no further read" 1 reads)) && ok
  ok := (← liftIO (checkEmptyLog "P3 stop-woken waiters write nothing" log)) && ok
  ok := (← liftIO (checkEqNat "P3 stop-woken waiters release nothing" 0 closes)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P3 Pump.close after stop-woken waiters completes"
    closeOut)) && ok
  pure ok

def runP3 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let backpressureOk ← do
    let sig ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P3 backpressure"
      [.raw (.data (mustBytes (textFrameBytes "one"))),
       .rawSignal (.data (mustBytes (textFrameBytes "two"))) sig,
       .raw (.data (mustBytes (textFrameBytes "three"))),
       .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P3 backpressure"
          (p3BackpressureProgram client e gate sig)
  let pingFullOk ← do
    let sig ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    let pingBytes := mustBytes (pingFrameBytes (ByteArray.mk #[0x70, 0x71]))
    withClientGate lp e ({} : Config) "P3 ping while full"
      [.raw (.data (mustBytes (textFrameBytes "full-one"))),
       .raw (.data pingBytes),
       .rawSignal (.data (mustBytes (textFrameBytes "full-two"))) sig,
       .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P3 ping while full"
          (p3PingWhileFullProgram client e gate sig)
  let peerCloseFullOk ← do
    let closeF := mustBytes (closeFrameBytes 1000 "full")
    withClientGate lp e ({} : Config) "P3 peer close while full"
      [.raw (.data (mustBytes (textFrameBytes "queued"))),
       .raw (.data closeF)]
      fun client gate =>
        runProgram lp e "P3 peer close while full"
          (p3PeerCloseWhileFullProgram client e gate)
  let stopParkedOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P3 stop parked read"
      [.parkStop entered observed,
       .raw (.data (mustBytes (textFrameBytes "pending"))),
       .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P3 stop parked read"
          (p3StopParkedReadProgram client e gate entered observed)
  let stopHeldOk ← do
    let sig ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P3 stop drops held message"
      [.raw (.data (mustBytes (textFrameBytes "accepted"))),
       .rawSignal (.data (mustBytes (textFrameBytes "held"))) sig,
       .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P3 stop drops held message"
          (p3StopDropsHeldProgram client e gate sig)
  let stopWaitersOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P3 stop wakes parked waiters"
      [.parkStop entered observed, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P3 stop wakes parked waiters"
          (p3StopWakesWaitersProgram client e gate entered observed)
  pure (backpressureOk && pingFullOk && peerCloseFullOk && stopParkedOk && stopHeldOk &&
    stopWaitersOk)

/-! ## Scenario P4: keepalive pings -/

def p4KeepaliveProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0
    ({ capacity := 4, pingInterval := some (offsetOf 50) } : PumpConfig)
  awaitJoin entered
  let bounds ← liftIO gate.bounds.get
  ok := (← liftIO (checkBounds "P4 every keepalive pump read carries the relative interval"
    [some 50, some 50, some 50] bounds)) && ok
  let stops ← liftIO gate.stopsAtRead.get
  ok := (← liftIO (checkStopsUnset "P4 every keepalive pump read enters with an unset stop token"
    stops)) && ok
  let log ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries
    "P4 keepalive expiry sends exactly one ping with the default payload"
    [ #[{ fin := true, opcode := .ping, payload := utf8 "keepalive" }] ] log)) && ok
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P4 data arriving after the keepalive ping is delivered normally"
    (some (.text "after-keepalive")) r1)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P4 keepalive pump closes cleanly" closeOut)) && ok
  pure ok

def p4CustomPingProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) (payload : ByteArray) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0
    ({ capacity := 4, pingInterval := some (offsetOf 60),
       pingPayload := payload } : PumpConfig)
  awaitJoin entered
  let bounds ← liftIO gate.bounds.get
  ok := (← liftIO (checkBounds
    "P4 custom keepalive reads carry the configured relative interval"
    [some 60, some 60, some 60] bounds)) && ok
  let stops ← liftIO gate.stopsAtRead.get
  ok := (← liftIO (checkStopsUnset
    "P4 custom keepalive reads enter with an unset stop token" stops)) && ok
  let log ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries
    "P4 custom keepalive expiry sends exactly one ping carrying the custom payload"
    [ #[{ fin := true, opcode := .ping, payload := payload }] ] log)) && ok
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt
    "P4 data arriving after the custom-payload keepalive is delivered normally"
    (some (.text "after-custom-ping")) r1)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P4 custom-ping keepalive pump closes cleanly"
    closeOut)) && ok
  pure ok

def p4NoIntervalProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 4, pingInterval := none } : PumpConfig)
  awaitJoin entered
  let bounds ← liftIO gate.bounds.get
  ok := (← liftIO (checkBounds "P4 pingInterval none issues receives with no relative deadline"
    [none] bounds)) && ok
  let stops ← liftIO gate.stopsAtRead.get
  ok := (← liftIO (checkStopsUnset "P4 no-interval read enters with an unset stop token"
    stops)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P4 no-interval pump closes cleanly" closeOut)) && ok
  pure ok

def p4PingFailureProgram (client : Client) (e : CheckExecutor) (gate : Gate) : EA Bool := do
  let mut ok := true
  let expected : Error := .transport (.sendFailed "scripted write failure")
  let pump ← startPump client e 0
    ({ capacity := 4, pingInterval := some (offsetOf 25),
       pingPayload := ByteArray.mk #[0x41, 0x42] } : PumpConfig)
  let nextOut ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkErrorEq
    "P4 a keepalive ping write failure ends next? with the typed transport failure"
    expected nextOut)) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P4 a keepalive ping write failure exposes the failed terminal"
    (some (.failed expected)) term)) && ok
  let active ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P4 failed keepalive ping leaves pumpActive? false"
    (active == false))) && ok
  let bounds ← liftIO gate.bounds.get
  ok := (← liftIO (checkBounds "P4 the failed keepalive read carried the configured interval"
    [some 25] bounds)) && ok
  let log ← liftIO gate.log.get
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEmptyLog "P4 a failed ping write logs no frame" log)) && ok
  ok := (← liftIO (checkEqNat "P4 a failed ping write releases the carrier once"
    1 closes)) && ok
  let stopOut ← captureEA (Pump.stop pump)
  ok := (← liftIO (checkOkUnit "P4 Pump.stop after keepalive failure succeeds" stopOut)) && ok
  let termAfterStop ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P4 Pump.stop preserves the failed terminal"
    (some (.failed expected)) termAfterStop)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P4 Pump.close after keepalive failure is a no-op success"
    closeOut)) && ok
  let closesAfter ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P4 no second release after keepalive failure" 1 closesAfter)) && ok
  pure ok

def p4PongConsumedProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 4, pingInterval := none } : PumpConfig)
  awaitJoin entered
  let log ← liftIO gate.log.get
  ok := (← liftIO (checkEmptyLog "P4 a peer pong is consumed silently with no write" log)) && ok
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P4 the text after a pong is delivered first"
    (some (.text "after-pong-one")) r1)) && ok
  let r2 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P4 the second text follows the silently consumed pong"
    (some (.text "after-pong-two")) r2)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P4 pong pump closes cleanly" closeOut)) && ok
  pure ok

def runP4 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let keepaliveOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P4 keepalive ping"
      [.raw (.deadline),
       .raw (.data (mustBytes (textFrameBytes "after-keepalive"))),
       .parkStop entered observed,
       .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P4 keepalive ping"
          (p4KeepaliveProgram client e gate entered observed)
  let customPingOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    let payload : ByteArray := ByteArray.mk #[0x43, 0x55, 0x53, 0x54]
    withClientGate lp e ({} : Config) "P4 custom ping payload keepalive"
      [.raw (.deadline),
       .raw (.data (mustBytes (textFrameBytes "after-custom-ping"))),
       .parkStop entered observed,
       .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P4 custom ping payload keepalive"
          (p4CustomPingProgram client e gate entered observed payload)
  let noIntervalOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P4 no keepalive interval"
      [.parkStop entered observed, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P4 no keepalive interval"
          (p4NoIntervalProgram client e gate entered observed)
  let pingFailureOk ← do
    withClientGate lp e ({} : Config) "P4 keepalive write failure"
      [.raw (.deadline)]
      fun client gate => do
        gate.failWriteAt.set (some 0)
        runProgram lp e "P4 keepalive write failure"
          (p4PingFailureProgram client e gate)
  let pongOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    let pongBytes := mustBytes (pongFrameBytes (ByteArray.mk #[0x99]))
    let frames := concatBytes [
      pongBytes,
      mustBytes (textFrameBytes "after-pong-one"),
      mustBytes (textFrameBytes "after-pong-two")]
    withClientGate lp e ({} : Config) "P4 peer pong consumed"
      [.raw (.data frames), .parkStop entered observed, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P4 peer pong consumed"
          (p4PongConsumedProgram client e gate entered observed)
  pure (keepaliveOk && customPingOk && noIntervalOk && pingFailureOk && pongOk)

/-! ## Scenario P5: Pump.close, stop-before-close, and idempotence -/

def p5StopAloneProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 4 } : PumpConfig)
  awaitJoin entered
  let stopOut ← captureEA (Pump.stop pump)
  ok := (← liftIO (checkOkUnit "P5 Pump.stop succeeds on a parked pump" stopOut)) && ok
  awaitJoin observed
  yieldBarrier
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P5 Pump.stop alone exposes the stopped terminal"
    (some .stopped) term)) && ok
  let active ← liftBase (pumpActive? client)
  let ended ← liftBase (ended? client)
  let closed ← liftBase (closed? client)
  let localSet ← liftBase (localClose? client)
  ok := (← liftIO (checkTrue "P5 Pump.stop alone leaves pumpActive? false"
    (active == false))) && ok
  ok := (← liftIO (checkTrue "P5 Pump.stop alone leaves the client not ended"
    (ended == false))) && ok
  ok := (← liftIO (checkTrue "P5 Pump.stop alone leaves the client not closed"
    (closed == false))) && ok
  ok := (← liftIO (checkTrue "P5 Pump.stop alone leaves localClose unset"
    (localSet == false))) && ok
  let log ← liftIO gate.log.get
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEmptyLog "P5 Pump.stop alone writes no close frame" log)) && ok
  ok := (← liftIO (checkEqNat "P5 Pump.stop alone releases nothing" 0 closes)) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P5 Pump.close after Pump.stop completes" closeOut)) && ok
  let logAfter ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries "P5 close after stop writes the close frame once"
    [ #[closeClientFrame] ] logAfter)) && ok
  let closesAfter ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P5 close after stop releases the carrier once"
    1 closesAfter)) && ok
  pure ok

def p5CloseProgram (client : Client) (e : CheckExecutor) (gate : Gate)
    (entered observed : LeanIn.Task.Join Unit) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 4 } : PumpConfig)
  awaitJoin entered
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P5 Pump.close stops the pump and closes the client"
    closeOut)) && ok
  let wakeWrites ← liftIO gate.writesAtStopWake.get
  ok := (← liftIO (checkEq "P5 no close frame is written before the stop wakes the pump"
    (some 0) wakeWrites)) && ok
  let log ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries "P5 Pump.close writes exactly one close frame after stopping"
    [ #[closeClientFrame] ] log)) && ok
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P5 Pump.close releases the carrier once" 1 closes)) && ok
  let active ← liftBase (pumpActive? client)
  let ended ← liftBase (ended? client)
  let closed ← liftBase (closed? client)
  ok := (← liftIO (checkTrue "P5 Pump.close leaves pumpActive? false"
    (active == false))) && ok
  ok := (← liftIO (checkTrue "P5 Pump.close leaves ended? true" ended)) && ok
  ok := (← liftIO (checkTrue "P5 Pump.close leaves closed? true" closed)) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P5 Pump.close preserves the stopped terminal"
    (some .stopped) term)) && ok
  let r1 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P5 Pump.close does not lose the first buffered pump message"
    (some (.text "buffered-one")) r1)) && ok
  let r2 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P5 Pump.close does not lose the second buffered pump message"
    (some (.text "buffered-two")) r2)) && ok
  let r3 ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P5 buffered pump messages are not duplicated after none"
    none r3)) && ok
  let secondClose ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P5 a second Pump.close is a no-op" secondClose)) && ok
  let clientClose ← captureEA (close client)
  ok := (← liftIO (checkOkUnit "P5 Client.close after Pump.close is a no-op"
    clientClose)) && ok
  let logAfter ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries "P5 repeated closes write no further frame"
    [ #[closeClientFrame] ] logAfter)) && ok
  let closesAfter ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P5 repeated closes release nothing further"
    1 closesAfter)) && ok
  pure ok

def p5PeerCloseIdempotentProgram (client : Client) (e : CheckExecutor) (gate : Gate) : EA Bool := do
  let mut ok := true
  let pump ← startPump client e 0 ({ capacity := 4 } : PumpConfig)
  let nextOut ← captureEA (Pump.next? pump)
  ok := (← liftIO (checkMsgOpt "P5 pump ended on peer close yields none from next?"
    none nextOut)) && ok
  let term ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTerminal "P5 pump ended on peer close exposes the peer-close terminal"
    (some (.peerClose { code := some 1000, reason := "peer-gone" })) term)) && ok
  let activeBefore ← liftBase (pumpActive? client)
  ok := (← liftIO (checkTrue "P5 peer close ends pumpActive? before Pump.close"
    (activeBefore == false))) && ok
  let closeOut ← captureEA (Pump.close pump)
  ok := (← liftIO (checkOkUnit "P5 Pump.close after peer close is an idempotent success"
    closeOut)) && ok
  let log ← liftIO gate.log.get
  ok := (← liftIO (checkLogEntries
    "P5 Pump.close after peer close writes no second close frame"
    [ #[closeEchoFrame] ] log)) && ok
  let closes ← liftIO gate.closes.get
  ok := (← liftIO (checkEqNat "P5 Pump.close after peer close releases nothing further"
    1 closes)) && ok
  let ended ← liftBase (ended? client)
  let closed ← liftBase (closed? client)
  let termAfter ← liftIO (terminalOf pump)
  ok := (← liftIO (checkTrue "P5 Pump.close after peer close leaves ended? true" ended)) && ok
  ok := (← liftIO (checkTrue "P5 Pump.close after peer close leaves closed? true" closed)) && ok
  ok := (← liftIO (checkTerminal "P5 Pump.close after peer close preserves the terminal"
    (some (.peerClose { code := some 1000, reason := "peer-gone" })) termAfter)) && ok
  let secondClose ← captureEA (Pump.close pump)
  let secondClientClose ← captureEA (close client)
  ok := (← liftIO (checkOkUnit "P5 repeated Pump.close after peer close is a no-op"
    secondClose)) && ok
  ok := (← liftIO (checkOkUnit "P5 repeated Client.close after peer close is a no-op"
    secondClientClose)) && ok
  let logAfter ← liftIO gate.log.get
  let closesAfter ← liftIO gate.closes.get
  ok := (← liftIO (checkLogEntries "P5 repeated closes after peer close write nothing"
    [ #[closeEchoFrame] ] logAfter)) && ok
  ok := (← liftIO (checkEqNat "P5 repeated closes after peer close release nothing"
    1 closesAfter)) && ok
  pure ok

def runP5 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let stopAloneOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    withClientGate lp e ({} : Config) "P5 stop alone"
      [.parkStop entered observed, .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P5 stop alone"
          (p5StopAloneProgram client e gate entered observed)
  let closeOk ← do
    let entered ← newJoinUnit
    let observed ← newJoinUnit
    let peerClose := mustBytes (closeFrameBytes 1000 "")
    let frames := concatBytes [
      mustBytes (textFrameBytes "buffered-one"),
      mustBytes (textFrameBytes "buffered-two")]
    withClientGate lp e ({} : Config) "P5 Pump.close stop-before-close"
      [.raw (.data frames),
       .parkStop entered observed,
       .raw (.data peerClose)]
      fun client gate =>
        runProgram lp e "P5 Pump.close stop-before-close"
          (p5CloseProgram client e gate entered observed)
  let peerCloseOk ← do
    let closeF := mustBytes (closeFrameBytes 1000 "peer-gone")
    withClientGate lp e ({} : Config) "P5 Pump.close after peer close"
      [.raw (.data closeF)]
      fun client gate =>
        runProgram lp e "P5 Pump.close after peer close"
          (p5PeerCloseIdempotentProgram client e gate)
  pure (stopAloneOk && closeOk && peerCloseOk)

end PumpContract

open PumpContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let ok ← LeanIn.Runtime.withCarrierLoop fun lp => do
    let p1 ← runP1 lp executor
    let p2 ← runP2 lp executor
    let p3 ← runP3 lp executor
    let p4 ← runP4 lp executor
    let p5 ← runP5 lp executor
    pure (p1 && p2 && p3 && p4 && p5)
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "Pump contract: all assertions passed"
    pure 0
  else do
    IO.println "Pump contract: at least one assertion failed"
    pure 1

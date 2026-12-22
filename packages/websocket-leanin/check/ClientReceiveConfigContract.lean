/-
  Additive `WebSocketLeanin` config, outbound fragmentation and limit, batch receive, message
  views, and retained-offset `Socket` stream views.

  Actor: the `websocket-leanin` check, as a caller of the public `WebSocketLeanin.Config`,
  `Client`, and `Socket` APIs over a client built through the public test seam
  `WebSocketLeanin.InternalTesting.clientFromTakeover` with a scripted in-memory
  `TransportLeanin.Link` and a `HarnessClock` at a fixed virtual instant.

  Boundary: the additive defaulted `Config` fields and `SendQueueConfig` alias; public `Client`
  operations (`socketWriteChunkBytes`, `sendText`/`sendBinary` under fragmentation and
  `maxOutboundMessageBytes`, `receiveBatch?`/`receiveBatchWith?`, `receiveView?`/
  `receiveViewWith?`); the public `Socket` defaulted `retained` field, `readView?`/`readWithView?`,
  and `Socket.write` under `socketWriteChunkBytes`.

  Given: a fresh scripted in-memory `TransportLeanin.Link` per case with a fixed
  `HTTP/1.1 101 Switching Protocols` response, optional server frames prefetched after the head
  or served from a read queue, a write log, a post-handoff read count, and a release count.
  Server frames are built with `Http.WebSocket.encodeServer`/`closeFrame`; client frames are
  observed by decoding recorded writes with `Http.WebSocket.decodeClient`. Parked reads use
  loop-native `LeanIn.Task.Join` cells. No socket, loopback peer process, public network,
  wall-clock sleep, or watchdog is used.

  When: scenarios G1-G5 over those boundaries, each asserting parsed frames, decoded views,
  message sequences, typed errors, read/write logs, and read counts.

  Then: all assertions the cases describe hold and every path releases read admission; one
  `PASS` or `FAIL` line is printed per assertion and the process exits nonzero on any failure.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/ClientReceiveConfigContract.lean
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex

open WebSocketLeanin

namespace ClientReceiveConfigContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def runStreamEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync StreamError α) : IO (Except StreamError α) :=
  LeanIn.Runtime.runOn lp e program

def runTransportEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : TransportLeanin.EA α) :
    IO (Except TransportLeanin.Error α) :=
  LeanIn.Runtime.runOn lp e program

def liftIOE {ε α : Type} (action : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def ioEA {α : Type} (action : IO α) : EA α :=
  liftIOE (ε := Error) action

def captureEA {α : Type} (action : EA α) : EA (Except Error α) := do
  try
    let value ← action
    pure (.ok value)
  catch error => pure (.error error)

def awaitJoin {ε α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync
    ⟨fun k ctx =>
      (LeanIn.Task.Async.await (⟨cell, ctx.cancel⟩ : LeanIn.Task.Task α)).step k ctx⟩

def resolveJoin {ε α : Type} (cell : LeanIn.Task.Join α) (value : α) :
    LeanIn.Task.EAsync ε Unit := do
  let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
    LeanIn.Task.EAsync ε (LeanIn.Task.Item → BaseIO Unit))
  liftIOE (ε := ε) (LeanIn.Task.Join.resolveFirst cell push value)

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

def utf8 (text : String) : ByteArray := text.toUTF8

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

def checkBytesEqQuiet (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"byte contents differ (expected {expected.size} octets, got {actual.size})"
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

def describeMessageView : Http.WebSocket.MessageView → String
  | .text value => s!"text {reprStr value}"
  | .binary view => s!"binary {describeBytes view.toByteArray}"
  | .close code reason => s!"close {reprStr code} {reprStr reason}"

def checkMessagesEq (label : String) (expected actual : Array Message) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"expected {describeMessages expected}, got {describeMessages actual}"
    pure false

def checkMessageViewEq (label : String) (expected actual : Http.WebSocket.MessageView) :
    IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"expected {describeMessageView expected}, got {describeMessageView actual}"
    pure false

def checkOptMessageViewEq (label : String)
    (expected : Option Http.WebSocket.MessageView)
    (outcome : Except Error (Option Http.WebSocket.MessageView)) : IO Bool :=
  match outcome with
  | .ok (some view) =>
      match expected with
      | some expectedView => checkMessageViewEq label expectedView view
      | none => do
          reportFailure label s!"expected none, got {describeMessageView view}"
          pure false
  | .ok none =>
      match expected with
      | none => do
          IO.println s!"PASS {label}"
          pure true
      | some expectedView => do
          reportFailure label s!"expected {describeMessageView expectedView}, got none"
          pure false
  | .error error => do
      reportFailure label s!"expected a view, got error {reprStr error}"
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
      reportFailure label s!"expected a message, got error {reprStr error}"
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

def checkOkNat (label : String) (expected : Nat) (outcome : Except StreamError Nat) :
    IO Bool :=
  match outcome with
  | .ok actual => checkEqNat label expected actual
  | .error error => do
      reportFailure label s!"expected {expected}, got error {reprStr error}"
      pure false

def extractView (outcome : Except StreamError (Option Http.WebSocket.ByteView)) :
    Option Http.WebSocket.ByteView :=
  match outcome with
  | .ok (some view) => some view
  | _ => none

def checkStreamViewBytes (label : String) (expected : ByteArray)
    (outcome : Except StreamError (Option Http.WebSocket.ByteView)) : IO Bool :=
  match outcome with
  | .ok (some view) => checkBytesEq label expected view.toByteArray
  | .ok none => do
      reportFailure label
        s!"expected view {describeBytes expected}, got end of stream"
      pure false
  | .error error => do
      reportFailure label
        s!"expected view {describeBytes expected}, got error {reprStr error}"
      pure false

def checkStreamViewNone (label : String)
    (outcome : Except StreamError (Option Http.WebSocket.ByteView)) : IO Bool :=
  match outcome with
  | .ok none => do
      IO.println s!"PASS {label}"
      pure true
  | .ok (some view) => do
      reportFailure label
        s!"expected end of stream, got view {describeBytes view.toByteArray}"
      pure false
  | .error error => do
      reportFailure label s!"expected end of stream, got error {reprStr error}"
      pure false

def checkStreamProtocol (label : String) (expected : String)
    (outcome : Except StreamError (Option Http.WebSocket.ByteView)) : IO Bool :=
  match outcome with
  | .error (.protocol message) => checkEq label expected message
  | .ok (some view) => do
      reportFailure label
        s!"expected .protocol {reprStr expected}, got view {describeBytes view.toByteArray}"
      pure false
  | .ok none => do
      reportFailure label s!"expected .protocol {reprStr expected}, got end of stream"
      pure false
  | .error error => do
      reportFailure label
        s!"expected .protocol {reprStr expected}, got error {reprStr error}"
      pure false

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

/-! ## Scripted in-memory carrier -/

structure Gate where
  hc : LeanIn.Runtime.HarnessClock
  response : ByteArray
  queue : IO.Ref (List TransportLeanin.RawRead)
  log : IO.Ref (List ByteArray)
  calls : IO.Ref Nat
  postReads : IO.Ref Nat
  closes : IO.Ref Nat
  stopAware : Bool
  parkEntered : Option (LeanIn.Task.Join Unit)
  parkRelease : Option (LeanIn.Task.Join TransportLeanin.RawRead)

def freshStop : IO (LeanIn.Task.Join Unit × LeanIn.Task.Cancel) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure (cell, token)

def makeControls (stopped : Bool) (deadlineMs : Option Nat) : IO ReceiveControls := do
  let (cell, token) ← freshStop
  if stopped then
    BaseIO.toIO (LeanIn.Task.Cancel.set token)
  else
    pure ()
  let readDeadline ←
    match deadlineMs with
    | none => pure none
    | some ms => pure (some (Std.Time.Millisecond.Offset.ofNat ms))
  pure { stop := { cell, token }, readDeadline }

def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

def newGate (prefetch : ByteArray) (queue : List TransportLeanin.RawRead := [])
    (stopAware : Bool := false) (park : Bool := false) : IO Gate := do
  let hc ← LeanIn.Runtime.HarnessClock.new
  let head := utf8 switchingHead
  let response := head ++ prefetch
  let queueRef ← IO.mkRef queue
  let log ← IO.mkRef ([] : List ByteArray)
  let calls ← IO.mkRef (0 : Nat)
  let postReads ← IO.mkRef (0 : Nat)
  let closes ← IO.mkRef (0 : Nat)
  let (parkEntered, parkRelease) ←
    if park then do
      let entered ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
      let release ←
        (LeanIn.Task.Join.new : IO (LeanIn.Task.Join TransportLeanin.RawRead))
      pure (some entered, some release)
    else
      pure (none, none)
  pure ⟨hc, response, queueRef, log, calls, postReads, closes, stopAware,
    parkEntered, parkRelease⟩

def serveRead (gate : Gate) (controls : TransportLeanin.Controls) :
    TransportLeanin.EA TransportLeanin.RawRead := do
  let stopped ←
    if gate.stopAware then
      liftIOE (ε := TransportLeanin.Error)
        (BaseIO.toIO (LeanIn.Task.Cancel.isSet controls.stop.token))
    else
      pure false
  if stopped then
    pure (.stopped : TransportLeanin.RawRead)
  else do
    let queue ← liftIOE (ε := TransportLeanin.Error) gate.queue.get
    match queue with
    | [] => pure (.eof : TransportLeanin.RawRead)
    | raw :: rest => do
        liftIOE (ε := TransportLeanin.Error) (gate.queue.set rest)
        pure raw

def gateRead (gate : Gate) (controls : TransportLeanin.Controls) :
    TransportLeanin.EA TransportLeanin.RawRead := do
  let n ← liftIOE (ε := TransportLeanin.Error)
    (gate.calls.modifyGet fun n => (n, n + 1))
  if n == 0 then
    pure (.data gate.response)
  else do
    liftIOE (ε := TransportLeanin.Error)
      (gate.postReads.modify fun m => m + 1)
    match gate.parkEntered, gate.parkRelease with
    | some entered, some release =>
        if n == 1 then do
          resolveJoin (ε := TransportLeanin.Error) entered ()
          let raw ← awaitJoin (ε := TransportLeanin.Error) release
          pure raw
        else
          serveRead gate controls
    | _, _ => serveRead gate controls

def gateLink (gate : Gate) : TransportLeanin.Link :=
  { read := fun controls () => gateRead gate controls
    write := fun _ bytes => do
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
    { scheme := "http", host := "127.0.0.1", port := some 9,
      path := "/client-receive-config" }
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
                  pure (.ok takeover)

def withClient (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (config : Config) (prefetch : ByteArray) (label : String)
    (body : Client → Gate → IO Bool)
    (queue : List TransportLeanin.RawRead := []) (stopAware : Bool := false)
    (park : Bool := false) : IO Bool := do
  let gate ← newGate prefetch queue stopAware park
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

/-! ## Scenario G1: config defaults and alias -/

def runG1 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let defaults : Config := {}
  let mut ok := true
  ok := (← checkEqNat "G1 default outboundFragmentBytes is 0"
    0 defaults.outboundFragmentBytes) && ok
  ok := (← checkEq "G1 default maxOutboundMessageBytes is none"
    (none : Option Nat) defaults.maxOutboundMessageBytes) && ok
  ok := (← checkEqNat "G1 default socketWriteChunkBytes is 1048576"
    1048576 defaults.socketWriteChunkBytes) && ok
  ok := (← checkEq "G1 default writeQueue equals the empty SendQueueConfig"
    ({} : SendQueueConfig) defaults.writeQueue) && ok
  let queueDefaults : SendQueueConfig := defaults.writeQueue
  ok := (← checkEqNat "G1 SendQueueConfig maxQueuedMessages is 256"
    256 queueDefaults.maxQueuedMessages) && ok
  ok := (← checkEqNat "G1 SendQueueConfig maxQueuedBytes is 1048576"
    1048576 queueDefaults.maxQueuedBytes) && ok
  ok := (← checkEqNat "G1 SendQueueConfig maxBatchMessages is 32"
    32 queueDefaults.maxBatchMessages) && ok
  ok := (← checkEqNat "G1 SendQueueConfig maxBatchBytes is 1048576"
    1048576 queueDefaults.maxBatchBytes) && ok
  ok := (← checkTrue "G1 SendQueueConfig coalesce is true"
    queueDefaults.coalesce) && ok
  ok := (← checkEq "G1 SendQueueConfig unfolds to the shared Http.WebSocket alias"
    ({} : Http.WebSocket.SendQueueConfig) queueDefaults) && ok
  ok := (← checkEqNat "G1 existing maxMessageBytes is 1048576"
    1048576 defaults.maxMessageBytes) && ok
  ok := (← checkEqNat "G1 existing maxMessageFragments is 65536"
    65536 defaults.maxMessageFragments) && ok
  ok := (← checkEq "G1 existing subprotocol is none"
    (none : Option String) defaults.subprotocol) && ok
  ok := (← checkEq "G1 existing closeTimeout is none"
    (none : Option Std.Time.Millisecond.Offset) defaults.closeTimeout) && ok
  ok := (← checkEqNat "G1 Socket.writeFrameBytes is 1048576"
    1048576 Socket.writeFrameBytes) && ok
  let overridden : Config :=
    { defaults with
      writeQueue := { maxQueuedMessages := 9, coalesce := false }
      outboundFragmentBytes := 7
      maxOutboundMessageBytes := some 12
      socketWriteChunkBytes := 33 }
  ok := (← checkEqNat "G1 overriding outboundFragmentBytes keeps its value"
    7 overridden.outboundFragmentBytes) && ok
  ok := (← checkEq "G1 overriding maxOutboundMessageBytes keeps its value"
    (some 12) overridden.maxOutboundMessageBytes) && ok
  ok := (← checkEqNat "G1 overriding socketWriteChunkBytes keeps its value"
    33 overridden.socketWriteChunkBytes) && ok
  ok := (← checkEqNat "G1 overriding writeQueue keeps its maxQueuedMessages"
    9 overridden.writeQueue.maxQueuedMessages) && ok
  ok := (← checkTrue "G1 overriding writeQueue keeps its coalesce"
    (overridden.writeQueue.coalesce == false)) && ok
  ok := (← checkEqNat "G1 overriding additive fields preserves maxMessageBytes"
    1048576 overridden.maxMessageBytes) && ok
  ok := (← checkEqNat "G1 overriding additive fields preserves maxMessageFragments"
    65536 overridden.maxMessageFragments) && ok
  let defaultAccessor ← withClient lp e defaults (ByteArray.empty) "G1 default accessor"
    fun client _ => do
      checkEqNat "G1 default client reports socketWriteChunkBytes 1048576"
        1048576 (socketWriteChunkBytes client)
  let configuredAccessor ← withClient lp e overridden (ByteArray.empty)
    "G1 configured accessor"
    fun client _ => do
      checkEqNat "G1 configured client reports its socketWriteChunkBytes"
        33 (socketWriteChunkBytes client)
  pure (ok && defaultAccessor && configuredAccessor)

/-! ## Scenario G2: fragmentation, one-write encoding, and outbound limit -/

structure ParkedCloseLimit where
  closeOutcome : Except Error Unit
  overLimit : Except Error Unit
  underLimit : Except Error Unit

def parkedCloseLimitProgram (client : Client) (entered : LeanIn.Task.Join Unit)
    (release : LeanIn.Task.Join TransportLeanin.RawRead) : EA ParkedCloseLimit := do
  let peerClose ←
    match closeFrameBytes 1000 "" with
    | .ok bytes => pure bytes
    | .error message => throw (.protocol message)
  let task ← LeanIn.Task.MonadAsync.spawn (captureEA (close client))
  awaitJoin (ε := Error) entered
  let over ← captureEA (sendText client "hello")
  let under ← captureEA (sendBinary client (utf8 "x"))
  resolveJoin (ε := Error) release (TransportLeanin.RawRead.data peerClose)
  let closeOutcome ← LeanIn.Task.MonadAwait.await task
  pure ⟨closeOutcome, over, under⟩

def runG2 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let payload10 : ByteArray :=
    ByteArray.mk #[0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xA0]
  let payload8 : ByteArray :=
    ByteArray.mk #[0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08]
  let payload5 : ByteArray := ByteArray.mk #[0x11, 0x12, 0x13, 0x14, 0x15]
  let payload4 : ByteArray := ByteArray.mk #[0x21, 0x22, 0x23, 0x24]
  let payload2 : ByteArray := ByteArray.mk #[0x31, 0x32]
  let textBytes := "aébb".toUTF8
  let defaultOk ← withClient lp e ({} : Config) (ByteArray.empty)
    "G2 default single-frame" fun client gate => do
      let mut ok := true
      ok := (← checkOkUnit "G2 default sendText succeeds"
        (← runEA lp e (sendText client "hello"))) && ok
      ok := (← checkOkUnit "G2 default sendBinary succeeds"
        (← runEA lp e (sendBinary client payload4))) && ok
      let log ← gate.log.get
      ok := (← checkLogEntries "G2 default sends write one frame each"
        [ #[{ fin := true, opcode := .text, payload := utf8 "hello" }],
          #[{ fin := true, opcode := .binary, payload := payload4 }] ] log) && ok
      pure ok
  let fragmentOk ← withClient lp e
    ({ outboundFragmentBytes := 3 } : Config) (ByteArray.empty)
    "G2 fragmentation" fun client gate => do
      let mut ok := true
      ok := (← checkOkUnit "G2 fragmented sendBinary 10 bytes succeeds"
        (← runEA lp e (sendBinary client payload10))) && ok
      ok := (← checkOkUnit "G2 fragmented sendText split inside UTF-8 succeeds"
        (← runEA lp e (sendText client "aébb"))) && ok
      ok := (← checkOkUnit "G2 sendBinary at the fragment bound succeeds"
        (← runEA lp e (sendBinary client (payload4.extract 0 3)))) && ok
      let log ← gate.log.get
      let expected10 : Array Http.WebSocket.Frame := #[
        { fin := false, opcode := .binary, payload := payload10.extract 0 3 },
        { fin := false, opcode := .continuation, payload := payload10.extract 3 6 },
        { fin := false, opcode := .continuation, payload := payload10.extract 6 9 },
        { fin := true, opcode := .continuation, payload := payload10.extract 9 10 }]
      let expectedText : Array Http.WebSocket.Frame := #[
        { fin := false, opcode := .text, payload := textBytes.extract 0 3 },
        { fin := true, opcode := .continuation, payload := textBytes.extract 3 5 }]
      let expectedSmall : Array Http.WebSocket.Frame := #[
        { fin := true, opcode := .binary, payload := payload4.extract 0 3 }]
      ok := (← checkLogEntries "G2 fragmented sends are one carrier write each"
        [expected10, expectedText, expectedSmall] log) && ok
      let reassembled := concatBytes (expected10.toList.map fun frame => frame.payload)
      ok := (← checkBytesEq "G2 fragmented binary payloads commute to the original"
        payload10 reassembled) && ok
      let reassembledText := concatBytes (expectedText.toList.map fun frame => frame.payload)
      ok := (← checkBytesEq "G2 fragmented text payloads commute to the original UTF-8"
        textBytes reassembledText) && ok
      pure ok
  let limitOk ← withClient lp e
    ({ maxOutboundMessageBytes := some 4 } : Config) (ByteArray.empty)
    "G2 outbound limit" fun client gate => do
      let mut ok := true
      ok := (← checkErrorEq "G2 over-limit binary is the typed messageLimit 4"
        (.messageLimit 4) (← runEA lp e (sendBinary client payload5))) && ok
      ok := (← checkErrorEq "G2 over-limit text counts UTF-8 octets"
        (.messageLimit 4) (← runEA lp e (sendText client "ééé"))) && ok
      let logAfterRefusal ← gate.log.get
      ok := (← checkEmptyLog "G2 refusals write nothing to the carrier" logAfterRefusal) && ok
      ok := (← checkOkUnit "G2 payload exactly at the bound succeeds"
        (← runEA lp e (sendBinary client payload4))) && ok
      ok := (← checkOkUnit "G2 connection stays usable after a limit refusal"
        (← runEA lp e (sendBinary client payload2))) && ok
      let log ← gate.log.get
      ok := (← checkLogEntries "G2 post-refusal sends reach the carrier in order"
        [ #[{ fin := true, opcode := .binary, payload := payload4 }],
          #[{ fin := true, opcode := .binary, payload := payload2 }] ] log) && ok
      pure ok
  let unboundedOk ← withClient lp e ({} : Config) (ByteArray.empty)
    "G2 default unbounded" fun client gate => do
      let mut ok := true
      ok := (← checkOkUnit "G2 default none allows a payload larger than a small limit"
        (← runEA lp e (sendBinary client payload8))) && ok
      let log ← gate.log.get
      ok := (← checkLogEntries "G2 default none sends the payload in one frame"
        [ #[{ fin := true, opcode := .binary, payload := payload8 }] ] log) && ok
      pure ok
  let orderingResult ← do
    let gate ← newGate (ByteArray.empty) [] false true
    match ← startTakeover lp e gate with
    | .error message => do
        reportFailure "G2 limit-before-busy: the scripted client is built" message
        pure false
    | .ok takeover =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover
            ({ maxOutboundMessageBytes := some 2 } : Config)) with
        | .error error => do
            reportFailure "G2 limit-before-busy: client build" (reprStr error)
            pure false
        | .ok client =>
            match gate.parkEntered, gate.parkRelease with
            | some entered, some release =>
                match ← runEA lp e (parkedCloseLimitProgram client entered release) with
                | .error error => do
                    reportFailure "G2 limit-before-busy: program" (reprStr error)
                    pure false
                | .ok result => do
                    let mut ok := true
                    ok := (← checkErrorEq "G2 limit refusal precedes close-admission busy"
                      (.messageLimit 2) result.overLimit) && ok
                    ok := (← checkErrorEq "G2 under-limit send during close is busy"
                      (.busy) result.underLimit) && ok
                    ok := (← checkOkUnit "G2 parked close succeeds after release"
                      result.closeOutcome) && ok
                    ok := (← checkLogEntries "G2 only the close frame reached the carrier"
                      [ #[{ fin := true, opcode := .close,
                            payload := closePayload 1000 "" }] ] (← gate.log.get)) && ok
                    pure ok
            | _, _ => do
                reportFailure "G2 limit-before-busy" "park gate cells are missing"
                pure false
  pure (defaultOk && fragmentOk && limitOk && unboundedOk && orderingResult)

/-! ## Scenario G3: batch receive semantics -/

structure ParkedBatchZero where
  zeroOutcome : Except Error (Array Message)
  parkedOutcome : Except Error (Option Message)

def parkedBatchZeroProgram (client : Client) (entered : LeanIn.Task.Join Unit)
    (release : LeanIn.Task.Join TransportLeanin.RawRead) (frame : ByteArray) :
    EA ParkedBatchZero := do
  let task ← LeanIn.Task.MonadAsync.spawn (captureEA (receive? client))
  awaitJoin (ε := Error) entered
  let zero ← captureEA (receiveBatch? client 0)
  resolveJoin (ε := Error) release (TransportLeanin.RawRead.data frame)
  let parked ← LeanIn.Task.MonadAwait.await task
  pure ⟨zero, parked⟩

def runG3 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let bin : ByteArray := ByteArray.mk #[0x00, 0x7F, 0x80, 0xFF]
  let fOne := mustBytes (textFrameBytes "one")
  let fTwo := mustBytes (binaryFrameBytes bin)
  let fThree := mustBytes (textFrameBytes "three")
  let fPing := mustBytes (pingFrameBytes (utf8 "p"))
  let fClose := mustBytes (closeFrameBytes 1000 "bye")
  let mOne : Message := .text "one"
  let mTwo : Message := .binary bin
  let mThree : Message := .text "three"
  let cancelledError : Error := .transport (.protocolFailed .cancelled)
  let deadlineError : Error := .transport (.protocolFailed .deadlineExpired)
  let mut allOk := true
  -- Prefetched frames: cap, leftover, order, no extra reads, ended #[], N=0.
  let flushed ← withClient lp e ({} : Config) (concatBytes [fOne, fTwo, fThree])
    "G3 prefetched batch" fun client gate => do
      let mut ok := true
      let zero ← runEA lp e (receiveBatch? client 0)
      ok := (← checkBatchMessages "G3 receiveBatch? 0 returns #[]" #[] zero) && ok
      ok := (← checkEmptyLog "G3 receiveBatch? 0 writes nothing" (← gate.log.get)) && ok
      ok := (← checkEqNat "G3 receiveBatch? 0 reads nothing"
        0 (← gate.postReads.get)) && ok
      let two ← runEA lp e (receiveBatch? client 2)
      ok := (← checkBatchMessages "G3 receiveBatch? 2 returns the first two in order"
        #[mOne, mTwo] two) && ok
      ok := (← checkEqNat "G3 prefetched drain adds no carrier read"
        0 (← gate.postReads.get)) && ok
      let rest ← runEA lp e (receiveBatch? client 5)
      ok := (← checkBatchMessages "G3 cap leftover remains buffered for the next call"
        #[mThree] rest) && ok
      ok := (← checkEqNat "G3 leftover drain adds no carrier read"
        0 (← gate.postReads.get)) && ok
      let ended ← runEA lp e (receiveBatch? client 5)
      ok := (← checkBatchMessages "G3 ended client returns #[]" #[] ended) && ok
      ok := (← checkEqNat "G3 ended read counts one carrier end read"
        1 (← gate.postReads.get)) && ok
      let endedAgain ← runEA lp e (receiveBatch? client 5)
      ok := (← checkBatchMessages "G3 closed client returns #[] without a read"
        #[] endedAgain) && ok
      ok := (← checkEqNat "G3 closed client adds no read"
        1 (← gate.postReads.get)) && ok
      pure ok
  allOk := flushed && allOk
  -- Ping answered inside a batch, not delivered.
  let pingBatch ← withClient lp e ({} : Config)
    (concatBytes [fPing, fOne, fTwo]) "G3 ping in batch"
    fun client gate => do
      let mut ok := true
      let result ← runEA lp e (receiveBatch? client 10)
      ok := (← checkBatchMessages "G3 ping answered inside batch before later data"
        #[mOne, mTwo] result) && ok
      ok := (← checkLogEntries "G3 batch writes exactly the matching pong once"
        [ #[{ fin := true, opcode := .pong, payload := utf8 "p" }] ]
        (← gate.log.get)) && ok
      ok := (← checkEqNat "G3 prefetched ping batch reads nothing"
        0 (← gate.postReads.get)) && ok
      pure ok
  allOk := pingBatch && allOk
  -- Peer close inside a batch, echoed once, then ended.
  let closeBatch ← withClient lp e ({} : Config)
    (concatBytes [fOne, fClose, fThree]) "G3 close in batch"
    fun client gate => do
      let mut ok := true
      let result ← runEA lp e (receiveBatch? client 10)
      ok := (← checkBatchMessages "G3 peer close delivered in wire order inside batch"
        #[mOne, .close (some 1000) "bye"] result) && ok
      ok := (← checkLogEntries "G3 peer close inside batch is echoed once"
        [ #[{ fin := true, opcode := .close, payload := ByteArray.empty }] ]
        (← gate.log.get)) && ok
      let ended ← BaseIO.toIO (ended? client)
      ok := (← checkTrue "G3 peer close inside batch ends the client" ended) && ok
      let info ← BaseIO.toIO (peerCloseInfo? client)
      ok := (← checkEq "G3 peer close info is the observed close"
        (some ({ code := some 1000, reason := "bye" } : Http.WebSocket.CloseInfo)) info) && ok
      let later ← runEA lp e (receiveBatch? client 10)
      ok := (← checkBatchMessages "G3 batch after peer close returns #[]" #[] later) && ok
      ok := (← checkEqNat "G3 peer close batch reads nothing"
        0 (← gate.postReads.get)) && ok
      pure ok
  allOk := closeBatch && allOk
  -- maxMessages = 1.
  let singleBatch ← withClient lp e ({} : Config)
    (concatBytes [fOne, fTwo]) "G3 maxMessages 1"
    fun client gate => do
      let mut ok := true
      let first ← runEA lp e (receiveBatch? client 1)
      ok := (← checkBatchMessages "G3 maxMessages 1 returns exactly one"
        #[mOne] first) && ok
      let second ← runEA lp e (receiveBatch? client 5)
      ok := (← checkBatchMessages "G3 maxMessages 1 leaves the next buffered"
        #[mTwo] second) && ok
      ok := (← checkEqNat "G3 maxMessages 1 reads nothing from the link"
        0 (← gate.postReads.get)) && ok
      pure ok
  allOk := singleBatch && allOk
  -- Frames across separate carrier reads.
  let acrossResult ← do
    let gate ← newGate (ByteArray.empty) [.data fOne, .data (fTwo ++ fThree)]
    match ← startTakeover lp e gate with
    | .error message => do
        reportFailure "G3 across reads: client build" message
        pure false
    | .ok takeover =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
        | .error error => do
            reportFailure "G3 across reads: client build" (reprStr error)
            pure false
        | .ok client => do
            let mut ok := true
            let first ← runEA lp e (receiveBatch? client 5)
            ok := (← checkBatchMessages "G3 first read yields its one message"
              #[mOne] first) && ok
            ok := (← checkEqNat "G3 first batch performs one carrier read"
              1 (← gate.postReads.get)) && ok
            let second ← runEA lp e (receiveBatch? client 5)
            ok := (← checkBatchMessages "G3 coalesced second read yields both in order"
              #[mTwo, mThree] second) && ok
            ok := (← checkEqNat "G3 second batch performs one more carrier read"
              2 (← gate.postReads.get)) && ok
            let third ← runEA lp e (receiveBatch? client 5)
            ok := (← checkBatchMessages "G3 clean carrier end returns #[]"
              #[] third) && ok
            pure ok
  allOk := acrossResult && allOk
  -- Stop before the first wake consumes no byte and leaves admission free.
  let stopResult ← do
    let gate ← newGate (ByteArray.empty) [.data fOne] true false
    match ← startTakeover lp e gate with
    | .error message => do
        reportFailure "G3 stop preset: client build" message
        pure false
    | .ok takeover =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
        | .error error => do
            reportFailure "G3 stop preset: client build" (reprStr error)
            pure false
        | .ok client => do
            let mut ok := true
            let controls ← makeControls true none
            let stopped ← runEA lp e (receiveBatchWith? client controls 5)
            ok := (← checkErrorEq "G3 stop on first wake is the typed cancellation"
              cancelledError stopped) && ok
            ok := (← checkEqNat "G3 stopped batch attempted one carrier read"
              1 (← gate.postReads.get)) && ok
            let later ← runEA lp e (receiveBatch? client 5)
            ok := (← checkBatchMessages "G3 stopped read consumed no byte"
              #[mOne] later) && ok
            ok := (← checkEqNat "G3 later read reaches the pending frame"
              2 (← gate.postReads.get)) && ok
            pure ok
  allOk := stopResult && allOk
  -- Same stop outcome and no-byte delivery as receiveWith?.
  let stopControlResult ← do
    let gate ← newGate (ByteArray.empty) [.data fOne] true false
    match ← startTakeover lp e gate with
    | .error message => do
        reportFailure "G3 stop control: client build" message
        pure false
    | .ok takeover =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
        | .error error => do
            reportFailure "G3 stop control: client build" (reprStr error)
            pure false
        | .ok client => do
            let mut ok := true
            let controls ← makeControls true none
            let stopped ← runEA lp e (receiveWith? client controls)
            ok := (← checkErrorEq "G3 receiveWith? stop is the same typed cancellation"
              cancelledError stopped) && ok
            let fresh ← makeControls false none
            let later ← runEA lp e (receiveWith? client fresh)
            ok := (← checkMsgOpt "G3 receiveWith? stopped read consumed no byte"
              (some mOne) later) && ok
            pure ok
  allOk := stopControlResult && allOk
  -- Spent deadline consumes no byte and matches receiveWith?.
  let deadlineBatch ← withClient lp e ({} : Config) fOne
    "G3 spent deadline" fun client gate => do
      let mut ok := true
      let controls ← makeControls false (some 0)
      let expired ← runEA lp e (receiveBatchWith? client controls 5)
      ok := (← checkErrorEq "G3 spent deadline is the typed deadlineExpired"
        deadlineError expired) && ok
      ok := (← checkEqNat "G3 spent-deadline batch reads nothing"
        0 (← gate.postReads.get)) && ok
      let later ← runEA lp e (receiveBatch? client 5)
      ok := (← checkBatchMessages "G3 spent deadline consumed no byte"
        #[mOne] later) && ok
      ok := (← checkEqNat "G3 buffered frame still delivered after deadline"
        0 (← gate.postReads.get)) && ok
      pure ok
  allOk := deadlineBatch && allOk
  let deadlineControl ← withClient lp e ({} : Config) fOne
    "G3 deadline control" fun client _ => do
      let mut ok := true
      let controls ← makeControls false (some 0)
      let expired ← runEA lp e (receiveWith? client controls)
      ok := (← checkErrorEq "G3 receiveWith? spent deadline is the same typed outcome"
        deadlineError expired) && ok
      let fresh ← makeControls false none
      let later ← runEA lp e (receiveWith? client fresh)
      ok := (← checkMsgOpt "G3 receiveWith? deadline consumed no byte"
        (some mOne) later) && ok
      pure ok
  allOk := deadlineControl && allOk
  -- Stop observed between buffered messages returns the prefix and leaves the rest.
  let betweenStop ← withClient lp e ({} : Config) (concatBytes [fOne, fTwo])
    "G3 stop between buffered" fun client gate => do
      let mut ok := true
      let controls ← makeControls true none
      let prefixMessages ← runEA lp e (receiveBatchWith? client controls 5)
      ok := (← checkBatchMessages "G3 between-buffered stop returns the collected prefix"
        #[mOne] prefixMessages) && ok
      ok := (← checkEqNat "G3 between-buffered stop reads nothing"
        0 (← gate.postReads.get)) && ok
      let later ← runEA lp e (receiveBatch? client 5)
      ok := (← checkBatchMessages "G3 between-buffered stop leaves the remainder buffered"
        #[mTwo] later) && ok
      ok := (← checkEqNat "G3 remainder drain reads nothing"
        0 (← gate.postReads.get)) && ok
      pure ok
  allOk := betweenStop && allOk
  -- A zero-message batch consumes no admission even while a receive is active.
  let zeroAdmissionResult ← do
    let gate ← newGate (ByteArray.empty) [] false true
    match ← startTakeover lp e gate with
    | .error message => do
        reportFailure "G3 zero batch parked admission: client build" message
        pure false
    | .ok takeover =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
        | .error error => do
            reportFailure "G3 zero batch parked admission: client build" (reprStr error)
            pure false
        | .ok client =>
            match gate.parkEntered, gate.parkRelease with
            | some entered, some release =>
                match ← runEA lp e
                    (parkedBatchZeroProgram client entered release fOne) with
                | .error error => do
                    reportFailure "G3 zero batch parked admission: program" (reprStr error)
                    pure false
                | .ok result => do
                    let mut ok := true
                    ok := (← checkBatchMessages
                      "G3 receiveBatch? 0 during a parked receive returns #[] not busy"
                      #[] result.zeroOutcome) && ok
                    ok := (← checkMsgOpt
                      "G3 parked receive completes after the zero-batch call"
                      (some mOne) result.parkedOutcome) && ok
                    ok := (← checkEmptyLog
                      "G3 zero batch during a parked receive writes nothing"
                      (← gate.log.get)) && ok
                    ok := (← checkEqNat
                      "G3 parked receive performs one carrier read"
                      1 (← gate.postReads.get)) && ok
                    pure ok
            | _, _ => do
                reportFailure "G3 zero batch parked admission"
                  "park gate cells are missing"
                pure false
  allOk := zeroAdmissionResult && allOk
  pure allOk

/-! ## Scenario G4: slice and message views -/

structure BusyViews where
  parked : Except Error (Option Http.WebSocket.MessageView)
  withProbe : Except Error (Option Http.WebSocket.MessageView)
  viewProbe : Except Error (Option Http.WebSocket.MessageView)

def busyViewsProgram (client : Client) (entered : LeanIn.Task.Join Unit)
    (release : LeanIn.Task.Join TransportLeanin.RawRead) (frame : ByteArray) :
    EA BusyViews := do
  let task ← LeanIn.Task.MonadAsync.spawn (captureEA (receiveView? client))
  awaitJoin (ε := Error) entered
  let controls ← ioEA (makeControls false none)
  let withProbe ← captureEA (receiveViewWith? client controls)
  let viewProbe ← captureEA (receiveView? client)
  resolveJoin (ε := Error) release (TransportLeanin.RawRead.data frame)
  let parked ← LeanIn.Task.MonadAwait.await task
  pure ⟨parked, withProbe, viewProbe⟩

def runG4 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let bin : ByteArray := ByteArray.mk #[0x00, 0x7F, 0x80, 0xFF]
  let fPing := mustBytes (pingFrameBytes (utf8 "p"))
  let fHello := mustBytes (textFrameBytes "hello")
  let fBin := mustBytes (binaryFrameBytes bin)
  let fClose := mustBytes (closeFrameBytes 1001 "bye")
  let fOne := mustBytes (textFrameBytes "one")
  let mut allOk := true
  let items ← withClient lp e ({} : Config)
    (concatBytes [fPing, fHello, fBin, fClose]) "G4 views"
    fun client gate => do
      let mut ok := true
      let textOutcome ← runEA lp e (receiveView? client)
      ok := (← checkOptMessageViewEq "G4 view delivers text with its exact string"
        (some (.text "hello")) textOutcome) && ok
      ok := (← checkLogEntries "G4 view answers the ping with a matching pong once"
        [ #[{ fin := true, opcode := .pong, payload := utf8 "p" }] ]
        (← gate.log.get)) && ok
      let binOutcome ← runEA lp e (receiveView? client)
      match binOutcome with
      | .ok (some (.binary view)) => do
          ok := (← checkEqNat "G4 binary view offset is zero" 0 view.offset) && ok
          ok := (← checkEqNat "G4 binary view length is the payload length"
            bin.size view.length) && ok
          ok := (← checkBytesEq "G4 binary view backing bytes are the payload"
            bin view.bytes) && ok
          ok := (← checkBytesEq "G4 binary view toByteArray is the payload"
            bin view.toByteArray) && ok
      | other => do
          ok := (← checkTrue "G4 binary view delivered as .binary" false) && ok
          let _ := other
      let closeOutcome ← runEA lp e (receiveView? client)
      ok := (← checkOptMessageViewEq "G4 close view keeps code and reason"
        (some (.close (some 1001) "bye")) closeOutcome) && ok
      let endOutcome ← runEA lp e (receiveView? client)
      ok := (← checkOptMessageViewEq "G4 receiveView? after close is none"
        none endOutcome) && ok
      ok := (← checkEqNat "G4 prefetched views read nothing"
        0 (← gate.postReads.get)) && ok
      pure ok
  allOk := items && allOk
  -- Binary view remains valid after a later receive.
  let validViews ← withClient lp e ({} : Config)
    (concatBytes [fBin, mustBytes (textFrameBytes "later")]) "G4 view validity"
    fun client _ => do
      let mut ok := true
      let first ← runEA lp e (receiveView? client)
      let view? :=
        match first with
        | .ok (some (.binary view)) => some view
        | _ => none
      let second ← runEA lp e (receiveView? client)
      ok := (← checkOptMessageViewEq "G4 later receive delivers the next message"
        (some (.text "later")) second) && ok
      match view? with
      | some view => do
          ok := (← checkEqNat "G4 binary view retains its offset after later receives"
            0 view.offset) && ok
          ok := (← checkEqNat "G4 binary view retains its length after later receives"
            bin.size view.length) && ok
          ok := (← checkBytesEq "G4 binary view retains its bytes after later receives"
            bin view.toByteArray) && ok
      | none => do
          ok := (← checkTrue "G4 first binary view was extracted" false) && ok
      pure ok
  allOk := validViews && allOk
  -- receiveViewWith? stop matches receiveWith? and consumes no byte.
  let stopViewResult ← do
    let gate ← newGate (ByteArray.empty) [.data fOne] true false
    match ← startTakeover lp e gate with
    | .error message => do
        reportFailure "G4 stop view: client build" message
        pure false
    | .ok takeover =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
        | .error error => do
            reportFailure "G4 stop view: client build" (reprStr error)
            pure false
        | .ok client => do
            let mut ok := true
            let controls ← makeControls true none
            let stopped ← runEA lp e (receiveViewWith? client controls)
            ok := (← checkErrorEq "G4 receiveViewWith? stop is the typed cancellation"
              (.transport (.protocolFailed .cancelled)) stopped) && ok
            ok := (← checkEqNat "G4 stopped view attempted one carrier read"
              1 (← gate.postReads.get)) && ok
            let later ← runEA lp e (receiveView? client)
            ok := (← checkOptMessageViewEq "G4 stopped view consumed no byte"
              (some (.text "one")) later) && ok
            pure ok
  allOk := stopViewResult && allOk
  let stopControlResult ← do
    let gate ← newGate (ByteArray.empty) [.data fOne] true false
    match ← startTakeover lp e gate with
    | .error message => do
        reportFailure "G4 stop control: client build" message
        pure false
    | .ok takeover =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
        | .error error => do
            reportFailure "G4 stop control: client build" (reprStr error)
            pure false
        | .ok client => do
            let mut ok := true
            let controls ← makeControls true none
            let stopped ← runEA lp e (receiveWith? client controls)
            ok := (← checkErrorEq "G4 receiveWith? stop matches the view outcome"
              (.transport (.protocolFailed .cancelled)) stopped) && ok
            let fresh ← makeControls false none
            let later ← runEA lp e (receiveWith? client fresh)
            ok := (← checkMsgOpt "G4 receiveWith? stopped read consumed no byte"
              (some (.text "one")) later) && ok
            pure ok
  allOk := stopControlResult && allOk
  -- receiveViewWith? spent deadline matches receiveWith?.
  let deadlineView ← withClient lp e ({} : Config) fOne
    "G4 deadline view" fun client gate => do
      let mut ok := true
      let controls ← makeControls false (some 0)
      let expired ← runEA lp e (receiveViewWith? client controls)
      ok := (← checkErrorEq "G4 receiveViewWith? spent deadline is deadlineExpired"
        (.transport (.protocolFailed .deadlineExpired)) expired) && ok
      ok := (← checkEqNat "G4 spent-deadline view reads nothing"
        0 (← gate.postReads.get)) && ok
      let later ← runEA lp e (receiveView? client)
      ok := (← checkOptMessageViewEq "G4 spent deadline consumed no byte"
        (some (.text "one")) later) && ok
      pure ok
  allOk := deadlineView && allOk
  let deadlineControl ← withClient lp e ({} : Config) fOne
    "G4 deadline control" fun client _ => do
      let mut ok := true
      let controls ← makeControls false (some 0)
      let expired ← runEA lp e (receiveWith? client controls)
      ok := (← checkErrorEq "G4 receiveWith? spent deadline matches the view outcome"
        (.transport (.protocolFailed .deadlineExpired)) expired) && ok
      let fresh ← makeControls false none
      let later ← runEA lp e (receiveWith? client fresh)
      ok := (← checkMsgOpt "G4 receiveWith? deadline consumed no byte"
        (some (.text "one")) later) && ok
      pure ok
  allOk := deadlineControl && allOk
  -- .busy while a view receive is parked matches receiveWith?.
  let busyResult ← do
    let gate ← newGate (ByteArray.empty) [] false true
    match ← startTakeover lp e gate with
    | .error message => do
        reportFailure "G4 busy views: client build" message
        pure false
    | .ok takeover =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
        | .error error => do
            reportFailure "G4 busy views: client build" (reprStr error)
            pure false
        | .ok client =>
            match gate.parkEntered, gate.parkRelease with
            | some entered, some release =>
                match ← runEA lp e
                    (busyViewsProgram client entered release fHello) with
                | .error error => do
                    reportFailure "G4 busy views: program" (reprStr error)
                    pure false
                | .ok result => do
                    let mut ok := true
                    ok := (← checkErrorEq "G4 receiveViewWith? during a parked receive is busy"
                      (.busy) result.withProbe) && ok
                    ok := (← checkErrorEq "G4 receiveView? during a parked receive is busy"
                      (.busy) result.viewProbe) && ok
                    ok := (← checkOptMessageViewEq "G4 parked view receives its released frame"
                      (some (.text "hello")) result.parked) && ok
                    ok := (← checkEqNat "G4 busy views performed one carrier read"
                      1 (← gate.postReads.get)) && ok
                    let later ← runEA lp e (receiveView? client)
                    ok := (← checkOptMessageViewEq "G4 busy views released read admission"
                      none later) && ok
                    ok := (← checkEqNat "G4 later view reads the carrier end"
                      2 (← gate.postReads.get)) && ok
                    pure ok
            | _, _ => do
                reportFailure "G4 busy views" "park gate cells are missing"
                pure false
  allOk := busyResult && allOk
  pure allOk

/-! ## Scenario G5: retained-offset Socket stream view -/

def runG5 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let binAb := utf8 "ab"
  let binXyz := utf8 "xyz"
  let mut allOk := true
  -- Partial reads across messages, retained suffix, peer close none, view lifetime.
  let partialResult ← withClient lp e ({} : Config)
    (concatBytes [mustBytes (binaryFrameBytes binAb),
      mustBytes (textFrameBytes "cdef"),
      mustBytes (closeFrameBytes 1000 "bye")]) "G5 partial reads"
    fun client gate => do
      let sock ← BaseIO.toIO (Socket.over client)
      let mut ok := true
      let r1 ← runStreamEA lp e (Socket.readView? sock 3)
      ok := (← checkStreamViewBytes "G5 first partial read yields the 2-octet message"
        binAb r1) && ok
      let r2 ← runStreamEA lp e (Socket.readView? sock 3)
      ok := (← checkStreamViewBytes "G5 second read yields the 3-octet prefix"
        (utf8 "cde") r2) && ok
      let r3 ← runStreamEA lp e (Socket.readView? sock 3)
      ok := (← checkStreamViewBytes "G5 retained suffix is returned next"
        (utf8 "f") r3) && ok
      ok := (← checkEqNat "G5 retained read adds no carrier read"
        0 (← gate.postReads.get)) && ok
      let v1 := extractView r1
      match v1 with
      | some view => do
          ok := (← checkEqNat "G5 earlier view offset stays zero" 0 view.offset) && ok
          ok := (← checkEqNat "G5 earlier view length stays two" 2 view.length) && ok
          ok := (← checkBytesEq "G5 earlier view content survives later reads"
            binAb view.toByteArray) && ok
      | none => do
          ok := (← checkTrue "G5 first view was extracted" false) && ok
      let endOutcome ← runStreamEA lp e (Socket.readView? sock 3)
      ok := (← checkStreamViewNone "G5 peer close is end of stream" endOutcome) && ok
      let info ← BaseIO.toIO (Socket.peerCloseInfo? sock)
      ok := (← checkEq "G5 peer close info names the close"
        (some ({ code := some 1000, reason := "bye" } : Http.WebSocket.CloseInfo)) info) && ok
      pure ok
  allOk := partialResult && allOk
  -- Fragmented message, empty message skip, partial reads, carrier end protocol.
  let fragmented ← withClient lp e ({} : Config)
    (concatBytes [
      mustBytes (serverFrame { fin := false, opcode := .text, payload := utf8 "hel" }),
      mustBytes (serverFrame { fin := true, opcode := .continuation, payload := utf8 "lo" }),
      mustBytes (binaryFrameBytes ByteArray.empty),
      mustBytes (textFrameBytes "next")]) "G5 fragmented stream"
    fun client gate => do
      let sock ← BaseIO.toIO (Socket.over client)
      let mut ok := true
      let a ← runStreamEA lp e (Socket.readView? sock 2)
      ok := (← checkStreamViewBytes "G5 fragmented stream read 1" (utf8 "he") a) && ok
      let b ← runStreamEA lp e (Socket.readView? sock 2)
      ok := (← checkStreamViewBytes "G5 fragmented stream read 2" (utf8 "ll") b) && ok
      let c ← runStreamEA lp e (Socket.readView? sock 2)
      ok := (← checkStreamViewBytes "G5 fragmented stream read 3" (utf8 "o") c) && ok
      let d ← runStreamEA lp e (Socket.readView? sock 10)
      ok := (← checkStreamViewBytes "G5 empty message skipped and next message read"
        (utf8 "next") d) && ok
      ok := (← checkEqNat "G5 prefetched fragmented stream read adds no carrier read"
        0 (← gate.postReads.get)) && ok
      let eof ← runStreamEA lp e (Socket.readView? sock 1)
      ok := (← checkStreamProtocol "G5 carrier end without close is .protocol"
        "the carrier ended without the peer's close frame" eof) && ok
      ok := (← checkEqNat "G5 carrier end read counts one carrier read"
        1 (← gate.postReads.get)) && ok
      pure ok
  allOk := fragmented && allOk
  -- Local close refuses a read with .closed.
  let localClose2 ← withClient lp e ({} : Config)
    (mustBytes (closeFrameBytes 1000 "")) "G5 local close read refusal"
    fun client gate => do
      let sock ← BaseIO.toIO (Socket.over client)
      let mut ok := true
      let closeOutcome ← runStreamEA lp e (Socket.close sock)
      match closeOutcome with
      | .ok () => do
          IO.println "PASS G5 local close handshake succeeds"
      | .error error => do
          ok := (← checkTrue s!"G5 local close handshake succeeds (got {reprStr error})"
            false) && ok
      let refused ← runStreamEA lp e (Socket.readView? sock 1)
      ok := (← checkStreamErrorEq "G5 local close refuses readView? with .closed"
        .closed refused) && ok
      ok := (← checkEqNat "G5 local close readView? after close reads nothing"
        0 (← gate.postReads.get)) && ok
      pure ok
  allOk := localClose2 && allOk
  -- Stop and deadline consume no byte and lose none.
  let stopStreamResult ← do
    let gate ← newGate (ByteArray.empty)
      [.data (mustBytes (binaryFrameBytes binXyz))] true false
    match ← startTakeover lp e gate with
    | .error message => do
        reportFailure "G5 stop stream: client build" message
        pure false
    | .ok takeover =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
        | .error error => do
            reportFailure "G5 stop stream: client build" (reprStr error)
            pure false
        | .ok client => do
            let sock ← BaseIO.toIO (Socket.over client)
            let mut ok := true
            let controls ← makeControls true none
            let stopped ← runStreamEA lp e (Socket.readWithView? sock controls 2)
            ok := (← checkStreamErrorEq "G5 readWithView? stop is .cancelled"
              .cancelled stopped) && ok
            ok := (← checkEqNat "G5 stopped view attempted one carrier read"
              1 (← gate.postReads.get)) && ok
            let later ← runStreamEA lp e (Socket.readView? sock 2)
            ok := (← checkStreamViewBytes "G5 stopped view consumed no byte"
              (utf8 "xy") later) && ok
            ok := (← checkEqNat "G5 later view reads the pending frame"
              2 (← gate.postReads.get)) && ok
            let suffix ← runStreamEA lp e (Socket.readView? sock 2)
            ok := (← checkStreamViewBytes "G5 retained suffix after stop is intact"
              (utf8 "z") suffix) && ok
            ok := (← checkEqNat "G5 retained suffix adds no carrier read"
              2 (← gate.postReads.get)) && ok
            pure ok
  allOk := stopStreamResult && allOk
  let deadlineStreamResult ← do
    let gate ← newGate (ByteArray.empty)
      [.data (mustBytes (binaryFrameBytes binXyz))]
    match ← startTakeover lp e gate with
    | .error message => do
        reportFailure "G5 deadline stream: client build" message
        pure false
    | .ok takeover =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
        | .error error => do
            reportFailure "G5 deadline stream: client build" (reprStr error)
            pure false
        | .ok client => do
            let sock ← BaseIO.toIO (Socket.over client)
            let mut ok := true
            let controls ← makeControls false (some 0)
            let expired ← runStreamEA lp e (Socket.readWithView? sock controls 2)
            ok := (← checkStreamErrorEq "G5 readWithView? spent deadline is .deadline"
              .deadline expired) && ok
            ok := (← checkEqNat "G5 spent-deadline view reads nothing"
              0 (← gate.postReads.get)) && ok
            let later ← runStreamEA lp e (Socket.readView? sock 2)
            ok := (← checkStreamViewBytes "G5 deadline consumed no byte"
              (utf8 "xy") later) && ok
            let suffix ← runStreamEA lp e (Socket.readView? sock 2)
            ok := (← checkStreamViewBytes "G5 retained suffix after deadline is intact"
              (utf8 "z") suffix) && ok
            ok := (← checkEqNat "G5 suffix after deadline adds no extra carrier read"
              1 (← gate.postReads.get)) && ok
            pure ok
  allOk := deadlineStreamResult && allOk
  -- Socket literal omitting retained falls back to unread and preserves bytes.
  let literal ← withClient lp e ({} : Config) (ByteArray.empty)
    "G5 socket literal fallback" fun client gate => do
      let unread ← IO.mkRef binXyz
      let sock : Socket := { client := client, unread := unread }
      let mut ok := true
      let first ← runStreamEA lp e (Socket.readView? sock 2)
      ok := (← checkStreamViewBytes "G5 literal fallback reads the unread prefix"
        (utf8 "xy") first) && ok
      let second ← runStreamEA lp e (Socket.readView? sock 2)
      ok := (← checkStreamViewBytes "G5 literal fallback retains and returns the suffix"
        (utf8 "z") second) && ok
      ok := (← checkEqNat "G5 literal fallback adds no carrier read"
        0 (← gate.postReads.get)) && ok
      pure ok
  allOk := literal && allOk
  -- Configured socketWriteChunkBytes splits writes; empty write sends nothing.
  let writeChunk ← withClient lp e
    ({ socketWriteChunkBytes := 4 } : Config) (ByteArray.empty)
    "G5 write chunking" fun client gate => do
      let sock ← BaseIO.toIO (Socket.over client)
      let input : ByteArray := ByteArray.mk #[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
      let mut ok := true
      ok := (← checkEqNat "G5 configured client reports socketWriteChunkBytes 4"
        4 (socketWriteChunkBytes client)) && ok
      let written ← runStreamEA lp e (Socket.write sock input)
      ok := (← checkOkNat "G5 Socket.write returns the whole input length"
        10 written) && ok
      ok := (← checkLogEntries "G5 Socket.write splits at socketWriteChunkBytes"
        [ #[{ fin := true, opcode := .binary, payload := input.extract 0 4 }],
          #[{ fin := true, opcode := .binary, payload := input.extract 4 8 }],
          #[{ fin := true, opcode := .binary, payload := input.extract 8 10 }] ]
        (← gate.log.get)) && ok
      let empty ← runStreamEA lp e (Socket.write sock ByteArray.empty)
      ok := (← checkOkNat "G5 empty Socket.write returns 0" 0 empty) && ok
      ok := (← checkEqNat "G5 empty Socket.write sends no message"
        3 (← gate.log.get).length) && ok
      pure ok
  allOk := writeChunk && allOk
  -- Zero-size read asks for at most 65,536 octets and retains the rest.
  let bigPayload : ByteArray :=
    ByteArray.mk (Array.mk (List.replicate 70000 (0x41 : UInt8)))
  let zeroSize ← withClient lp e ({} : Config)
    (mustBytes (binaryFrameBytes bigPayload)) "G5 zero-size read"
    fun client gate => do
      let sock ← BaseIO.toIO (Socket.over client)
      let mut ok := true
      let first ← runStreamEA lp e (Socket.readView? sock 0)
      match first with
      | .ok (some view) => do
          ok := (← checkEqNat "G5 zero-size read caps at 65536 octets"
            65536 view.length) && ok
          ok := (← checkBytesEqQuiet "G5 zero-size read returns the leading 65536 octets"
            (bigPayload.extract 0 65536) view.toByteArray) && ok
      | _ => do
          ok := (← checkTrue "G5 zero-size read returned a view" false) && ok
      let second ← runStreamEA lp e (Socket.readView? sock 0)
      match second with
      | .ok (some view) => do
          ok := (← checkEqNat "G5 zero-size retained suffix is the remainder"
            4464 view.length) && ok
          ok := (← checkBytesEqQuiet "G5 zero-size retained suffix content is intact"
            (bigPayload.extract 65536 70000) view.toByteArray) && ok
      | _ => do
          ok := (← checkTrue "G5 zero-size retained read returned a view" false) && ok
      ok := (← checkEqNat "G5 zero-size prefetched reads add no carrier read"
        0 (← gate.postReads.get)) && ok
      pure ok
  allOk := zeroSize && allOk
  pure allOk

end ClientReceiveConfigContract

open ClientReceiveConfigContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let ok ← LeanIn.Runtime.withCarrierLoop fun lp => do
    let g1 ← runG1 lp executor
    let g2 ← runG2 lp executor
    let g3 ← runG3 lp executor
    let g4 ← runG4 lp executor
    let g5 ← runG5 lp executor
    pure (g1 && g2 && g3 && g4 && g5)
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "ClientReceiveConfig contract: all assertions passed"
    pure 0
  else do
    IO.println "ClientReceiveConfig contract: at least one assertion failed"
    pure 1

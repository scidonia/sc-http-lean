/-
  Additive `WebSocketLeanin` outbound mailboxes, batch sends, ping priority, close fencing,
  and flush serialization.

  Actor: the `websocket-leanin` check, as a caller of the public additive `WebSocketLeanin`
  mailbox/batch/ping APIs over a client built through `WebSocketLeanin.InternalTesting.clientFromTakeover`
  with a scripted in-memory `TransportLeanin.Link` and a `HarnessClock` at a fixed virtual instant.

  Boundary: public additive `OutboundKind`, `OutboundMessage`, `EnqueueOutcome`, `FlushResult`
  fields, `SendMailbox` (`client`, `id`) and its `tryEnqueue`/`offer`/`pending`/`queuedBytes`/
  `nextSeq`/`flush` operations, and `Client.openMailbox`, `flushMailbox`, `sendBatch`, and
  `sendPing`, including their interaction with `Client.close` and terminal end/failure.

  Given: a fresh scripted in-memory `TransportLeanin.Link` per client with a fixed
  `HTTP/1.1 101 Switching Protocols` response, an optional write log recording every carrier
  write, an optional read queue, and a release count. Server frames are built with
  `Http.WebSocket.encodeServer`/`closeFrame`; client frames are decoded from recorded writes with
  `Http.WebSocket.decodeClient`. Off-lane enqueues run on a dedicated OS thread; parked offers and
  concurrent flushes run as spawned tasks on the client's executor. No socket, loopback peer
  process, public network, wall-clock sleep, or watchdog is used.

  When: scenarios M1-M7 over those boundaries, each asserting decoded frames, exact field values,
  typed refusals, accounting, and write-log order.

  Then: all assertions the cases describe hold and every path completes; one `PASS` or `FAIL` line
  is printed per assertion and the process exits nonzero on any failure.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/SendMailboxContract.lean
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex

open WebSocketLeanin

namespace SendMailboxContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def runTransportEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : TransportLeanin.EA α) :
    IO (Except TransportLeanin.Error α) :=
  LeanIn.Runtime.runOn lp e program

def liftIOE {ε α : Type} (action : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def captureEA {α : Type} (action : EA α) : EA (Except Error α) := do
  try
    let value ← action
    pure (.ok value)
  catch error => pure (.error error)

def runCaptured {α : Type} (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (program : EA (Except Error α)) : IO (Except Error α) := do
  match ← runEA lp e program with
  | .error error => pure (.error error)
  | .ok result => pure result

def runPair {α β : Type} (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (program : EA (Except Error α × Except Error β)) :
    IO (Except Error α × Except Error β) := do
  match ← runEA lp e program with
  | .error error => pure (.error error, .error error)
  | .ok pair => pure pair

def runTriple {α β γ : Type} (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (program : EA (Except Error α × Except Error β × Except Error γ)) :
    IO (Except Error α × Except Error β × Except Error γ) := do
  match ← runEA lp e program with
  | .error error => pure (.error error, .error error, .error error)
  | .ok triple => pure triple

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

def bytesOf (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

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

def checkFramesEq (label : String) (expected actual : Array Http.WebSocket.Frame) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

def describeMessage (message : Message) : String :=
  match message with
  | .text value => s!"text {reprStr value}"
  | .binary value => s!"binary {describeBytes value}"
  | .close code reason => s!"close {reprStr code} {reprStr reason}"

def checkMessageOpt (label : String) (expected : Option Message)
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

def checkOkUnit (label : String) (outcome : Except Error Unit) : IO Bool :=
  match outcome with
  | .ok () => do
      IO.println s!"PASS {label}"
      pure true
  | .error error => do
      reportFailure label s!"expected .ok (), got error {reprStr error}"
      pure false

def checkErrorEq {α : Type} (label : String) (expected : Error)
    (outcome : Except Error α) : IO Bool :=
  match outcome with
  | .error error => checkEq label expected error
  | .ok _ => do
      reportFailure label s!"expected error {reprStr expected}, got success"
      pure false

def checkOutcome (label : String) (expected : EnqueueOutcome) (actual : EnqueueOutcome) :
    IO Bool :=
  checkEq label expected actual

def checkOfferOutcome (label : String) (expected : EnqueueOutcome)
    (outcome : Except Error EnqueueOutcome) : IO Bool :=
  match outcome with
  | .ok actual => checkOutcome label expected actual
  | .error error => do
      reportFailure label s!"expected {repr expected}, got error {reprStr error}"
      pure false

def checkFlush (label : String) (expectedFrames expectedBytes expectedWrittenSeq : Nat)
    (expectedClosed : Bool) (outcome : Except Error FlushResult) : IO Bool :=
  match outcome with
  | .error error => do
      reportFailure label s!"expected a FlushResult, got error {reprStr error}"
      pure false
  | .ok result => do
      let a ← checkEqNat s!"{label}: framesWritten" expectedFrames result.framesWritten
      let b ← checkEqNat s!"{label}: bytesWritten" expectedBytes result.bytesWritten
      let c ← checkEqNat s!"{label}: writtenSeq" expectedWrittenSeq result.writtenSeq
      let d ← checkEq s!"{label}: closed" expectedClosed result.closed
      pure (a && b && c && d)

def checkFlushOk (label : String) (outcome : Except Error FlushResult) :
    IO (Option FlushResult) :=
  match outcome with
  | .error error => do
      reportFailure label s!"expected a FlushResult, got error {reprStr error}"
      pure none
  | .ok result =>
      pure (some result)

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

def framesOfEntry (entry : ByteArray) : Array Http.WebSocket.Frame :=
  match collectClientFrames 1024 entry #[] with
  | .ok frames => frames
  | _ => #[]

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

def sumEntrySizes (entries : List ByteArray) : Nat :=
  entries.foldl (fun acc entry => acc + entry.size) 0

def newLogEntries (before after : List ByteArray) : List ByteArray :=
  after.drop before.length

/-! ## Server frames and frame constructors -/

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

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

def finalFrame (opcode : Http.WebSocket.Opcode) (payload : ByteArray) :
    Http.WebSocket.Frame :=
  { fin := true, opcode := opcode, payload := payload }

def textFrame (text : String) : Http.WebSocket.Frame :=
  finalFrame .text text.toUTF8

def binaryFrame (payload : ByteArray) : Http.WebSocket.Frame :=
  finalFrame .binary payload

def msg (kind : OutboundKind) (payload : ByteArray) : OutboundMessage :=
  { kind := kind, payload := payload }

def textMsg (text : String) : OutboundMessage :=
  msg .text text.toUTF8

def binaryMsg (payload : ByteArray) : OutboundMessage :=
  msg .binary payload

/-! ## Scripted in-memory carrier -/

structure Gate where
  hc : LeanIn.Runtime.HarnessClock
  response : ByteArray
  queue : IO.Ref (List TransportLeanin.RawRead)
  log : IO.Ref (List ByteArray)
  calls : IO.Ref Nat
  closes : IO.Ref Nat
  writeCount : IO.Ref Nat
  failWriteAt : IO.Ref (Option Nat)
  parkEntered : Option (LeanIn.Task.Join Unit)
  parkRelease : Option (LeanIn.Task.Join TransportLeanin.RawRead)

def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

def newGate (prefetch : ByteArray) (queue : List TransportLeanin.RawRead := [])
    (park : Bool := false) : IO Gate := do
  let hc ← LeanIn.Runtime.HarnessClock.new
  let response := utf8 switchingHead ++ prefetch
  let queueRef ← IO.mkRef queue
  let log ← IO.mkRef ([] : List ByteArray)
  let calls ← IO.mkRef (0 : Nat)
  let closes ← IO.mkRef (0 : Nat)
  let writeCount ← IO.mkRef (0 : Nat)
  let failWriteAt ← IO.mkRef (none : Option Nat)
  let (parkEntered, parkRelease) ←
    if park then do
      let entered ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
      let release ←
        (LeanIn.Task.Join.new : IO (LeanIn.Task.Join TransportLeanin.RawRead))
      pure (some entered, some release)
    else
      pure (none, none)
  pure ⟨hc, response, queueRef, log, calls, closes, writeCount, failWriteAt,
    parkEntered, parkRelease⟩

def serveRead (gate : Gate) : TransportLeanin.EA TransportLeanin.RawRead := do
  let queue ← liftIOE (ε := TransportLeanin.Error) gate.queue.get
  match queue with
  | [] => pure (.eof : TransportLeanin.RawRead)
  | raw :: rest => do
      liftIOE (ε := TransportLeanin.Error) (gate.queue.set rest)
      pure raw

def gateRead (gate : Gate) (_controls : TransportLeanin.Controls) :
    TransportLeanin.EA TransportLeanin.RawRead := do
  let n ← liftIOE (ε := TransportLeanin.Error)
    (gate.calls.modifyGet fun n => (n, n + 1))
  if n == 0 then
    pure (.data gate.response)
  else
    match gate.parkEntered, gate.parkRelease with
    | some entered, some release =>
        if n == 1 then do
          resolveJoin (ε := TransportLeanin.Error) entered ()
          let raw ← awaitJoin (ε := TransportLeanin.Error) release
          pure raw
        else
          serveRead gate
    | _, _ => serveRead gate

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
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/send-mailbox" }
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

def withClient (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (config : Config) (prefetch : ByteArray) (label : String)
    (body : Client → Gate → IO Bool)
    (queue : List TransportLeanin.RawRead := [])
    (park : Bool := false) : IO Bool := do
  let gate ← newGate prefetch queue park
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

def clientEnded (client : Client) : IO Bool :=
  BaseIO.toIO (ended? client)

def clientClosed (client : Client) : IO Bool :=
  BaseIO.toIO (closed? client)

def clientLocalClose (client : Client) : IO Bool :=
  BaseIO.toIO (localClose? client)

def mailboxPending (mailbox : SendMailbox) : IO Nat :=
  BaseIO.toIO (SendMailbox.pending mailbox)

def mailboxQueuedBytes (mailbox : SendMailbox) : IO Nat :=
  BaseIO.toIO (SendMailbox.queuedBytes mailbox)

def mailboxNextSeq (mailbox : SendMailbox) : IO Nat :=
  BaseIO.toIO (SendMailbox.nextSeq mailbox)

def closedError : Error :=
  .transport (.receiveFailed "the websocket client is closed")

def openJoin : EA (LeanIn.Task.Join Unit) :=
  liftIOE (ε := Error) (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))

/-! ## Scenario M1: mailbox identity, accounting, and off-lane enqueue -/

def runM1 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let peerClose := mustBytes (closeFrameBytes 1000 "")
  let clientConfig : Config :=
    { writeQueue := { maxQueuedMessages := 2, maxQueuedBytes := 1048576 } }
  let mainOk ← withClient lp e clientConfig ByteArray.empty
      "M1 default, override, bounds, and ended client"
      (queue := [TransportLeanin.RawRead.data peerClose]) fun client _gate => do
    let mut ok := true
    let mbDefault ← openMailbox client
    let mbExplicit ← openMailbox client
      { maxQueuedMessages := 3, maxQueuedBytes := 1048576 }
    ok := (← checkTrue "M1 two mailboxes have distinct ids"
      (mbDefault.id != mbExplicit.id)) && ok
    ok := (← checkTrue "M1 default mailbox id stays below later ids"
      (mbDefault.id < mbExplicit.id)) && ok
    let viaHandle ← openMailbox mbDefault.client
      { maxQueuedMessages := 1, maxQueuedBytes := 1048576 }
    ok := (← checkTrue "M1 handle carries the owning client"
      (viaHandle.id != mbDefault.id && viaHandle.id != mbExplicit.id)) && ok
    ok := (← checkEqNat "M1 initial pending is 0" 0 (← mailboxPending mbDefault)) && ok
    ok := (← checkEqNat "M1 initial queuedBytes is 0" 0 (← mailboxQueuedBytes mbDefault)) && ok
    ok := (← checkEqNat "M1 initial nextSeq is 1" 1 (← mailboxNextSeq mbDefault)) && ok
    let firstPayload := bytesOf [0x61]
    let secondPayload := bytesOf [0x01, 0x02, 0x03]
    let o1 ← SendMailbox.tryEnqueue mbDefault (textMsg "a")
    let o2 ← SendMailbox.tryEnqueue mbDefault (binaryMsg secondPayload)
    let o3 ← SendMailbox.tryEnqueue mbDefault (binaryMsg (bytesOf [0x09]))
    ok := (← checkOutcome "M1 first enqueue accepted seq 1" (.accepted 1) o1) && ok
    ok := (← checkOutcome "M1 second enqueue accepted seq 2" (.accepted 2) o2) && ok
    ok := (← checkOutcome "M1 full by maxQueuedMessages refuses the third" .full o3) && ok
    ok := (← checkEqNat "M1 pending counts two admitted" 2 (← mailboxPending mbDefault)) && ok
    ok := (← checkEqNat "M1 queuedBytes sums payloads"
      (firstPayload.size + secondPayload.size) (← mailboxQueuedBytes mbDefault)) && ok
    ok := (← checkEqNat "M1 nextSeq advanced to 3" 3 (← mailboxNextSeq mbDefault)) && ok
    let e1 ← SendMailbox.tryEnqueue mbExplicit (binaryMsg (bytesOf [0x11]))
    let e2 ← SendMailbox.tryEnqueue mbExplicit (binaryMsg (bytesOf [0x12]))
    let e3 ← SendMailbox.tryEnqueue mbExplicit (binaryMsg (bytesOf [0x13]))
    let e4 ← SendMailbox.tryEnqueue mbExplicit (binaryMsg (bytesOf [0x14]))
    ok := (← checkOutcome "M1 explicit override accepts seq 1" (.accepted 1) e1) && ok
    ok := (← checkOutcome "M1 explicit override accepts seq 2" (.accepted 2) e2) && ok
    ok := (← checkOutcome "M1 explicit override accepts seq 3" (.accepted 3) e3) && ok
    ok := (← checkOutcome "M1 explicit override fills at 3" .full e4) && ok
    ok := (← checkEqNat "M1 explicit mailbox nextSeq is 4" 4 (← mailboxNextSeq mbExplicit)) && ok
    ok := (← checkEqNat "M1 default mailbox nextSeq stays independent"
      3 (← mailboxNextSeq mbDefault)) && ok
    let bytesBox ← openMailbox client
      { maxQueuedMessages := 10, maxQueuedBytes := 4 }
    let b1 ← SendMailbox.tryEnqueue bytesBox (binaryMsg (bytesOf [0x21, 0x22]))
    ok := (← checkOutcome "M1 byte-bound mailbox accepts 2 octets" (.accepted 1) b1) && ok
    let b2 ← SendMailbox.tryEnqueue bytesBox (binaryMsg (bytesOf [0x23, 0x24, 0x25]))
    ok := (← checkOutcome "M1 maxQueuedBytes refuses an over-bound enqueue" .full b2) && ok
    ok := (← checkEqNat "M1 byte-bound full leaves pending unchanged"
      1 (← mailboxPending bytesBox)) && ok
    ok := (← checkEqNat "M1 byte-bound full leaves queuedBytes unchanged"
      2 (← mailboxQueuedBytes bytesBox)) && ok
    ok := (← checkEqNat "M1 byte-bound full leaves nextSeq unchanged"
      2 (← mailboxNextSeq bytesBox)) && ok
    let b3 ← SendMailbox.tryEnqueue bytesBox (binaryMsg (bytesOf [0x26, 0x27]))
    ok := (← checkOutcome "M1 enqueue exactly at the byte bound succeeds"
      (.accepted 2) b3) && ok
    let b4 ← SendMailbox.tryEnqueue bytesBox (binaryMsg (bytesOf [0x28]))
    ok := (← checkOutcome "M1 enqueue past the byte bound is full" .full b4) && ok
    let flushRes ← runEA lp e (flushMailbox client mbDefault)
    let logAfterFlush ← _gate.log.get
    let expectedBytes := sumEntrySizes logAfterFlush
    ok := (← checkFlush "M1 default mailbox flush" 2 expectedBytes 2 false flushRes) && ok
    ok := (← checkLogEntries "M1 enqueue preserves kind and payload"
      [ #[textFrame "a", binaryFrame secondPayload] ] logAfterFlush) && ok
    let closeOut ← runEA lp e ((close client))
    ok := (← checkOkUnit "M1 close completes" closeOut) && ok
    let pendingClosed ← mailboxPending mbDefault
    let bytesClosed ← mailboxQueuedBytes mbDefault
    let seqClosed ← mailboxNextSeq mbDefault
    let afterClose ← SendMailbox.tryEnqueue mbDefault (binaryMsg (bytesOf [0x77]))
    ok := (← checkOutcome "M1 tryEnqueue after ended client is closed"
      .closed afterClose) && ok
    ok := (← checkEqNat "M1 closed enqueue leaves pending unchanged"
      pendingClosed (← mailboxPending mbDefault)) && ok
    ok := (← checkEqNat "M1 closed enqueue leaves queuedBytes unchanged"
      bytesClosed (← mailboxQueuedBytes mbDefault)) && ok
    ok := (← checkEqNat "M1 closed enqueue leaves nextSeq unchanged"
      seqClosed (← mailboxNextSeq mbDefault)) && ok
    pure ok
  let offLaneOk ← withClient lp e ({} : Config) ByteArray.empty "M1 off-lane enqueue"
      fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
    let payloadA := bytesOf [0x31, 0x32]
    let payloadB := textMsg "remote"
    let worker : IO (Http.WebSocket.EnqueueOutcome × Http.WebSocket.EnqueueOutcome) := do
      let a ← SendMailbox.tryEnqueue mb (binaryMsg payloadA)
      let b ← SendMailbox.tryEnqueue mb payloadB
      pure (a, b)
    let task ← IO.asTask worker _root_.Task.Priority.dedicated
    let joined ← IO.wait task
    match joined with
    | .error error => do
        reportFailure "M1 off-lane tryEnqueue task completes" (toString error)
        ok := false
    | .ok (a, b) => do
        ok := (← checkOutcome "M1 off-lane first enqueue accepted seq 1"
          (.accepted 1) a) && ok
        ok := (← checkOutcome "M1 off-lane second enqueue accepted seq 2"
          (.accepted 2) b) && ok
        ok := (← checkEqNat "M1 off-lane enqueues are visible in pending"
          2 (← mailboxPending mb)) && ok
        let flushOut ← runEA lp e ((flushMailbox client mb))
        let log ← gate.log.get
        let expectedBytes := sumEntrySizes log
        ok := (← checkFlush "M1 owner flush drains off-lane entries"
          2 expectedBytes 2 false flushOut) && ok
        ok := (← checkLogEntries "M1 owner flush writes off-lane entries in order"
          [ #[binaryFrame payloadA, textFrame "remote"] ] log) && ok
        ok := (← checkEqNat "M1 off-lane entries drained from pending"
          0 (← mailboxPending mb)) && ok
    pure ok
  pure (mainOk && offLaneOk)

/-! ## Scenario M2: flush, coalescing, and FlushResult accounting -/

def runM2 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let coalescedOk ← withClient lp e ({} : Config) ByteArray.empty
      "M2 coalesced flush and accounting" fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 10, maxBatchBytes := 1000,
        coalesce := true }
    let mb2 ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 10, coalesce := true }
    let _ ← SendMailbox.tryEnqueue mb (textMsg "one")
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x01, 0x02]))
    let _ ← SendMailbox.tryEnqueue mb (textMsg "three")
    let _ ← SendMailbox.tryEnqueue mb2 (textMsg "two-a")
    let _ ← SendMailbox.tryEnqueue mb2 (textMsg "two-b")
    let logBefore ← gate.log.get
    let flushOut ← runEA lp e ((SendMailbox.flush mb))
    let logAfter ← gate.log.get
    let added := newLogEntries logBefore logAfter
    let expectedBytes := sumEntrySizes added
    ok := (← checkFlush "M2 coalesced flush reports cumulative fields"
      3 expectedBytes 3 false flushOut) && ok
    ok := (← checkLogEntries "M2 coalesced flush writes one batch in FIFO message order"
      [ #[textFrame "one", binaryFrame (bytesOf [0x01, 0x02]), textFrame "three"] ]
      added) && ok
    ok := (← checkEqNat "M2 flush drains pending to 0" 0 (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M2 flush drains queuedBytes to 0" 0 (← mailboxQueuedBytes mb)) && ok
    ok := (← checkEqNat "M2 flush leaves nextSeq at 4" 4 (← mailboxNextSeq mb)) && ok
    let emptyBefore ← gate.log.get
    let emptyOut ← runEA lp e ((flushMailbox client mb))
    let emptyAfter ← gate.log.get
    ok := (← checkFlush "M2 empty flush reports zero frames and current writtenSeq"
      0 0 3 false emptyOut) && ok
    ok := (← checkEmptyLog "M2 empty flush appends no write"
      (newLogEntries emptyBefore emptyAfter)) && ok
    let secondOut ← runEA lp e ((flushMailbox client mb2))
    let secondLog ← gate.log.get
    let secondEntry := newLogEntries emptyAfter secondLog
    ok := (← checkFlush "M2 second mailbox writtenSeq is per-mailbox"
      2 (sumEntrySizes secondEntry) 2 false secondOut) && ok
    ok := (← checkLogEntries "M2 second mailbox flush writes its own messages"
      [ #[textFrame "two-a", textFrame "two-b"] ] secondEntry) && ok
    let firstAgain ← runEA lp e ((flushMailbox client mb))
    ok := (← checkFlush "M2 first mailbox writtenSeq unaffected by second mailbox"
      0 0 3 false firstAgain) && ok
    pure ok
  let uncoalescedOk ← withClient lp e ({} : Config) ByteArray.empty
      "M2 coalesce false per-entry writes" fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 10, coalesce := false }
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x41]))
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x42, 0x43]))
    let logBefore ← gate.log.get
    let flushOut ← runEA lp e ((flushMailbox client mb))
    let logAfter ← gate.log.get
    let added := newLogEntries logBefore logAfter
    ok := (← checkFlush "M2 uncoalesced flush accounting"
      2 (sumEntrySizes added) 2 false flushOut) && ok
    ok := (← checkLogEntries "M2 coalesce false writes one entry per message in order"
      [ #[binaryFrame (bytesOf [0x41])], #[binaryFrame (bytesOf [0x42, 0x43])] ] added) && ok
    pure ok
  let fragmentedOk ← withClient lp e ({ outboundFragmentBytes := 2 } : Config)
      ByteArray.empty "M2 fragmented coalesced flush" fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
    let payload := bytesOf [0x01, 0x02, 0x03, 0x04, 0x05]
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg payload)
    let logBefore ← gate.log.get
    let flushOut ← runEA lp e ((flushMailbox client mb))
    let logAfter ← gate.log.get
    let added := newLogEntries logBefore logAfter
    ok := (← checkFlush "M2 fragmented flush counts wire frames and bytes"
      3 (sumEntrySizes added) 1 false flushOut) && ok
    let expected : Array Http.WebSocket.Frame := #[
      { fin := false, opcode := .binary, payload := payload.extract 0 2 },
      { fin := false, opcode := .continuation, payload := payload.extract 2 4 },
      { fin := true, opcode := .continuation, payload := payload.extract 4 5 }]
    ok := (← checkLogEntries "M2 fragmentation applies per message in one write"
      [ expected ] added) && ok
    pure ok
  let batchLimitOk ← withClient lp e ({} : Config) ByteArray.empty
      "M2 batch message limit leaves remainder" fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 2, maxBatchBytes := 1000,
        coalesce := true }
    for i in [1, 2, 3, 4, 5] do
      let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [i]))
    let log0 ← gate.log.get
    let first ← runEA lp e ((flushMailbox client mb))
    let log1 ← gate.log.get
    let added1 := newLogEntries log0 log1
    ok := (← checkFlush "M2 maxBatchMessages first flush" 2
      (sumEntrySizes added1) 2 false first) && ok
    ok := (← checkLogEntries "M2 maxBatchMessages first batch is FIFO"
      [ #[binaryFrame (bytesOf [1]), binaryFrame (bytesOf [2])] ] added1) && ok
    ok := (← checkEqNat "M2 maxBatchMessages leaves three pending"
      3 (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M2 maxBatchMessages leaves three bytes queued"
      3 (← mailboxQueuedBytes mb)) && ok
    let second ← runEA lp e ((flushMailbox client mb))
    let log2 ← gate.log.get
    let added2 := newLogEntries log1 log2
    ok := (← checkFlush "M2 maxBatchMessages second flush" 2
      (sumEntrySizes added2) 4 false second) && ok
    ok := (← checkLogEntries "M2 maxBatchMessages second batch is FIFO"
      [ #[binaryFrame (bytesOf [3]), binaryFrame (bytesOf [4])] ] added2) && ok
    let third ← runEA lp e ((flushMailbox client mb))
    let log3 ← gate.log.get
    let added3 := newLogEntries log2 log3
    ok := (← checkFlush "M2 maxBatchMessages third flush" 1
      (sumEntrySizes added3) 5 false third) && ok
    ok := (← checkLogEntries "M2 maxBatchMessages third batch is FIFO"
      [ #[binaryFrame (bytesOf [5])] ] added3) && ok
    ok := (← checkEqNat "M2 maxBatchMessages drains pending"
      0 (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M2 maxBatchMessages drains queuedBytes"
      0 (← mailboxQueuedBytes mb)) && ok
    pure ok
  let batchBytesOk ← withClient lp e ({} : Config) ByteArray.empty
      "M2 batch byte limit leaves remainder" fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 10, maxBatchBytes := 4,
        coalesce := true }
    let p1 := bytesOf [0x51, 0x52, 0x53]
    let p2 := bytesOf [0x54, 0x55, 0x56]
    let p3 := bytesOf [0x57]
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg p1)
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg p2)
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg p3)
    let log0 ← gate.log.get
    let first ← runEA lp e ((flushMailbox client mb))
    let log1 ← gate.log.get
    let added1 := newLogEntries log0 log1
    ok := (← checkFlush "M2 maxBatchBytes first flush" 1
      (sumEntrySizes added1) 1 false first) && ok
    ok := (← checkLogEntries "M2 maxBatchBytes first batch"
      [ #[binaryFrame p1] ] added1) && ok
    ok := (← checkEqNat "M2 maxBatchBytes leaves two pending"
      2 (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M2 maxBatchBytes leaves four bytes queued"
      4 (← mailboxQueuedBytes mb)) && ok
    let second ← runEA lp e ((flushMailbox client mb))
    let log2 ← gate.log.get
    let added2 := newLogEntries log1 log2
    ok := (← checkFlush "M2 maxBatchBytes second flush" 2
      (sumEntrySizes added2) 3 false second) && ok
    ok := (← checkLogEntries "M2 maxBatchBytes second batch fits the remaining bound"
      [ #[binaryFrame p2, binaryFrame p3] ] added2) && ok
    ok := (← checkEqNat "M2 maxBatchBytes drains pending"
      0 (← mailboxPending mb)) && ok
    pure ok
  pure (coalescedOk && uncoalescedOk && fragmentedOk && batchLimitOk && batchBytesOk)

/-! ## Scenario M3: offer parking, close fence, close drain order, peer close -/

def drainOfferProgram (client : Client) (mb : SendMailbox)
    (offeredMsg : OutboundMessage) : EA (Except Error EnqueueOutcome) := do
  let entered ← openJoin
  let task ← LeanIn.Task.MonadAsync.spawn (do
    resolveJoin (ε := Error) entered ()
    captureEA (SendMailbox.offer mb offeredMsg))
  awaitJoin (ε := Error) entered
  let flushOut ← captureEA (flushMailbox client mb)
  match flushOut with
  | .error error => throw error
  | .ok _ => pure ()
  LeanIn.Task.MonadAwait.await task

def parkedOfferCloseProgram (client : Client) (mb : SendMailbox)
    (offeredMsg : OutboundMessage) :
    EA (Except Error Unit × Except Error EnqueueOutcome) := do
  let entered ← openJoin
  let task ← LeanIn.Task.MonadAsync.spawn (do
    resolveJoin (ε := Error) entered ()
    captureEA (SendMailbox.offer mb offeredMsg))
  awaitJoin (ε := Error) entered
  let closeOut ← captureEA (close client)
  let offered ← LeanIn.Task.MonadAwait.await task
  pure (closeOut, offered)

def parkedOfferReceiveProgram (client : Client) (mb : SendMailbox)
    (offeredMsg : OutboundMessage) :
    EA (Except Error (Option Message) × Except Error EnqueueOutcome) := do
  let entered ← openJoin
  let task ← LeanIn.Task.MonadAsync.spawn (do
    resolveJoin (ε := Error) entered ()
    captureEA (SendMailbox.offer mb offeredMsg))
  awaitJoin (ε := Error) entered
  let received ← captureEA (receive? client)
  let offered ← LeanIn.Task.MonadAwait.await task
  pure (received, offered)

def parkedOfferFlushProgram (client : Client) (mb : SendMailbox)
    (offeredMsg : OutboundMessage) :
    EA (Except Error FlushResult × Except Error EnqueueOutcome) := do
  let entered ← openJoin
  let task ← LeanIn.Task.MonadAsync.spawn (do
    resolveJoin (ε := Error) entered ()
    captureEA (SendMailbox.offer mb offeredMsg))
  awaitJoin (ε := Error) entered
  let flushOut ← captureEA (flushMailbox client mb)
  let offered ← LeanIn.Task.MonadAwait.await task
  pure (flushOut, offered)

def runM3 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let peerClose := mustBytes (closeFrameBytes 1000 "")
  let closeClientFrame : Http.WebSocket.Frame :=
    { fin := true, opcode := .close, payload := closePayload 1000 "" }
  let parkingOk ← withClient lp e ({ writeQueue := { maxQueuedMessages := 1 } } : Config)
      ByteArray.empty "M3 offer parks then flush wakes it" fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 1, maxBatchMessages := 4, coalesce := true }
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x61]))
    let offeredMsg := binaryMsg (bytesOf [0x62])
    let offered ← runCaptured lp e (drainOfferProgram client mb offeredMsg)
    ok := (← checkOfferOutcome "M3 draining one entry admits the offered message next"
      (.accepted 2) offered) && ok
    ok := (← checkEqNat "M3 one message remains pending after wake"
      1 (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M3 nextSeq advanced to 3 after wake"
      3 (← mailboxNextSeq mb)) && ok
    let log ← gate.log.get
    ok := (← checkLogEntries "M3 first flush wrote the original message"
      [ #[binaryFrame (bytesOf [0x61])] ] (log.take 1)) && ok
    let logBefore ← gate.log.get
    let flushOut ← runEA lp e ((flushMailbox client mb))
    let logAfter ← gate.log.get
    let added := newLogEntries logBefore logAfter
    ok := (← checkFlush "M3 flush writes the offered message with seq 2"
      1 (sumEntrySizes added) 2 false flushOut) && ok
    ok := (← checkLogEntries "M3 offered message payload and order"
      [ #[binaryFrame (bytesOf [0x62])] ] added) && ok
    pure ok
  let closeOk ← withClient lp e ({ writeQueue := { maxQueuedMessages := 1 } } : Config)
      ByteArray.empty "M3 close fences drains admitted then close frame"
      (queue := [TransportLeanin.RawRead.data peerClose]) fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 1, maxBatchMessages := 8, coalesce := true }
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x71]))
    let offeredMsg := binaryMsg (bytesOf [0x72])
    let (closeOut, offered) ← runPair lp e
      (parkedOfferCloseProgram client mb offeredMsg)
    ok := (← checkOkUnit "M3 close completes the handshake" closeOut) && ok
    ok := (← checkOfferOutcome "M3 close wakes the parked offer closed"
      .closed offered) && ok
    ok := (← checkEqNat "M3 no offered message was admitted"
      2 (← mailboxNextSeq mb)) && ok
    ok := (← checkEqNat "M3 admitted message drained by close"
      0 (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M3 queuedBytes drained by close"
      0 (← mailboxQueuedBytes mb)) && ok
    let log ← gate.log.get
    ok := (← checkLogEntries "M3 close drains mailbox FIFO then writes the close frame"
      [ #[binaryFrame (bytesOf [0x71])], #[closeClientFrame] ] log) && ok
    ok := (← checkEqNat "M3 carrier released once by close" 1 (← gate.closes.get)) && ok
    ok := (← checkTrue "M3 ended? is true after close" (← clientEnded client)) && ok
    ok := (← checkTrue "M3 closed? is true after close" (← clientClosed client)) && ok
    let afterClosed ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x73]))
    ok := (← checkOutcome "M3 tryEnqueue after close fence is closed"
      .closed afterClosed) && ok
    let logBeforeFlush ← gate.log.get
    let flushAfter ← runEA lp e ((flushMailbox client mb))
    let logAfterFlush ← gate.log.get
    ok := (← checkFlush "M3 flush after fence drains nothing and reports closed"
      0 0 1 true flushAfter) && ok
    ok := (← checkEmptyLog "M3 flush after fence writes nothing"
      (newLogEntries logBeforeFlush logAfterFlush)) && ok
    let repeatFlush ← runEA lp e ((flushMailbox client mb))
    let logAfterRepeat ← gate.log.get
    ok := (← checkFlush "M3 repeated flush after fence returns the same zero/closed result"
      0 0 1 true repeatFlush) && ok
    ok := (← checkEmptyLog "M3 repeated flush after fence writes nothing"
      (newLogEntries logAfterFlush logAfterRepeat)) && ok
    let batchOut ← runEA lp e ((sendBatch client #[binaryMsg (bytesOf [0x74])]))
    ok := (← checkErrorEq "M3 sendBatch after close fence refuses with closed transport error"
      closedError batchOut) && ok
    let emptyBatchOut ← runEA lp e ((sendBatch client #[]))
    ok := (← checkErrorEq "M3 empty sendBatch after close fence refuses with closed transport error"
      closedError emptyBatchOut) && ok
    let offerAfter ← runEA lp e ((SendMailbox.offer mb offeredMsg))
    ok := (← checkOfferOutcome "M3 offer after close fence returns closed"
      .closed offerAfter) && ok
    let logFinal ← gate.log.get
    ok := (← checkEmptyLog "M3 no frame written after the close frame"
      (newLogEntries logAfterRepeat logFinal)) && ok
    pure ok
  let peerCloseOk ← withClient lp e ({ writeQueue := { maxQueuedMessages := 1 } } : Config)
      peerClose "M3 peer close fences mailboxes and leaves pending untouched on flush"
      fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 1, maxBatchMessages := 8, coalesce := true }
    let payload := bytesOf [0x81, 0x82]
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg payload)
    let offeredMsg := binaryMsg (bytesOf [0x83])
    let (received, offered) ← runPair lp e
      (parkedOfferReceiveProgram client mb offeredMsg)
    ok := (← checkMessageOpt "M3 peer close is delivered"
      (some (.close (some 1000) "")) received) && ok
    ok := (← checkOfferOutcome "M3 peer close wakes the parked offer closed"
      .closed offered) && ok
    ok := (← checkTrue "M3 peer close ended the client" (← clientEnded client)) && ok
    let afterPeer ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x84]))
    ok := (← checkOutcome "M3 tryEnqueue after peer close is closed"
      .closed afterPeer) && ok
    ok := (← checkEqNat "M3 peer close leaves pending unchanged"
      1 (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M3 peer close leaves queuedBytes unchanged"
      payload.size (← mailboxQueuedBytes mb)) && ok
    ok := (← checkEqNat "M3 peer close leaves nextSeq unchanged"
      2 (← mailboxNextSeq mb)) && ok
    let logBefore ← gate.log.get
    ok := (← checkLogEntries "M3 peer close echo is written once"
      [ #[{ fin := true, opcode := .close, payload := ByteArray.empty }] ] logBefore) && ok
    let flushAfter ← runEA lp e ((flushMailbox client mb))
    let logAfter ← gate.log.get
    let added := newLogEntries logBefore logAfter
    ok := (← checkFlush "M3 flush after peer close returns zero frames and closed"
      0 0 0 true flushAfter) && ok
    ok := (← checkEmptyLog "M3 flush after peer close writes nothing"
      added) && ok
    ok := (← checkEqNat "M3 flush after peer close leaves pending untouched"
      1 (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M3 flush after peer close leaves queuedBytes untouched"
      payload.size (← mailboxQueuedBytes mb)) && ok
    ok := (← checkEqNat "M3 flush after peer close leaves nextSeq untouched"
      2 (← mailboxNextSeq mb)) && ok
    let repeatFlush ← runEA lp e ((flushMailbox client mb))
    let logAfterRepeat ← gate.log.get
    ok := (← checkFlush "M3 repeated flush after peer close returns the same zero/closed result"
      0 0 0 true repeatFlush) && ok
    ok := (← checkEmptyLog "M3 repeated flush after peer close writes nothing"
      (newLogEntries logAfter logAfterRepeat)) && ok
    ok := (← checkEqNat "M3 repeated flush leaves pending untouched"
      1 (← mailboxPending mb)) && ok
    pure ok
  let writeFailureOk ← withClient lp e ({ writeQueue := { maxQueuedMessages := 1 } } : Config)
      ByteArray.empty "M3 terminal write failure fences mailboxes and wakes offer"
      fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 1, maxBatchMessages := 8, coalesce := true }
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x91]))
    gate.failWriteAt.set (some 0)
    let (flushOut, offered) ← runPair lp e
      (parkedOfferFlushProgram client mb (binaryMsg (bytesOf [0x92])))
    ok := (← checkErrorEq "M3 terminal write failure reports its transport cause"
      (.transport (.sendFailed "scripted write failure")) flushOut) && ok
    ok := (← checkOfferOutcome "M3 terminal write failure wakes the parked offer closed"
      .closed offered) && ok
    ok := (← checkTrue "M3 terminal write failure ends the client"
      (← clientEnded client)) && ok
    let log ← gate.log.get
    ok := (← checkEmptyLog "M3 failed write writes no frame" log) && ok
    let afterFail ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x93]))
    ok := (← checkOutcome "M3 tryEnqueue after terminal failure is closed"
      .closed afterFail) && ok
    pure ok
  pure (parkingOk && closeOk && peerCloseOk && writeFailureOk)

/-! ## Scenario M4: flush and sendBatch serialization -/

def twoFlushProgram (client : Client) (mb : SendMailbox) :
    EA (Except Error FlushResult × Except Error FlushResult) := do
  let start ← openJoin
  let t1 ← LeanIn.Task.MonadAsync.spawn (do
    awaitJoin (ε := Error) start
    captureEA (flushMailbox client mb))
  let t2 ← LeanIn.Task.MonadAsync.spawn (do
    awaitJoin (ε := Error) start
    captureEA (flushMailbox client mb))
  resolveJoin (ε := Error) start ()
  let r1 ← LeanIn.Task.MonadAwait.await t1
  let r2 ← LeanIn.Task.MonadAwait.await t2
  pure (r1, r2)

def flushBatchProgram (client : Client) (mb : SendMailbox)
    (messages : Array OutboundMessage) :
    EA (Except Error FlushResult × Except Error Unit) := do
  let start ← openJoin
  let t1 ← LeanIn.Task.MonadAsync.spawn (do
    awaitJoin (ε := Error) start
    captureEA (flushMailbox client mb))
  let t2 ← LeanIn.Task.MonadAsync.spawn (do
    awaitJoin (ε := Error) start
    captureEA (sendBatch client messages))
  resolveJoin (ε := Error) start ()
  let r1 ← LeanIn.Task.MonadAwait.await t1
  let r2 ← LeanIn.Task.MonadAwait.await t2
  pure (r1, r2)

def twoMailboxFlushProgram (client : Client) (mb1 mb2 : SendMailbox) :
    EA (Except Error FlushResult × Except Error FlushResult) := do
  let start ← openJoin
  let t1 ← LeanIn.Task.MonadAsync.spawn (do
    awaitJoin (ε := Error) start
    captureEA (flushMailbox client mb1))
  let t2 ← LeanIn.Task.MonadAsync.spawn (do
    awaitJoin (ε := Error) start
    captureEA (flushMailbox client mb2))
  resolveJoin (ε := Error) start ()
  let r1 ← LeanIn.Task.MonadAwait.await t1
  let r2 ← LeanIn.Task.MonadAwait.await t2
  pure (r1, r2)

def flushWrittenSeqs (r1 r2 : Except Error FlushResult) :
    List Nat × Nat :=
  let seqOf
    | .ok result => result.writtenSeq
    | .error _ => 0
  let framesOf
    | .ok result => result.framesWritten
    | .error _ => 0
  let a := seqOf r1
  let b := seqOf r2
  let frames := framesOf r1 + framesOf r2
  let seqs := if a ≤ b then [a, b] else [b, a]
  (seqs, frames)

def runM4 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let sameMailboxOk ← withClient lp e ({} : Config) ByteArray.empty
      "M4 concurrent same-mailbox flushes write each message once" fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 2, coalesce := true }
    for i in [1, 2, 3, 4] do
      let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [i]))
    let (r1, r2) ← runPair lp e (twoFlushProgram client mb)
    let (seqs, frames) := flushWrittenSeqs r1 r2
    ok := (← checkEq "M4 concurrent flush writtenSeq set is [2, 4]"
      [2, 4] seqs) && ok
    ok := (← checkEqNat "M4 concurrent flushes wrote four frames total" 4 frames) && ok
    ok := (← checkTrue "M4 first concurrent flush succeeded"
      (match r1 with | .ok _ => true | .error _ => false)) && ok
    ok := (← checkTrue "M4 second concurrent flush succeeded"
      (match r2 with | .ok _ => true | .error _ => false)) && ok
    let log ← gate.log.get
    ok := (← checkLogEntries "M4 concurrent flushes write every message once in FIFO order"
      [ #[binaryFrame (bytesOf [1]), binaryFrame (bytesOf [2])],
        #[binaryFrame (bytesOf [3]), binaryFrame (bytesOf [4])] ] log) && ok
    ok := (← checkEqNat "M4 concurrent flushes drain pending"
      0 (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M4 concurrent flushes leave nextSeq at 5"
      5 (← mailboxNextSeq mb)) && ok
    pure ok
  let flushBatchOk ← withClient lp e ({} : Config) ByteArray.empty
      "M4 flush and sendBatch serialize through the write slot" fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 10, coalesce := true }
    let mailboxPayloadA := bytesOf [0xA1]
    let mailboxPayloadB := bytesOf [0xA2]
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg mailboxPayloadA)
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg mailboxPayloadB)
    let batchA := bytesOf [0xB1]
    let batchB := bytesOf [0xB2]
    let messages := #[binaryMsg batchA, binaryMsg batchB]
    let (flushOut, batchOut) ← runPair lp e (flushBatchProgram client mb messages)
    ok := (← checkTrue "M4 concurrent flush succeeded"
      (match flushOut with | .ok _ => true | .error _ => false)) && ok
    ok := (← checkOkUnit "M4 concurrent sendBatch succeeded" batchOut) && ok
    let log ← gate.log.get
    let flushEntry : Array Http.WebSocket.Frame :=
      #[binaryFrame mailboxPayloadA, binaryFrame mailboxPayloadB]
    let batchEntry : Array Http.WebSocket.Frame :=
      #[binaryFrame batchA, binaryFrame batchB]
    ok := (← checkEqNat "M4 flush and sendBatch produce two carrier writes" 2 log.length) && ok
    let entries := log.map framesOfEntry
    let hasFlush := entries.any (fun frames => frames == flushEntry)
    let hasBatch := entries.any (fun frames => frames == batchEntry)
    ok := (← checkTrue "M4 one carrier write is the whole flush batch" hasFlush) && ok
    ok := (← checkTrue "M4 one carrier write is the whole sendBatch batch" hasBatch) && ok
    match flushOut with
    | .ok result =>
        let matching := log.filter fun entry => framesOfEntry entry == flushEntry
        let expectedBytes := sumEntrySizes matching
        ok := (← checkEqNat "M4 flush framesWritten is 2" 2 result.framesWritten) && ok
        ok := (← checkEqNat "M4 flush bytesWritten is its carrier write"
          expectedBytes result.bytesWritten) && ok
        ok := (← checkEqNat "M4 flush writtenSeq is 2" 2 result.writtenSeq) && ok
        ok := (← checkEq "M4 flush closed is false" false result.closed) && ok
    | .error error =>
        reportFailure "M4 flush result fields" (reprStr error)
        ok := false
    ok := (← checkEqNat "M4 flush and sendBatch drain mailbox pending"
      0 (← mailboxPending mb)) && ok
    pure ok
  let twoMailboxOk ← withClient lp e ({} : Config) ByteArray.empty
      "M4 concurrent flushes of two mailboxes keep per-mailbox accounting" fun client gate => do
    let mut ok := true
    let mb1 ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 10, coalesce := true }
    let mb2 ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 10, coalesce := true }
    let _ ← SendMailbox.tryEnqueue mb1 (binaryMsg (bytesOf [1]))
    let _ ← SendMailbox.tryEnqueue mb1 (binaryMsg (bytesOf [2]))
    let _ ← SendMailbox.tryEnqueue mb2 (binaryMsg (bytesOf [3]))
    let _ ← SendMailbox.tryEnqueue mb2 (binaryMsg (bytesOf [4]))
    let _ ← SendMailbox.tryEnqueue mb2 (binaryMsg (bytesOf [5]))
    let (r1, r2) ← runPair lp e (twoMailboxFlushProgram client mb1 mb2)
    match r1, r2 with
    | .ok f1, .ok f2 => do
        ok := (← checkEqNat "M4 first mailbox writtenSeq is 2" 2 f1.writtenSeq) && ok
        ok := (← checkEqNat "M4 second mailbox writtenSeq is 3" 3 f2.writtenSeq) && ok
        ok := (← checkEqNat "M4 first mailbox framesWritten is 2" 2 f1.framesWritten) && ok
        ok := (← checkEqNat "M4 second mailbox framesWritten is 3" 3 f2.framesWritten) && ok
        ok := (← checkEq "M4 first mailbox closed is false" false f1.closed) && ok
        ok := (← checkEq "M4 second mailbox closed is false" false f2.closed) && ok
    | _, _ => do
        reportFailure "M4 two-mailbox flush results" "one or both concurrent flushes failed"
        ok := false
    let log ← gate.log.get
    let entryA : Array Http.WebSocket.Frame :=
      #[binaryFrame (bytesOf [1]), binaryFrame (bytesOf [2])]
    let entryB : Array Http.WebSocket.Frame :=
      #[binaryFrame (bytesOf [3]), binaryFrame (bytesOf [4]), binaryFrame (bytesOf [5])]
    ok := (← checkEqNat "M4 two-mailbox flushes produce two carrier writes"
      2 log.length) && ok
    let entries := log.map framesOfEntry
    ok := (← checkTrue "M4 first mailbox frames stay whole"
      (entries.any (fun frames => frames == entryA))) && ok
    ok := (← checkTrue "M4 second mailbox frames stay whole"
      (entries.any (fun frames => frames == entryB))) && ok
    ok := (← checkEqNat "M4 first mailbox pending drained"
      0 (← mailboxPending mb1)) && ok
    ok := (← checkEqNat "M4 second mailbox pending drained"
      0 (← mailboxPending mb2)) && ok
    ok := (← checkEqNat "M4 first mailbox nextSeq is 3"
      3 (← mailboxNextSeq mb1)) && ok
    ok := (← checkEqNat "M4 second mailbox nextSeq is 4"
      4 (← mailboxNextSeq mb2)) && ok
    pure ok
  pure (sameMailboxOk && flushBatchOk && twoMailboxOk)

/-! ## Scenario M5: sendBatch semantics -/

def awaitCloseThenSendBatchProgram (client : Client) (entered : LeanIn.Task.Join Unit)
    (release : LeanIn.Task.Join TransportLeanin.RawRead)
    (peerClose : ByteArray) :
    EA (Except Error Unit × Except Error Unit × Except Error Unit) := do
  let closeTask ← LeanIn.Task.MonadAsync.spawn (captureEA (close client))
  awaitJoin (ε := Error) entered
  let refused ← captureEA (sendBatch client #[binaryMsg (bytesOf [0x5A])])
  resolveJoin (ε := Error) release
    (TransportLeanin.RawRead.data peerClose)
  let closeOut ← LeanIn.Task.MonadAwait.await closeTask
  let emptyAfter ← captureEA (sendBatch client #[])
  pure (refused, closeOut, emptyAfter)

def runM5 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let peerClose := mustBytes (closeFrameBytes 1000 "")
  let closeClientFrame : Http.WebSocket.Frame :=
    { fin := true, opcode := .close, payload := closePayload 1000 "" }
  let batchOk ← withClient lp e ({ outboundFragmentBytes := 3 } : Config)
      ByteArray.empty "M5 sendBatch ordered coalesced frames" fun client gate => do
    let mut ok := true
    let textPayload := utf8 "abcde"
    let binaryPayload := bytesOf [10, 11, 12, 13, 14]
    let messages := #[
      msg .text textPayload,
      msg .binary binaryPayload,
      textMsg "hi"]
    let out ← runEA lp e ((sendBatch client messages))
    ok := (← checkOkUnit "M5 sendBatch succeeds" out) && ok
    let log ← gate.log.get
    let expected : Array Http.WebSocket.Frame := #[
      { fin := false, opcode := .text, payload := textPayload.extract 0 3 },
      { fin := true, opcode := .continuation, payload := textPayload.extract 3 5 },
      { fin := false, opcode := .binary, payload := binaryPayload.extract 0 3 },
      { fin := true, opcode := .continuation, payload := binaryPayload.extract 3 5 },
      { fin := true, opcode := .text, payload := utf8 "hi" }]
    ok := (← checkLogEntries "M5 sendBatch emits one coalesced write of ordered frames"
      [ expected ] log) && ok
    let emptyOut ← runEA lp e ((sendBatch client #[]))
    ok := (← checkOkUnit "M5 empty sendBatch succeeds" emptyOut) && ok
    let logAfterEmpty ← gate.log.get
    ok := (← checkEmptyLog "M5 empty sendBatch writes nothing"
      (newLogEntries log logAfterEmpty)) && ok
    pure ok
  let limitOk ← withClient lp e ({ maxOutboundMessageBytes := some 3 } : Config)
      ByteArray.empty "M5 sendBatch oversize is nonterminal" fun client gate => do
    let mut ok := true
    let firstOut ← runEA lp e ((sendBatch client
      #[binaryMsg (bytesOf [0x01, 0x02, 0x03])]))
    ok := (← checkOkUnit "M5 in-limit sendBatch succeeds" firstOut) && ok
    let log1 ← gate.log.get
    let binaryOver ← runEA lp e ((sendBatch client
      #[binaryMsg (bytesOf [0x01, 0x02, 0x03, 0x04])]))
    ok := (← checkErrorEq "M5 oversized binary sendBatch refuses with .messageLimit"
      (.messageLimit 3) binaryOver) && ok
    let textOver ← runEA lp e ((sendBatch client #[textMsg "éé"]))
    ok := (← checkErrorEq "M5 oversized UTF-8 text sendBatch refuses by payload bytes"
      (.messageLimit 3) textOver) && ok
    let mixedOver ← runEA lp e ((sendBatch client
      #[textMsg "abc", binaryMsg (bytesOf [0x01, 0x02, 0x03, 0x04])]))
    ok := (← checkErrorEq "M5 mixed oversized batch refuses before any write"
      (.messageLimit 3) mixedOver) && ok
    let log2 ← gate.log.get
    ok := (← checkEmptyLog "M5 refused batches write nothing"
      (newLogEntries log1 log2)) && ok
    ok := (← checkTrue "M5 refused batch leaves client open"
      (!(← clientEnded client) && !(← clientClosed client))) && ok
    let laterBatch ← runEA lp e ((sendBatch client #[textMsg "abc"]))
    ok := (← checkOkUnit "M5 later in-limit sendBatch succeeds" laterBatch) && ok
    let laterText ← runEA lp e ((sendText client "a"))
    ok := (← checkOkUnit "M5 later sendText succeeds" laterText) && ok
    let mb ← openMailbox client
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x0A, 0x0B]))
    let laterFlush ← runEA lp e ((flushMailbox client mb))
    ok := (← checkTrue "M5 later flushMailbox succeeds"
      (match laterFlush with | .ok _ => true | .error _ => false)) && ok
    let log3 ← gate.log.get
    ok := (← checkLogEntries "M5 later sends write exact frames after refusals"
      [ #[binaryFrame (bytesOf [0x01, 0x02, 0x03])],
        #[textFrame "abc"],
        #[textFrame "a"],
        #[binaryFrame (bytesOf [0x0A, 0x0B])] ] log3) && ok
    pure ok
  let fenceOk ← withClient lp e ({} : Config) ByteArray.empty
      "M5 sendBatch after close fence refuses closed transport error" (park := true)
      fun client gate => do
    let mut ok := true
    let some entered := gate.parkEntered | pure false
    let some release := gate.parkRelease | pure false
    let (refused, closeOut, emptyAfter) ← runTriple lp e
      (awaitCloseThenSendBatchProgram client entered release peerClose)
    ok := (← checkErrorEq "M5 sendBatch after close fence refuses closed transport error"
      closedError refused) && ok
    ok := (← checkErrorEq "M5 empty sendBatch after close fence refuses closed transport error"
      closedError emptyAfter) && ok
    ok := (← checkOkUnit "M5 close completes after fence test" closeOut) && ok
    let log ← gate.log.get
    ok := (← checkLogEntries "M5 refused sendBatch writes nothing and only close frame is sent"
      [ #[closeClientFrame] ] log) && ok
    pure ok
  pure (batchOk && limitOk && fenceOk)

/-! ## Scenario M6: sendPing and control priority -/

def runM6 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let peerClose := mustBytes (closeFrameBytes 1000 "")
  let pingOk ← withClient lp e ({} : Config) ByteArray.empty
      "M6 sendPing framing, size bound, and nonterminal refusal" fun client gate => do
    let mut ok := true
    let payload5 := bytesOf [0x01, 0x02, 0x03, 0x04, 0x05]
    let pingOut ← runEA lp e ((sendPing client payload5))
    ok := (← checkOkUnit "M6 sendPing with 5 octets succeeds" pingOut) && ok
    let log1 ← gate.log.get
    let maskedCheck := match log1 with
      | [entry] =>
          match Http.WebSocket.decodeClient entry with
          | .ok (.complete frame rest) =>
              frame.fin && frame.opcode == .ping
                && frame.payload == payload5 && rest.isEmpty
          | _ => false
      | _ => false
    ok := (← checkTrue "M6 sendPing writes one masked ping with the exact payload"
      maskedCheck) && ok
    let ping125 := ByteArray.mk (Array.mk (List.replicate 125 (0xAB : UInt8)))
    let ok125 ← runEA lp e ((sendPing client ping125))
    ok := (← checkOkUnit "M6 sendPing with 125 octets succeeds" ok125) && ok
    let log2 ← gate.log.get
    ok := (← checkLogEntries "M6 125-octet ping frame payload"
      [ #[finalFrame .ping payload5], #[finalFrame .ping ping125] ] log2) && ok
    let ping126 := ByteArray.mk (Array.mk (List.replicate 126 (0xCD : UInt8)))
    let overOut ← runEA lp e ((sendPing client ping126))
    ok := (← checkErrorEq "M6 ping over 125 octets refuses with typed protocol error"
      (.protocol "ping payload exceeds 125 octets") overOut) && ok
    let log3 ← gate.log.get
    ok := (← checkEmptyLog "M6 oversized ping writes nothing"
      (newLogEntries log2 log3)) && ok
    ok := (← checkTrue "M6 oversized ping leaves client open"
      (!(← clientEnded client) && !(← clientClosed client))) && ok
    let laterPing ← runEA lp e ((sendPing client (utf8 "p")))
    ok := (← checkOkUnit "M6 later in-limit ping succeeds" laterPing) && ok
    let laterText ← runEA lp e ((sendText client "hi"))
    ok := (← checkOkUnit "M6 later sendText succeeds" laterText) && ok
    let log4 ← gate.log.get
    ok := (← checkLogEntries "M6 frames after refusal are written normally"
      [ #[finalFrame .ping payload5],
        #[finalFrame .ping ping125],
        #[finalFrame .ping (utf8 "p")],
        #[textFrame "hi"] ] log4) && ok
    pure ok
  let priorityOk ← withClient lp e ({} : Config) ByteArray.empty
      "M6 ping priority ahead of unflushed mailbox frames" fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 10, coalesce := true }
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0xE1]))
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0xE2]))
    let beforePending ← mailboxPending mb
    let beforeBytes ← mailboxQueuedBytes mb
    let pingP ← runEA lp e ((sendPing client (bytesOf [0x0F])))
    ok := (← checkOkUnit "M6 ping with queued mailbox entries succeeds" pingP) && ok
    let log1 ← gate.log.get
    ok := (← checkLogEntries "M6 ping writes immediately as its own carrier write"
      [ #[finalFrame .ping (bytesOf [0x0F])] ] log1) && ok
    ok := (← checkEqNat "M6 ping does not change mailbox pending"
      beforePending (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M6 ping does not change mailbox queuedBytes"
      beforeBytes (← mailboxQueuedBytes mb)) && ok
    ok := (← checkEqNat "M6 ping does not change mailbox nextSeq"
      3 (← mailboxNextSeq mb)) && ok
    let flushOut ← runEA lp e ((flushMailbox client mb))
    let log2 ← gate.log.get
    let added := newLogEntries log1 log2
    ok := (← checkFlush "M6 flush after ping reports mailbox sequence unaffected"
      2 (sumEntrySizes added) 2 false flushOut) && ok
    ok := (← checkLogEntries "M6 ping precedes the coalesced mailbox write"
      [ #[finalFrame .ping (bytesOf [0x0F])],
        #[binaryFrame (bytesOf [0xE1]), binaryFrame (bytesOf [0xE2])] ]
      log2) && ok
    pure ok
  let closedOk ← withClient lp e ({} : Config) ByteArray.empty
      "M6 sendPing after end refuses closed transport error"
      (queue := [TransportLeanin.RawRead.data peerClose]) fun client gate => do
    let mut ok := true
    let closeOut ← runEA lp e ((close client))
    ok := (← checkOkUnit "M6 close completes before ping refusal" closeOut) && ok
    let logBefore ← gate.log.get
    let pingOut ← runEA lp e ((sendPing client (utf8 "x")))
    ok := (← checkErrorEq "M6 sendPing after ended/closed refuses closed transport error"
      closedError pingOut) && ok
    let logAfter ← gate.log.get
    ok := (← checkEmptyLog "M6 refused ping after close writes nothing"
      (newLogEntries logBefore logAfter)) && ok
    pure ok
  pure (pingOk && priorityOk && closedOk)

/-! ## Scenario M7: explicit flush `.messageLimit` restoration and close terminal refusal -/

def runM7 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let nonTerminalOk ← withClient lp e ({ maxOutboundMessageBytes := some 3 } : Config)
      ByteArray.empty "M7 flush messageLimit is nonterminal and restores queue"
      fun client gate => do
    let mut ok := true
    let mb1 ← openMailbox client
      { maxQueuedMessages := 10, maxBatchMessages := 10, coalesce := true }
    let fitting := bytesOf [0x41, 0x42]
    let oversized := bytesOf [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07]
    let o1 ← SendMailbox.tryEnqueue mb1 (binaryMsg fitting)
    let o2 ← SendMailbox.tryEnqueue mb1 (binaryMsg oversized)
    ok := (← checkOutcome "M7 fitting entry accepted seq 1" (.accepted 1) o1) && ok
    ok := (← checkOutcome "M7 oversized entry accepted seq 2" (.accepted 2) o2) && ok
    let pendingBefore ← mailboxPending mb1
    let bytesBefore ← mailboxQueuedBytes mb1
    let seqBefore ← mailboxNextSeq mb1
    let log0 ← gate.log.get
    let flush1 ← runEA lp e ((flushMailbox client mb1))
    ok := (← checkErrorEq "M7 mixed batch flush refuses with .messageLimit"
      (.messageLimit 3) flush1) && ok
    let log1 ← gate.log.get
    ok := (← checkEmptyLog "M7 refused mixed batch writes nothing"
      (newLogEntries log0 log1)) && ok
    ok := (← checkTrue "M7 refused flush leaves client open"
      (!(← clientEnded client) && !(← clientClosed client) && !(← clientLocalClose client))) && ok
    ok := (← checkEqNat "M7 refused flush restores pending"
      pendingBefore (← mailboxPending mb1)) && ok
    ok := (← checkEqNat "M7 refused flush restores queuedBytes"
      bytesBefore (← mailboxQueuedBytes mb1)) && ok
    ok := (← checkEqNat "M7 refused flush restores nextSeq"
      seqBefore (← mailboxNextSeq mb1)) && ok
    ok := (← checkEqNat "M7 restored pending is 2" 2 (← mailboxPending mb1)) && ok
    ok := (← checkEqNat "M7 restored queuedBytes is arithmetic sum"
      (fitting.size + oversized.size) (← mailboxQueuedBytes mb1)) && ok
    let flush2 ← runEA lp e ((flushMailbox client mb1))
    ok := (← checkErrorEq "M7 second flush sees the restored queue unchanged"
      (.messageLimit 3) flush2) && ok
    let log2 ← gate.log.get
    ok := (← checkEmptyLog "M7 second refusal writes nothing"
      (newLogEntries log1 log2)) && ok
    let mbSolo ← openMailbox client
    let _ ← SendMailbox.tryEnqueue mbSolo (binaryMsg (bytesOf [0x01, 0x02, 0x03, 0x04]))
    let soloPending ← mailboxPending mbSolo
    let soloBytes ← mailboxQueuedBytes mbSolo
    let soloSeq ← mailboxNextSeq mbSolo
    let soloOut ← runEA lp e ((flushMailbox client mbSolo))
    ok := (← checkErrorEq "M7 oversized-only mailbox flush refuses with .messageLimit"
      (.messageLimit 3) soloOut) && ok
    ok := (← checkEqNat "M7 oversized-only queue pending restored"
      soloPending (← mailboxPending mbSolo)) && ok
    ok := (← checkEqNat "M7 oversized-only queue queuedBytes restored"
      soloBytes (← mailboxQueuedBytes mbSolo)) && ok
    ok := (← checkEqNat "M7 oversized-only queue nextSeq restored"
      soloSeq (← mailboxNextSeq mbSolo)) && ok
    let mbFitting ← openMailbox client
    let _ ← SendMailbox.tryEnqueue mbFitting (binaryMsg fitting)
    let fittingOut ← runEA lp e ((flushMailbox client mbFitting))
    let log3 ← gate.log.get
    let fittingEntries := newLogEntries log2 log3
    ok := (← checkFlush "M7 fitting-only mailbox flushes normally"
      1 (sumEntrySizes fittingEntries) 1 false fittingOut) && ok
    ok := (← checkLogEntries "M7 fitting-only write is exact"
      [ #[binaryFrame fitting] ] fittingEntries) && ok
    let laterText ← runEA lp e ((sendText client "abc"))
    ok := (← checkOkUnit "M7 later in-limit sendText succeeds" laterText) && ok
    let laterBatch ← runEA lp e ((sendBatch client
      #[binaryMsg (bytesOf [0x0A, 0x0B, 0x0C])]))
    ok := (← checkOkUnit "M7 later in-limit sendBatch succeeds" laterBatch) && ok
    ok := (← checkEqNat "M7 earlier mailbox queue still restored intact"
      pendingBefore (← mailboxPending mb1)) && ok
    ok := (← checkEqNat "M7 earlier mailbox queue restored bytes intact"
      bytesBefore (← mailboxQueuedBytes mb1)) && ok
    ok := (← checkEqNat "M7 earlier mailbox queue nextSeq intact"
      seqBefore (← mailboxNextSeq mb1)) && ok
    let log4 ← gate.log.get
    ok := (← checkLogEntries "M7 later sends after refusals write exact frames"
      [ #[binaryFrame fitting], #[textFrame "abc"],
        #[binaryFrame (bytesOf [0x0A, 0x0B, 0x0C])] ] log4) && ok
    pure ok
  let closeOk ← withClient lp e
      { maxOutboundMessageBytes := some 3, writeQueue := { maxQueuedMessages := 1 } }
      ByteArray.empty "M7 close with oversized mailbox takes terminal path"
      fun client gate => do
    let mut ok := true
    let mb ← openMailbox client
      { maxQueuedMessages := 1, maxBatchMessages := 10, coalesce := true }
    let _ ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x01, 0x02, 0x03, 0x04]))
    let pendingBefore ← mailboxPending mb
    let bytesBefore ← mailboxQueuedBytes mb
    let seqBefore ← mailboxNextSeq mb
    let offeredMsg := binaryMsg (bytesOf [0x0A, 0x0B])
    let (closeOut, offered) ← runPair lp e
      (parkedOfferCloseProgram client mb offeredMsg)
    ok := (← checkErrorEq "M7 close with oversized mailbox refuses with .messageLimit"
      (.messageLimit 3) closeOut) && ok
    ok := (← checkOfferOutcome "M7 terminal close wakes the parked offer closed"
      .closed offered) && ok
    let log ← gate.log.get
    ok := (← checkEmptyLog "M7 terminal close writes no close frame" log) && ok
    ok := (← checkEqNat "M7 terminal close releases the carrier once"
      1 (← gate.closes.get)) && ok
    ok := (← checkTrue "M7 ended? is true after terminal close failure"
      (← clientEnded client)) && ok
    ok := (← checkTrue "M7 closed? is true after terminal close failure"
      (← clientClosed client)) && ok
    ok := (← checkEqNat "M7 terminal close leaves mailbox accounting intact"
      pendingBefore (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M7 terminal close leaves queuedBytes intact"
      bytesBefore (← mailboxQueuedBytes mb)) && ok
    ok := (← checkEqNat "M7 terminal close leaves nextSeq intact"
      seqBefore (← mailboxNextSeq mb)) && ok
    let logBeforeFlush ← gate.log.get
    let flushAfterTerminal ← runEA lp e ((flushMailbox client mb))
    let logAfterFlush ← gate.log.get
    ok := (← checkFlush "M7 flush after terminal failure returns zero frames and closed"
      0 0 0 true flushAfterTerminal) && ok
    ok := (← checkEmptyLog "M7 flush after terminal failure writes nothing"
      (newLogEntries logBeforeFlush logAfterFlush)) && ok
    ok := (← checkEqNat "M7 flush after terminal failure leaves pending intact"
      pendingBefore (← mailboxPending mb)) && ok
    ok := (← checkEqNat "M7 flush after terminal failure leaves queuedBytes intact"
      bytesBefore (← mailboxQueuedBytes mb)) && ok
    ok := (← checkEqNat "M7 flush after terminal failure leaves nextSeq intact"
      seqBefore (← mailboxNextSeq mb)) && ok
    let repeatFlush ← runEA lp e ((flushMailbox client mb))
    let logAfterRepeat ← gate.log.get
    ok := (← checkFlush "M7 repeated flush after terminal failure returns the same result"
      0 0 0 true repeatFlush) && ok
    ok := (← checkEmptyLog "M7 repeated flush after terminal failure writes nothing"
      (newLogEntries logAfterFlush logAfterRepeat)) && ok
    let secondClose ← runEA lp e ((close client))
    ok := (← checkOkUnit "M7 second close is a no-op" secondClose) && ok
    ok := (← checkEqNat "M7 second close performs no extra release"
      1 (← gate.closes.get)) && ok
    let logAfterSecond ← gate.log.get
    ok := (← checkEmptyLog "M7 second close writes nothing"
      (newLogEntries logAfterRepeat logAfterSecond)) && ok
    let afterClosed ← SendMailbox.tryEnqueue mb (binaryMsg (bytesOf [0x0B]))
    ok := (← checkOutcome "M7 tryEnqueue after terminal close is closed"
      .closed afterClosed) && ok
    pure ok
  pure (nonTerminalOk && closeOk)

end SendMailboxContract

open SendMailboxContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let ok ← LeanIn.Runtime.withCarrierLoop fun lp => do
    let m1 ← runM1 lp executor
    let m2 ← runM2 lp executor
    let m3 ← runM3 lp executor
    let m4 ← runM4 lp executor
    let m5 ← runM5 lp executor
    let m6 ← runM6 lp executor
    let m7 ← runM7 lp executor
    pure (m1 && m2 && m3 && m4 && m5 && m6 && m7)
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "SendMailbox contract: all assertions passed"
    pure 0
  else do
    IO.println "SendMailbox contract: at least one assertion failed"
    pure 1

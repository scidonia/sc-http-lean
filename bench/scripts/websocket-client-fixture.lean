/-
  Public-API consumer fixture/bench for the additive WebSocket client shape.

  The driver runs six fixed scenarios over loopback against the fixture peer
  `nats-shape-peer`, each on one WebSocket connection over the LeanIn carrier loop:
    1. nats-shape            one owner loop, 16 subscriptions, 128 messages, 4 concurrent
                             producers, bounded mailbox backpressure/offer, coalesced FlushResult
                             batches, FLUSH-after-PUB writtenSeq ordering before a ping, slice view
                             plus bounded batch receive, clean close
    2. coalesced-batch-slice one coalesced peer write of 48 frames and a ping, receiveBatch? cap 8
                             cap-leftover, readView? slice views and lifetime, ping/pong, close
    3. keepalive-pump        background pump keepalive ping/pong and Pump.close
    4. peer-close-full       pump capacity 1 filled, peer close 1008 while full, buffered drain
    5. stop-before-close     Pump.stop before close consumes no byte, peer sees close only
    6. close-timeout         bounded close timeout against a withholding peer

  Each scenario prints one keyed row:
    wsclient-bench scenario=<name> status=ok <fields>
  and the run ends with:
    wsclient-bench summary scenarios=6 ok=<n> fail=<n>
  A failing scenario prints `status=fail` and exits nonzero. Diagnostics go to stderr only.
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex

open WebSocketLeanin

namespace WebSocketClientFixture

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def liftIOE {ε α : Type} (action : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def liftIO {α : Type} (action : IO α) : EA α :=
  liftIOE (ε := Error) action

def captureEA {α : Type} (action : EA α) : EA (Except Error α) := do
  try
    let value ← action
    pure (.ok value)
  catch error => pure (.error error)

def captureStream {α : Type} (action : LeanIn.Task.EAsync StreamError α) :
    EA (Except StreamError α) :=
  LeanIn.Task.EAsync.ofAsync action

def awaitJoin {ε α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync
    ⟨fun k ctx =>
      (LeanIn.Task.Async.await (⟨cell, ctx.cancel⟩ : LeanIn.Task.Task α)).step k ctx⟩

def resolveJoin {ε α : Type} (cell : LeanIn.Task.Join α) (value : α) :
    LeanIn.Task.EAsync ε Unit := do
  let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
    LeanIn.Task.EAsync ε (LeanIn.Task.Item → BaseIO Unit))
  liftIOE (ε := ε) (LeanIn.Task.Join.resolveFirst cell push value)

def yieldBarrier : EA Unit := do
  let task ← LeanIn.Task.MonadAsync.spawn (pure () : EA Unit)
  let _ ← LeanIn.Task.MonadAwait.await task
  pure ()

def utf8 (text : String) : ByteArray := text.toUTF8

def offsetOf (milliseconds : Nat) : Std.Time.Millisecond.Offset :=
  Std.Time.Millisecond.Offset.ofNat milliseconds

def readBool (action : BaseIO Bool) : IO Bool := BaseIO.toIO action

def readValue {α : Type} (action : BaseIO α) : IO α := BaseIO.toIO action

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

def hexOf (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun byte =>
    [hexDigit (byte.toNat / 16), hexDigit (byte.toNat % 16)])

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

def textMessage (payload : ByteArray) : OutboundMessage :=
  { kind := .text, payload := payload }

/-! ## The loopback fixture peer -/

structure Peer where
  port : Nat
  nextLine : IO String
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

def startPeer (executable mode : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let line ← readLineFrom child.stdout 128
  let text := line.trimAscii.toString
  let port? : Option Nat :=
    if text.startsWith "PORT " then
      (text.drop 5).toString.toNat?
    else
      none
  match port? with
  | some port =>
      let stopped ← IO.mkRef false
      let nextLine : IO String := do
        let line ← readLineFrom child.stdout 65536
        pure line.trimAscii.toString
      let stop : IO Unit := do
        let first ← stopped.modifyGet fun already => (already, true)
        unless first do
          try child.kill catch _ => pure ()
          try
            let _ ← child.wait
            pure ()
          catch _ => pure ()
      pure { port, nextLine, stop }
  | none => do
      try child.kill catch _ => pure ()
      throw (IO.userError s!"the peer printed {reprStr text} instead of a port line")

partial def collectRows (nextLine : IO String) (fuel : Nat) (acc : List String) :
    IO (List String) := do
  if fuel == 0 then
    pure (acc.reverse ++ ["<row-fuel-exhausted>"])
  else
    let line ← nextLine
    if line.isEmpty then
      pure (acc.reverse ++ ["<eof>"])
    else if line == "CLOSED" then
      pure (acc.reverse ++ [line])
    else
      collectRows nextLine (fuel - 1) (line :: acc)

def withPeer (executable mode : String) (name : String)
    (body : Peer → IO (Option String)) : IO Bool := do
  try
    let peer ← startPeer executable mode
    let outcome ← body peer
    peer.stop
    match outcome with
    | some detail =>
        IO.eprintln s!"wsclient-bench detail scenario={name} detail={detail}"
        IO.println s!"wsclient-bench scenario={name} status=fail"
        pure false
    | none => pure true
  catch error =>
    IO.eprintln s!"wsclient-bench detail scenario={name} detail={toString error}"
    IO.println s!"wsclient-bench scenario={name} status=fail"
    pure false

def liveControls : IO TransportLeanin.Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure {
    hooks := hooks
    clock := LeanIn.Runtime.Clock.live hooks
    stop := { cell, token }
    readDeadline := none }

def wsUrl (port : Nat) (path : String) : String :=
  s!"ws://127.0.0.1:{port}{path}"

def scenarioConfig : Config := {}

/-! ## Scenario 1: nats-shape -/

structure Accepted where
  producer : Nat
  index : Nat
  sub : Nat
  msgSeq : Nat
  payload : ByteArray
deriving Repr

structure NatsShared where
  slots : IO.Ref (Array (Option Accepted))
  fullCount : IO.Ref Nat
  parkedCount : IO.Ref Nat
  errors : IO.Ref (List String)

structure OwnerStats where
  written : Nat := 0
  batches : Nat := 0
  maxBatch : Nat := 0
  writtenSeq : Nat := 0
  ordering : Bool := false
deriving Repr

structure NatsEvidence where
  slots : Array (Option Accepted)
  owner : OwnerStats
  full : Nat
  parked : Nat
  errors : List String
  sliceOk : Bool
  batchOk : Bool
  batchCount : Nat
  closedOk : Bool
  detail : String
deriving Repr

def payloadOf (producer index : Nat) : ByteArray :=
  let sub := producer * 4 + index / 8
  let msgSeq := index % 8
  utf8 s!"p{producer}/s{sub}/m{msgSeq}"

def recordAccepted (shared : NatsShared) (producer index : Nat) (seq : Nat)
    (payload : ByteArray) : IO Unit := do
  if seq >= 1 && seq <= 128 then
    let accepted : Accepted :=
      { producer := producer, index := index, sub := producer * 4 + index / 8,
        msgSeq := index % 8, payload := payload }
    shared.slots.modify fun slots => slots.set! (seq - 1) (some accepted)
  else
    shared.errors.modify fun errors => errors ++ [s!"sequence {seq} out of range"]

def recordError (shared : NatsShared) (message : String) : IO Unit :=
  shared.errors.modify fun errors => errors ++ [message]

def enqueueTry (shared : NatsShared) (mailbox : SendMailbox) (producer index : Nat) :
    EA EnqueueOutcome := do
  let payload := payloadOf producer index
  let outcome ← liftIO (SendMailbox.tryEnqueue mailbox (textMessage payload))
  match outcome with
  | .accepted seq => liftIO (recordAccepted shared producer index seq payload)
  | _ => pure ()
  pure outcome

partial def produceFrom (shared : NatsShared) (mailbox : SendMailbox) (producer index : Nat) :
    EA Unit := do
  if index >= 32 then
    pure ()
  else do
    let payload := payloadOf producer index
    let outcome ← liftIO (SendMailbox.tryEnqueue mailbox (textMessage payload))
    match outcome with
    | .accepted seq => do
        liftIO (recordAccepted shared producer index seq payload)
        produceFrom shared mailbox producer (index + 1)
    | .full => do
        liftIO (shared.fullCount.modify (· + 1))
        liftIO (shared.parkedCount.modify (· + 1))
        let offered ← SendMailbox.offer mailbox (textMessage payload)
        match offered with
        | .accepted seq => do
            liftIO (recordAccepted shared producer index seq payload)
            produceFrom shared mailbox producer (index + 1)
        | other => do
            liftIO (recordError shared
              s!"producer {producer} index {index} offer returned {reprStr other}")
            produceFrom shared mailbox producer (index + 1)
    | .closed => do
        liftIO (recordError shared s!"producer {producer} index {index} enqueue closed")
        produceFrom shared mailbox producer (index + 1)

def producerTask (shared : NatsShared) (mailbox : SendMailbox) (producer : Nat)
    (ready1 ready2 start1 : LeanIn.Task.Join Unit) : EA Unit := do
  let o0 ← enqueueTry shared mailbox producer 0
  let o1 ← enqueueTry shared mailbox producer 1
  match o0, o1 with
  | .accepted _, .accepted _ => pure ()
  | _, _ => liftIO (recordError shared s!"producer {producer} first two enqueues did not accept")
  resolveJoin ready1 ()
  awaitJoin start1
  let o2 ← enqueueTry shared mailbox producer 2
  match o2 with
  | .accepted _ => do
      resolveJoin ready2 ()
  | .full => do
      liftIO (shared.fullCount.modify (· + 1))
      resolveJoin ready2 ()
      liftIO (shared.parkedCount.modify (· + 1))
      let payload := payloadOf producer 2
      let offered ← SendMailbox.offer mailbox (textMessage payload)
      match offered with
      | .accepted seq => liftIO (recordAccepted shared producer 2 seq payload)
      | other => liftIO (recordError shared
          s!"producer {producer} index 2 offer returned {reprStr other}")
  | .closed => do
      liftIO (recordError shared s!"producer {producer} index 2 enqueue closed")
      resolveJoin ready2 ()
  produceFrom shared mailbox producer 3

partial def ownerLoop (client : Client) (mailbox : SendMailbox)
    (start : LeanIn.Task.Join Unit) : EA OwnerStats := do
  awaitJoin start
  let mut written := 0
  let mut batches := 0
  let mut maxBatch := 0
  let mut writtenSeq := 0
  let mut ordering := true
  while writtenSeq < 128 do
    let result ← flushMailbox client mailbox
    if result.framesWritten > 0 then
      batches := batches + 1
      written := written + result.framesWritten
      if result.framesWritten > maxBatch then
        maxBatch := result.framesWritten
      if result.writtenSeq < writtenSeq then
        ordering := false
      writtenSeq := result.writtenSeq
    else
      yieldBarrier
  sendPing client (utf8 "odr")
  pure { written := written, batches := batches, maxBatch := maxBatch,
         writtenSeq := writtenSeq,
         ordering := ordering && written == 128 && writtenSeq >= 128 }

def natsProgram (port : Nat)
    (controls : TransportLeanin.Controls) : EA NatsEvidence := do
  let client ← connect scenarioConfig (wsUrl port "/nats") controls
  let slots ← liftIO (IO.mkRef (Array.replicate 129 (none : Option Accepted)))
  let fullCount ← liftIO (IO.mkRef (0 : Nat))
  let parkedCount ← liftIO (IO.mkRef (0 : Nat))
  let errors ← liftIO (IO.mkRef ([] : List String))
  let shared : NatsShared :=
    { slots := slots, fullCount := fullCount, parkedCount := parkedCount, errors := errors }
  let mailbox ← liftIO (openMailbox client
    { maxQueuedMessages := 8, maxQueuedBytes := 1048576,
      maxBatchMessages := 4, maxBatchBytes := 1048576, coalesce := true })
  let r1_0 ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let r1_1 ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let r1_2 ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let r1_3 ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let r2_0 ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let r2_1 ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let r2_2 ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let r2_3 ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let start1 ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let start2 ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let p0 ← LeanIn.Task.MonadAsync.spawn (producerTask shared mailbox 0 r1_0 r2_0 start1)
  let p1 ← LeanIn.Task.MonadAsync.spawn (producerTask shared mailbox 1 r1_1 r2_1 start1)
  let p2 ← LeanIn.Task.MonadAsync.spawn (producerTask shared mailbox 2 r1_2 r2_2 start1)
  let p3 ← LeanIn.Task.MonadAsync.spawn (producerTask shared mailbox 3 r1_3 r2_3 start1)
  let ownerTask ← LeanIn.Task.MonadAsync.spawn (ownerLoop client mailbox start2)
  awaitJoin r1_0
  awaitJoin r1_1
  awaitJoin r1_2
  awaitJoin r1_3
  resolveJoin start1 ()
  awaitJoin r2_0
  awaitJoin r2_1
  awaitJoin r2_2
  awaitJoin r2_3
  yieldBarrier
  yieldBarrier
  yieldBarrier
  yieldBarrier
  resolveJoin start2 ()
  let _ ← LeanIn.Task.Async.await p0
  let _ ← LeanIn.Task.Async.await p1
  let _ ← LeanIn.Task.Async.await p2
  let _ ← LeanIn.Task.Async.await p3
  let owner ← LeanIn.Task.Async.await ownerTask
  let slotsArray ← liftIO slots.get
  let sock ← liftIO (BaseIO.toIO (Socket.over client))
  let mut sliceOk := true
  let mut detail := ""
  match slotsArray.getD 0 none with
  | some first =>
      let payload := first.payload
      if payload.size <= 4 then
        sliceOk := false
        detail := "first payload too short for the slice view"
      else
        match ← captureStream (Socket.readView? sock 4) with
        | .ok (some view1) =>
            let firstBytes := view1.toByteArray
            match ← captureStream (Socket.readView? sock (UInt64.ofNat (payload.size - 4))) with
            | .ok (some view2) =>
                let rest := view2.toByteArray
                let firstStill := view1.toByteArray
                sliceOk := firstBytes == payload.extract 0 4 &&
                  rest == payload.extract 4 payload.size && firstStill == firstBytes
                if !sliceOk then detail := "slice view bytes or lifetime mismatch"
            | _ =>
                sliceOk := false
                detail := "second slice view read failed"
        | _ =>
            sliceOk := false
            detail := "first slice view read failed"
  | _ =>
      sliceOk := false
      detail := "first accepted slot missing"
  let mut nextSeq := 2
  let mut batchCount := 0
  let mut batchOk := true
  let mut nextByProducer : Array Nat := #[0, 0, 0, 0]
  match slotsArray.getD 0 none with
  | some first =>
      nextByProducer := nextByProducer.set! first.producer (first.index + 1)
  | none => pure ()
  while nextSeq <= 128 && batchOk do
    match ← captureEA (receiveBatch? client 16) with
    | .error error =>
        batchOk := false
        detail := s!"batch receive error {reprStr error}"
    | .ok batch =>
        if batch.isEmpty then
          batchOk := false
          detail := s!"empty batch before sequence {nextSeq}"
        else
          batchCount := batchCount + 1
          for message in batch do
            if batchOk then
              match slotsArray.getD (nextSeq - 1) none, message with
              | some slot, .text value =>
                  if value.toUTF8 == slot.payload then
                    let previous := nextByProducer.getD slot.producer 0
                    if previous == slot.index then
                      nextByProducer := nextByProducer.set! slot.producer (previous + 1)
                      nextSeq := nextSeq + 1
                    else
                      batchOk := false
                      detail := s!"producer {slot.producer} order mismatch at sequence {nextSeq}"
                  else
                    batchOk := false
                    detail := s!"payload mismatch at sequence {nextSeq}"
              | _, _ =>
                  batchOk := false
                  detail := s!"unexpected message at sequence {nextSeq}"
  batchOk := batchOk && nextSeq == 129 && batchCount > 0
  let closeOutcome ← captureEA (close client)
  let closedNow ← liftIO (readBool (closed? client))
  let closedOk :=
    match closeOutcome with
    | .ok () => closedNow
    | .error _ => false
  let fullTotal ← liftIO fullCount.get
  let parkedTotal ← liftIO parkedCount.get
  let errorList ← liftIO errors.get
  pure { slots := slotsArray, owner := owner, full := fullTotal, parked := parkedTotal,
         errors := errorList, sliceOk := sliceOk, batchOk := batchOk, batchCount := batchCount,
         closedOk := closedOk, detail := detail }

def ensure (condition : Bool) (message : String) : Except String Unit :=
  if condition then .ok () else .error message

def validateNats (evidence : NatsEvidence) (rows : List String) : Except String Unit := do
  ensure evidence.errors.isEmpty (s!"producer errors: {reprStr evidence.errors}")
  ensure (evidence.owner.written == 128)
    s!"written frames {evidence.owner.written} expected 128"
  ensure (evidence.owner.maxBatch >= 2)
    s!"max batch {evidence.owner.maxBatch} did not coalesce"
  ensure (evidence.owner.batches > 0 && evidence.owner.batches < 128)
    s!"batches {evidence.owner.batches} not coalesced"
  ensure (evidence.full >= 4) s!"tryEnqueue full count {evidence.full} < 4"
  ensure (evidence.parked >= 4) s!"offer parked count {evidence.parked} < 4"
  ensure evidence.owner.ordering "FLUSH-after-PUB writtenSeq ordering failed"
  ensure evidence.sliceOk "slice view check failed"
  ensure evidence.batchOk s!"batch receive check failed: {evidence.detail}"
  ensure evidence.closedOk "clean close failed"
  let allSlotsPresent := (List.range 128).all fun index =>
    match evidence.slots.getD index none with
    | some _ => true
    | none => false
  ensure allSlotsPresent "not all 128 accepted slots were recorded"
  let payloads := (List.range 128).map fun index =>
    match evidence.slots.getD index none with
    | some accepted => accepted.payload
    | none => ByteArray.empty
  let expectedRows :=
    (payloads.map fun payload => s!"FRAME T {hexOf payload}")
      ++ ["PING 6f6472", "CLOSE 03e8", "CLOSED"]
  ensure (rows == expectedRows)
    s!"peer row mismatch: got {reprStr rows}"

def runNats (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool := do
  withPeer executable "echo" "nats-shape" fun peer => do
    let controls ← liveControls
    match ← runEA lp e (natsProgram peer.port controls) with
    | .error error => pure (some s!"program error {reprStr error}")
    | .ok evidence => do
        let rows ← collectRows peer.nextLine 400 []
        match validateNats evidence rows with
        | .error detail => pure (some detail)
        | .ok () => do
            IO.println s!"wsclient-bench scenario=nats-shape status=ok subscriptions=16 messages=128 writers=4 frames={evidence.owner.written} batches={evidence.owner.batches} max_batch={evidence.owner.maxBatch} backpressure_full={evidence.full} offers_parked={evidence.parked} flush_ordering=ok slice_batch=ok closed=ok"
            pure none

/-! ## Scenario 2: coalesced-batch-slice -/

structure CoalescedEvidence where
  batchMessages : Nat := 0
  batches : Nat := 0
  firstBatch : Nat := 0
  batchOk : Bool := false
  sliceOk : Bool := false
  closedOk : Bool := false
  detail : String := ""
deriving Repr

def coalescedExpected (index : Nat) : Message :=
  if index % 2 == 0 then
    .text s!"text-{index}"
  else
    .binary (ByteArray.mk #[UInt8.ofNat (index % 256),
      UInt8.ofNat ((index + 1) % 256), UInt8.ofNat 0x5A])

def coalescedProgram (port : Nat) (controls : TransportLeanin.Controls) :
    EA CoalescedEvidence := do
  let client ← connect scenarioConfig (wsUrl port "/coalesced") controls
  let mut all : Array Message := #[]
  let mut batches := 0
  let mut firstBatch := 0
  let mut batchOk := true
  let mut detail := ""
  while all.size < 48 && batchOk do
    match ← captureEA (receiveBatch? client 8) with
    | .error error =>
        batchOk := false
        detail := s!"batch error {reprStr error}"
    | .ok batch =>
        if batch.isEmpty then
          batchOk := false
          detail := s!"empty batch at {all.size}"
        else
          if batches == 0 then
            firstBatch := batch.size
          batches := batches + 1
          for message in batch do
            let index := all.size
            if index < 48 && message == coalescedExpected index then
              all := all.push message
            else
              batchOk := false
              detail := s!"message {index} mismatch"
  batchOk := batchOk && all.size == 48 && firstBatch == 8 && batches == 6
  let _ ← captureEA (sendText client "slice-view-payload")
  let sock ← liftIO (BaseIO.toIO (Socket.over client))
  let mut sliceOk := true
  let sliceText := utf8 "slice-view-payload"
  let view1Outcome ← captureStream (Socket.readView? sock 5)
  let (view1, sliceOk1) :=
    match view1Outcome with
    | .ok (some view) =>
        (some view, view.toByteArray == sliceText.extract 0 5)
    | _ => ((none : Option Http.WebSocket.ByteView), false)
  let r2 ← captureStream (Socket.readView? sock 6)
  let sliceOk2 :=
    match r2 with
    | .ok (some view) => view.toByteArray == sliceText.extract 5 11
    | _ => false
  let r3 ← captureStream (Socket.readView? sock 10)
  let sliceOk3 :=
    match r3 with
    | .ok (some view) => view.toByteArray == sliceText.extract 11 18
    | _ => false
  let lifetimeOk :=
    match view1 with
    | some view => view.toByteArray == sliceText.extract 0 5
    | none => false
  sliceOk := sliceOk1 && sliceOk2 && sliceOk3 && lifetimeOk
  let closeOutcome ← captureStream (Socket.close sock)
  let closedNow ← liftIO (readBool (closed? client))
  let closedOk :=
    match closeOutcome with
    | .ok () => closedNow
    | .error _ => false
  pure { batchMessages := all.size, batches := batches, firstBatch := firstBatch,
         batchOk := batchOk, sliceOk := sliceOk, closedOk := closedOk, detail := detail }

def validateCoalesced (evidence : CoalescedEvidence) (rows : List String) :
    Except String Unit := do
  ensure evidence.batchOk s!"batch check failed: {evidence.detail}"
  ensure evidence.sliceOk "slice view check failed"
  ensure evidence.closedOk "close failed"
  let expectedRows :=
    ["PONG 70726f62652d6b61",
     s!"FRAME T {hexOf (utf8 "slice-view-payload")}",
     "CLOSE 03e8", "CLOSED"]
  ensure (rows == expectedRows) s!"peer row mismatch: got {reprStr rows}"

def runCoalesced (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool := do
  withPeer executable "coalesced" "coalesced-batch-slice" fun peer => do
    let controls ← liveControls
    match ← runEA lp e (coalescedProgram peer.port controls) with
    | .error error => pure (some s!"program error {reprStr error}")
    | .ok evidence => do
        let rows ← collectRows peer.nextLine 100 []
        match validateCoalesced evidence rows with
        | .error detail => pure (some detail)
        | .ok () => do
            IO.println s!"wsclient-bench scenario=coalesced-batch-slice status=ok batch_messages={evidence.batchMessages} batches={evidence.batches} cap_leftover=ok slice_view=ok ping_pong=ok closed=ok"
            pure none

/-! ## Scenario 3: keepalive-pump -/

structure KeepaliveEvidence where
  ackOk : Bool := false
  closedOk : Bool := false
  detail : String := ""
deriving Repr

def keepaliveProgram (executor : CheckExecutor) (port : Nat)
    (controls : TransportLeanin.Controls) : EA KeepaliveEvidence := do
  let client ← connect scenarioConfig (wsUrl port "/keepalive") controls
  let pump ← startPump client executor 0
    ({ capacity := 16, maxBatch := 4, pingInterval := some (offsetOf 50),
       pingPayload := utf8 "ka-probe" } : PumpConfig)
  let next ← captureEA (Pump.next? pump)
  let ackOk :=
    match next with
    | .ok (some (.text value)) => value == "keepalive-ack"
    | _ => false
  let closeOutcome ← captureEA (Pump.close pump)
  let closedNow ← liftIO (readBool (closed? client))
  let inactive ← liftIO (readBool (pumpActive? client))
  let closedOk :=
    match closeOutcome with
    | .ok () => closedNow && !inactive
    | .error _ => false
  pure { ackOk := ackOk, closedOk := closedOk,
         detail := "keepalive ack message missing" }

def validateKeepalive (evidence : KeepaliveEvidence) (rows : List String) :
    Except String Unit := do
  ensure evidence.ackOk s!"keepalive ack not received: {evidence.detail}"
  ensure evidence.closedOk "pump close failed"
  let pingRow := "KEEPALIVE-PING 6b612d70726f6265"
  ensure (rows.any fun row => row == pingRow)
    s!"peer did not observe the keepalive ping: {reprStr rows}"
  ensure (rows.any fun row => row == "CLOSE 03e8")
    s!"peer did not observe the close: {reprStr rows}"
  ensure (rows.getLast? == some "CLOSED")
    s!"peer did not report CLOSED: {reprStr rows}"
  ensure (rows.all fun row => row == pingRow || row == "PONG 6b612d70726f6265" ||
      row == "CLOSE 03e8" || row == "CLOSED")
    s!"unexpected peer row: {reprStr rows}"

def runKeepalive (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool := do
  withPeer executable "keepalive" "keepalive-pump" fun peer => do
    let controls ← liveControls
    match ← runEA lp e (keepaliveProgram e peer.port controls) with
    | .error error => pure (some s!"program error {reprStr error}")
    | .ok evidence => do
        let rows ← collectRows peer.nextLine 100 []
        match validateKeepalive evidence rows with
        | .error detail => pure (some detail)
        | .ok () => do
            IO.println "wsclient-bench scenario=keepalive-pump status=ok ping_pong=ok pump_closed=ok"
            pure none

/-! ## Scenario 4: peer-close-full -/

structure CloseFullEvidence where
  firstMessageOk : Bool := false
  drainedOk : Bool := false
  terminalOk : Bool := false
  closeOk : Bool := false
  detail : String := ""
deriving Repr

def peerCloseFullProgram (executor : CheckExecutor) (port : Nat)
    (controls : TransportLeanin.Controls) : EA CloseFullEvidence := do
  let client ← connect scenarioConfig (wsUrl port "/peer-close-full") controls
  let pump ← startPump client executor 0
    ({ capacity := 1, maxBatch := 4, pingInterval := none } : PumpConfig)
  let first ← captureEA (Pump.next? pump)
  let second ← captureEA (Pump.next? pump)
  let terminal ← liftIO (readValue (Pump.terminal? pump))
  let closeOutcome ← captureEA (Pump.close pump)
  let closedNow ← liftIO (readBool (closed? client))
  let firstMessageOk :=
    match first with
    | .ok (some (.text value)) => value == "buffered-one"
    | _ => false
  let drainedOk :=
    match second with
    | .ok none => true
    | _ => false
  let terminalOk :=
    match terminal with
    | some (.peerClose info) => info.code == some 1008 && info.reason == "policy-full"
    | _ => false
  let closeOk :=
    match closeOutcome with
    | .ok () => closedNow
    | .error _ => false
  pure { firstMessageOk := firstMessageOk, drainedOk := drainedOk,
         terminalOk := terminalOk, closeOk := closeOk,
         detail := "buffered message or peer-close terminal check failed" }

def validatePeerCloseFull (evidence : CloseFullEvidence) (rows : List String) :
    Except String Unit := do
  ensure evidence.firstMessageOk s!"buffered message missing: {evidence.detail}"
  ensure evidence.drainedOk s!"mailbox did not drain to none: {evidence.detail}"
  ensure evidence.terminalOk s!"terminal peerClose 1008 policy-full missing: {evidence.detail}"
  ensure evidence.closeOk "close failed"
  ensure (rows == ["CLOSE", "CLOSED"]) s!"peer row mismatch: {reprStr rows}"

def runPeerCloseFull (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool := do
  withPeer executable "peer-close-full" "peer-close-full" fun peer => do
    let controls ← liveControls
    match ← runEA lp e (peerCloseFullProgram e peer.port controls) with
    | .error error => pure (some s!"program error {reprStr error}")
    | .ok evidence => do
        let rows ← collectRows peer.nextLine 50 []
        match validatePeerCloseFull evidence rows with
        | .error detail => pure (some detail)
        | .ok () => do
            IO.println "wsclient-bench scenario=peer-close-full status=ok peer_close_full=ok buffered_drain=ok peer_close_code=1008"
            pure none

/-! ## Scenario 5: stop-before-close -/

structure StopBeforeCloseEvidence where
  stopOk : Bool := false
  terminalOk : Bool := false
  closeOk : Bool := false
  detail : String := ""
deriving Repr

def stopBeforeCloseProgram (executor : CheckExecutor) (port : Nat)
    (controls : TransportLeanin.Controls) : EA StopBeforeCloseEvidence := do
  let client ← connect scenarioConfig (wsUrl port "/stop-before-close") controls
  let pump ← startPump client executor 0
    ({ capacity := 4, maxBatch := 4, pingInterval := none } : PumpConfig)
  let stopOutcome ← captureEA (Pump.stop pump)
  let terminal ← liftIO (readValue (Pump.terminal? pump))
  let closeOutcome ← captureEA (Pump.close pump)
  let closedNow ← liftIO (readBool (closed? client))
  let stopOk :=
    match stopOutcome with
    | .ok () => true
    | .error _ => false
  let terminalOk :=
    match terminal with
    | some .stopped => true
    | _ => false
  let closeOk :=
    match closeOutcome with
    | .ok () => closedNow
    | .error _ => false
  pure { stopOk := stopOk, terminalOk := terminalOk, closeOk := closeOk,
         detail := "stop or terminal check failed" }

def validateStopBeforeClose (evidence : StopBeforeCloseEvidence) (rows : List String) :
    Except String Unit := do
  ensure evidence.stopOk s!"Pump.stop failed: {evidence.detail}"
  ensure evidence.terminalOk s!"terminal stopped missing: {evidence.detail}"
  ensure evidence.closeOk "Pump.close failed"
  ensure (rows == ["CLOSE-ONLY 0", "CLOSE 03e8", "CLOSED"])
    s!"peer row mismatch: {reprStr rows}"

def runStopBeforeClose (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool := do
  withPeer executable "stop-before-close" "stop-before-close" fun peer => do
    let controls ← liveControls
    match ← runEA lp e (stopBeforeCloseProgram e peer.port controls) with
    | .error error => pure (some s!"program error {reprStr error}")
    | .ok evidence => do
        let rows ← collectRows peer.nextLine 50 []
        match validateStopBeforeClose evidence rows with
        | .error detail => pure (some detail)
        | .ok () => do
            IO.println "wsclient-bench scenario=stop-before-close status=ok stop_before_close=ok pump_closed=ok"
            pure none

/-! ## Scenario 6: close-timeout -/

structure CloseTimeoutEvidence where
  timeoutOk : Bool := false
  closedOk : Bool := false
  detail : String := ""
deriving Repr

def closeTimeoutProgram (port : Nat) (controls : TransportLeanin.Controls) :
    EA CloseTimeoutEvidence := do
  let config : Config := { closeTimeout := some (offsetOf 100) }
  let client ← connect config (wsUrl port "/close-timeout") controls
  let closeOutcome ← captureEA (close client)
  let endedNow ← liftIO (readBool (ended? client))
  let closedNow ← liftIO (readBool (closed? client))
  let timeoutOk :=
    match closeOutcome with
    | .error error => error.isDeadlineExpired && error.isTransport
    | .ok () => false
  pure { timeoutOk := timeoutOk, closedOk := endedNow && closedNow,
         detail := s!"timeout={timeoutOk} ended={endedNow} closed={closedNow}" }

def validateCloseTimeout (evidence : CloseTimeoutEvidence) (rows : List String) :
    Except String Unit := do
  ensure evidence.timeoutOk s!"close did not report the typed deadline: {evidence.detail}"
  ensure evidence.closedOk s!"client did not end and close: {evidence.detail}"
  ensure (rows == ["CLIENT-CLOSE 03e8", "CLOSED"]) s!"peer row mismatch: {reprStr rows}"

def runCloseTimeout (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool := do
  withPeer executable "withhold-close" "close-timeout" fun peer => do
    let controls ← liveControls
    match ← runEA lp e (closeTimeoutProgram peer.port controls) with
    | .error error => pure (some s!"program error {reprStr error}")
    | .ok evidence => do
        let rows ← collectRows peer.nextLine 50 []
        match validateCloseTimeout evidence rows with
        | .error detail => pure (some detail)
        | .ok () => do
            IO.println "wsclient-bench scenario=close-timeout status=ok close_timeout=ok"
            pure none

end WebSocketClientFixture

open WebSocketClientFixture

def main (args : List String) : IO UInt32 := do
  match args with
  | executable :: _ => do
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let results ← LeanIn.Runtime.withCarrierLoop fun lp => do
        let r1 ← runNats lp executor executable
        let r2 ← runCoalesced lp executor executable
        let r3 ← runKeepalive lp executor executable
        let r4 ← runPeerCloseFull lp executor executable
        let r5 ← runStopBeforeClose lp executor executable
        let r6 ← runCloseTimeout lp executor executable
        pure [r1, r2, r3, r4, r5, r6]
      LeanIn.Runtime.Io.stop
      let okCount := results.countP id
      let failCount := results.length - okCount
      IO.println s!"wsclient-bench summary scenarios={results.length} ok={okCount} fail={failCount}"
      pure (if failCount == 0 then 0 else 1)
  | [] => do
      IO.eprintln "usage: websocket-client-fixture <peer-executable>"
      pure 2

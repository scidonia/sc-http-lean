/-
  Pinned raw-operation contract: awaited `PinnedConn` send/receive operations, their per-call
  controls and close/cancel races, and the caller-owned `Runtime.servePinned` route that serves
  the pinned connection bodies, all over check-owned loopback TCP peers and in-process gates.

  Actor: the contract executable acts as a public consumer of LeanIn's runtime and server
  surfaces. It runs pinned bodies through `LeanIn.Runtime.servePinned` on a caller-owned
  `CarrierLoop`, and a check-owned loopback TCP client on `127.0.0.1` supplies and reads the wire
  bytes. Gates, latches, stop tokens, a wrapped `HarnessClock` and handler/body TID and
  error/callback registers are check-owned.

  Boundary: the public `LeanIn.Runtime.PinnedConn` operations (`send`, `sendAll`, `sendAsync`,
  `sendAllAsync`, `recv`, `recv?`, `recvAsync`, `recvWith?`, `close`), the public
  `LeanIn.Runtime.PinnedConn.route` owner-lane accessor and its `run` placement, the public
  `LeanIn.Runtime.PinnedConnRoute.opCtx` operation-context builder, the public
  `LeanIn.Task.Async`/`LeanIn.Task.EAsync` `.step` starts the direct row-2 control paths use, the
  public `LeanIn.Async.awaitOp` lowering with that route, the public `LeanIn.Runtime.servePinned`
  accept/announce/return surface (`Except PinnedServeFailure Unit`), and the real loopback wire
  observed by the client — exact bytes, half-close EOF and connection close. Nothing inside the
  runtime, connection machine or adapter is reached.

  Rows:
    `pinned-await-exchange` — `send`, `sendAll`, `sendAsync` and `sendAllAsync` deliver the exact
      concatenated bytes in program order; zero-size `sendAsync` and empty `sendAllAsync` settle
      `.ok ()` without wire bytes beside a same-run one-byte control; `recvAsync`, `recvWith?`
      with default controls, `recv?` and `recv` deliver the scripted reply bytes in order and a
      clean EOF (`.ok none`/`some none`); every awaited operation observes the accepting
      route-call owner lane and TID before and after; the route returns `.ok ()`.
    `pinned-await-stop-cancel-close-race` — a fired caller stop on `recvWith?` yields
      `.error .cancelled` once with a data-returning control succeeding; a deadline armed on a
      wrapped non-swept `HarnessClock` and advanced after its arm signal yields `.ok none` with a
      data-returning control; owner executor stop while `recvAsync` is pending yields
      `.error .closed` once and the client observes connection close with no extra bytes; an
      explicit live-owner `PinnedConn.close` while `recvAsync` is pending yields
      `.error (.io detail)` once with non-empty detail, never `.error .closed`, the client
      observes connection close with no extra bytes, and a same-row data-returning read control
      succeeds; operation-context cancellation of `recvAsync`, `sendAsync` and `sendAllAsync`
      yields `.error .cancelled`; an explicit live-owner `PinnedConn.close` followed by non-empty
      `sendAsync` and `sendAllAsync` yields `.error (.io detail)` with non-empty detail; no late
      second settlement or no-loss violation is observed.
    `serve-pinned-owner-lane-stop-drain` — a non-owner or unbound loop call returns
      `.error (.refused .nonOwner)` with no announce or body; a valid `count? := some 2` run
      accepts two connections, runs both bodies on the accepting worker-0 owner lane with body
      entry TID equal to the route-call TID, serves the second connection while the first body is
      parked on a gate (non-blocking launch), delivers scripted bytes no-loss, and returns
      `.ok ()`; executor stop while one accepted body is parked keeps the route in flight until
      the gate release, then returns `.error (.failed)` with the typed closed-await settlement
      detail and no extra wire bytes; a control run without stop returns `.ok ()`.

  Determinism: each part builds a fresh executor, route, announce latch and check-owned registers.
  Peer communication is loopback TCP on `127.0.0.1`; synchronization is one-shot mutex/condvar
  gates, latches and public `PinnedConn.awaitLeaf` park callbacks. Deadline ordering uses a
  fresh `LeanIn.Runtime.HarnessClock` whose `clockWithWake` clock is wrapped by a check-owned
  recording clock preserving `now` and `swept` while counting arms and signalling an armed gate;
  the check advances the harness clock only after the read arms. No live clock, sleep, file or
  external network is used.

  Run from `packages/http-server-leanin`:
    lake build http-server-leanin-h2-pinned-raw-op-contract
    lake exe http-server-leanin-h2-pinned-raw-op-contract
-/
import HttpServerLeanin
import LeanIn.Async
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Async.TCP
import Std.Sync.Mutex

namespace H2PinnedRawOpContract

/-! ## Reporting -/

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def describeError (error : IO.Error) : String :=
  match error with
  | .userError message => s!"userError {reprStr message}"
  | other => toString other

def reportPass (label : String) : IO Unit :=
  IO.println s!"PASS {label}"

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    reportPass label
    pure true
  else do
    reportFailure label "the condition did not hold"
    pure false

def checkEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, observed {reprStr actual}"
    pure false

def checkEqNat (label : String) (expected actual : Nat) : IO Bool :=
  checkEq label expected actual

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, observed {describeBytes actual}"
    pure false

/-! ## Network errors, TIDs and owner lanes -/

def netErrorKind : LeanIn.Net.Error → String
  | .connect _ => "connect"
  | .dns _ => "dns"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io _ => "io"

def describeNetError : LeanIn.Net.Error → String
  | .connect message => s!"connect {reprStr message}"
  | .dns message => s!"dns {reprStr message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io {reprStr message}"

def describeNetUnitResult : Except LeanIn.Net.Error Unit → String
  | .ok () => ".ok ()"
  | .error error => s!".error ({describeNetError error})"

def checkNetUnitOk (label : String) (result : Except LeanIn.Net.Error Unit) : IO Bool :=
  match result with
  | .ok () => do
      reportPass label
      pure true
  | .error _error => do
      reportFailure label s!"expected .ok (), observed {describeNetUnitResult result}"
      pure false

def checkNetCancelled {α : Type} (label : String)
    (result : Except LeanIn.Net.Error α) : IO Bool :=
  match result with
  | .error .cancelled => do
      reportPass label
      pure true
  | other => do
      let detail :=
        match other with
        | .ok _ => ".ok value"
        | .error error => s!".error ({describeNetError error})"
      reportFailure label s!"expected .error .cancelled, observed {detail}"
      pure false

def checkNetClosed {α : Type} (label : String)
    (result : Except LeanIn.Net.Error α) : IO Bool :=
  match result with
  | .error .closed => do
      reportPass label
      pure true
  | other => do
      let detail :=
        match other with
        | .ok _ => ".ok value"
        | .error error => s!".error ({describeNetError error})"
      reportFailure label s!"expected .error .closed, observed {detail}"
      pure false

def checkNetIoNonEmpty {α : Type} (label : String)
    (result : Except LeanIn.Net.Error α) : IO Bool :=
  match result with
  | .error (.io message) =>
      if message.isEmpty then do
        reportFailure label "expected .error (.io detail), observed an empty detail"
        pure false
      else do
        reportPass label
        pure true
  | other => do
      let detail :=
        match other with
        | .ok _ => ".ok value"
        | .error error => s!".error ({describeNetError error})"
      reportFailure label s!"expected .error (.io detail), observed {detail}"
      pure false

def isNetCancelled {α : Type} : Except LeanIn.Net.Error α → Bool
  | .error .cancelled => true
  | _ => false

def isNetClosed {α : Type} : Except LeanIn.Net.Error α → Bool
  | .error .closed => true
  | _ => false

def netIoDetail? {α : Type} : Except LeanIn.Net.Error α → Option String
  | .error (.io message) => some message
  | _ => none

def netRecvClass {α : Type} (r : Except LeanIn.Net.Error α) : String :=
  match r with
  | .ok _ => ".ok"
  | .error .cancelled => ".error .cancelled"
  | .error .closed => ".error .closed"
  | .error error => s!".error ({netErrorKind error})"

def tidNow : IO Nat := do
  pure (← IO.getTID).toNat

def laneMatches (token : LeanIn.Sched.Executor.OwnerToken)
    (lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)) (worker : Nat) : Bool :=
  match lane? with
  | some (observedToken, observedWorker) =>
      LeanIn.Sched.Executor.OwnerToken.same observedToken token && observedWorker == worker
  | none => false

structure LaneRecord where
  label : String
  beforeTid : Nat
  afterTid : Nat
  beforeLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  afterLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat)

def describeLane (lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)) : String :=
  match lane? with
  | some (_, worker) => s!"some (owner token, worker {worker})"
  | none => "none"

def checkLaneRecord (label : String) (routeTid? : Option Nat)
    (token : LeanIn.Sched.Executor.OwnerToken) (worker : Nat)
    (record : LaneRecord) : IO Bool :=
  match routeTid? with
  | none => do
      reportFailure s!"{label}: {record.label} owner-lane identity before and after equals the accepting route-call lane"
        "no route-call TID was recorded"
      pure false
  | some routeTid =>
      let ok := record.beforeTid == routeTid && record.afterTid == routeTid
        && laneMatches token record.beforeLane worker
        && laneMatches token record.afterLane worker
      if ok then do
        reportPass s!"{label}: {record.label} owner-lane identity before and after equals the accepting route-call lane"
        pure true
      else do
        reportFailure
          s!"{label}: {record.label} owner-lane identity before and after equals the accepting route-call lane"
          s!"routeTid={routeTid}, beforeTid={record.beforeTid}, afterTid={record.afterTid}, \
            beforeLane={describeLane record.beforeLane}, afterLane={describeLane record.afterLane}"
        pure false

def checkLaneRecords (label : String) (routeTid? : Option Nat)
    (token : LeanIn.Sched.Executor.OwnerToken) (worker : Nat)
    (records : Array LaneRecord) : IO Bool := do
  let mut ok := true
  if records.isEmpty then do
    reportFailure label "no awaited operation recorded an owner-lane identity"
    ok := false
  for record in records do
    ok := (← checkLaneRecord label routeTid? token worker record) && ok
  pure ok

def describePinnedFailure : LeanIn.Runtime.PinnedServeFailure → String
  | .refused refusal =>
      match refusal with
      | .nonOwner => ".refused .nonOwner"
      | .unregisteredThread => ".refused .unregisteredThread"
      | .stoppedLane => ".refused .stoppedLane"
  | .failed cause => s!".failed ({describeError cause})"

def checkPinnedRouteOk (label : String)
    (outcome : Except LeanIn.Runtime.PinnedServeFailure Unit) : IO Bool :=
  match outcome with
  | .ok () => do
      reportPass label
      pure true
  | .error failure => do
      reportFailure label s!"observed .error ({describePinnedFailure failure})"
      pure false

def checkPinnedRouteFailedClosed (label : String)
    (outcome : Except LeanIn.Runtime.PinnedServeFailure Unit) : IO Bool :=
  match outcome with
  | .error (.failed (.userError message)) =>
      if message == LeanIn.Runtime.pinnedClosedMessage then do
        reportPass label
        pure true
      else do
        reportFailure label
          s!"expected .failed with the typed closed-await detail {reprStr LeanIn.Runtime.pinnedClosedMessage}, observed {reprStr message}"
        pure false
  | .error (.failed cause) => do
      reportFailure label
        s!"expected .failed with the typed closed-await detail {reprStr LeanIn.Runtime.pinnedClosedMessage}, observed {describeError cause}"
      pure false
  | .error (.refused refusal) => do
      reportFailure label s!"expected .failed closed-await detail, observed .refused {reprStr refusal}"
      pure false
  | .ok () => do
      reportFailure label "expected .failed closed-await detail, observed .ok ()"
      pure false

/-! ## Gates, latches and the wrapped harness clock -/

structure Gate where
  state : Std.Mutex Bool
  cv : Std.Condvar

def Gate.new : IO Gate := do
  let state ← Std.Mutex.new false
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Gate.release (gate : Gate) : IO Unit :=
  gate.state.atomically do
    set true
    gate.cv.notifyAll

def Gate.wait (gate : Gate) : IO Unit :=
  gate.state.atomicallyOnce gate.cv (pred := do return (← get)) (k := pure ())

def Gate.isReleased (gate : Gate) : IO Bool :=
  gate.state.atomically do pure (← get)

structure ArmCounter where
  state : Std.Mutex Nat
  cv : Std.Condvar

def ArmCounter.new : IO ArmCounter := do
  let state ← Std.Mutex.new 0
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def ArmCounter.bump (counter : ArmCounter) : IO Unit :=
  counter.state.atomically do
    set ((← get) + 1)
    counter.cv.notifyAll

def ArmCounter.waitAbove (counter : ArmCounter) (before : Nat) : IO Unit :=
  counter.state.atomicallyOnce counter.cv
    (pred := do return (← get) > before)
    (k := pure ())

def recordingClock (base : LeanIn.Runtime.Clock) (arms : ArmCounter) :
    LeanIn.Runtime.Clock :=
  { base with
    schedule := fun delay cancel fire => do
      base.schedule delay cancel fire
      arms.bump
    scheduleCancel := fun delay cancel fire onCancel => do
      let retire ← base.scheduleCancel delay cancel fire onCancel
      arms.bump
      pure retire }

def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def fireStop (stop : LeanIn.Task.Task Unit) : IO Unit :=
  LeanIn.Task.Cancel.cancel stop.token

/-! ## Announce latch and check-owned loopback TCP client -/

structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit :=
  announce.state.atomically do
    if (← get).isNone then
      set (some (.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit :=
  announce.state.atomically do
    if (← get).isNone then
      set (some (.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none => return (.error (.userError "the route announce wait woke without a state")))

def connectClient (address : Std.Net.SocketAddress) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  pure client

def clientSend (client : Std.Async.TCP.Socket.Client) (bytes : ByteArray) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client bytes)

def clientShutdown (client : Std.Async.TCP.Socket.Client) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)

def clientRecv? (client : Std.Async.TCP.Socket.Client) : IO (Option ByteArray) :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 65536)

partial def readAtLeastLoop (client : Std.Async.TCP.Socket.Client) (target : Nat)
    (acc : ByteArray) : IO ByteArray := do
  if acc.size >= target then pure acc
  else
    match ← clientRecv? client with
    | none => pure acc
    | some chunk => readAtLeastLoop client target (acc ++ chunk)

def readAtLeast (client : Std.Async.TCP.Socket.Client) (target : Nat) : IO ByteArray :=
  readAtLeastLoop client target ByteArray.empty

partial def readToEndLoop (client : Std.Async.TCP.Socket.Client) (acc : ByteArray) : IO ByteArray := do
  match ← clientRecv? client with
  | none => pure acc
  | some chunk => readToEndLoop client (acc ++ chunk)

def readToEnd (client : Std.Async.TCP.Socket.Client) : IO ByteArray :=
  readToEndLoop client ByteArray.empty

def withClient {α : Type} (address : Std.Net.SocketAddress)
    (body : Std.Async.TCP.Socket.Client → IO α) : IO α := do
  let client ← connectClient address
  try
    body client
  finally
    try
      clientShutdown client
    catch _error => pure ()

/-! ## Pinned route launch and drive helpers -/

structure PinnedRouteHandle (cap : Nat) where
  executor : LeanIn.Runtime.Executor cap
  announce : Announce
  server : _root_.Task (Except IO.Error Unit)
  routeOutcomeRef : IO.Ref (Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  routeTidRef : IO.Ref (Option Nat)
  announceCountRef : IO.Ref Nat
  routeDoneRef : IO.Ref Bool

structure PinnedRouteResult where
  outcome : Except LeanIn.Runtime.PinnedServeFailure Unit
  routeTid : Option Nat
  announceCount : Nat
  announced : Option Std.Net.SocketAddress
  routeDone : Bool

def launchPinnedRoute {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (connections : Nat)
    (body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit) :
    IO (PinnedRouteHandle cap) := do
  let announce ← Announce.new
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let routeTidRef ← IO.mkRef (none : Option Nat)
  let announceCountRef ← IO.mkRef (0 : Nat)
  let routeDoneRef ← IO.mkRef false
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let result ← LeanIn.Runtime.withCarrierLoop fun loop => do
          let tid := (← IO.getTID).toNat
          routeTidRef.set (some tid)
          let hooks ← LeanIn.Runtime.Hooks.new
          LeanIn.Runtime.servePinned loop executor hooks (LeanIn.Runtime.loopback 0)
            (some connections)
            (fun address _ => do
              announceCountRef.modify fun count => count + 1
              Announce.publish announce address)
            body
        routeOutcomeRef.set (some result)
        routeDoneRef.set true
      catch error =>
        routeDoneRef.set true
        Announce.fail announce error
        throw error) _root_.Task.Priority.dedicated
  pure { executor := executor, announce := announce, server := server,
         routeOutcomeRef := routeOutcomeRef, routeTidRef := routeTidRef,
         announceCountRef := announceCountRef, routeDoneRef := routeDoneRef }

def drivePinnedRoute {cap : Nat} {α : Type} (handle : PinnedRouteHandle cap)
    (drive : PinnedRouteHandle cap → Std.Net.SocketAddress → IO α) :
    IO (Except IO.Error (α × PinnedRouteResult)) := do
  match ← Announce.wait handle.announce with
  | .error error => do
      try handle.executor.stop catch _error => pure ()
      try
        let _ ← IO.wait handle.server
        pure ()
      catch _error => pure ()
      try LeanIn.Runtime.Io.stop catch _error => pure ()
      pure (.error error)
  | .ok address => do
      let clientResult : Except IO.Error α ←
        try
          pure (.ok (← drive handle address))
        catch error =>
          try handle.executor.stop catch _error => pure ()
          pure (.error error)
      let serverResult : Except IO.Error Unit ←
        try
          let result ← IO.wait handle.server
          pure result
        catch error => pure (.error error)
      try handle.executor.stop catch _error => pure ()
      try LeanIn.Runtime.Io.stop catch _error => pure ()
      match clientResult with
      | .error error => pure (.error error)
      | .ok value =>
          match serverResult with
          | .error error => pure (.error error)
          | .ok () => do
              let outcome? ← handle.routeOutcomeRef.get
              let routeTid? ← handle.routeTidRef.get
              let announceCount ← handle.announceCountRef.get
              let routeDone ← handle.routeDoneRef.get
              match outcome? with
              | none => pure (.error (.userError "the route task returned without recording an outcome"))
              | some outcome =>
                  pure (.ok (value, { outcome := outcome, routeTid := routeTid?,
                                      announceCount := announceCount, announced := some address,
                                      routeDone := routeDone }))

def withPinnedRoute {cap : Nat} {α : Type} (executor : LeanIn.Runtime.Executor cap)
    (connections : Nat)
    (body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit)
    (drive : PinnedRouteHandle cap → Std.Net.SocketAddress → IO α) :
    IO (Except IO.Error (α × PinnedRouteResult)) := do
  let handle ← launchPinnedRoute executor connections body
  drivePinnedRoute handle drive

/-! ## Pinned crossings, owner pushes and compiled-machine lowering -/

def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

def pinnedLane : LeanIn.Runtime.Pinned
    (Option (LeanIn.Sched.Executor.OwnerToken × Nat)) :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.currentOwnerLane?))

def ownerPush (pc : LeanIn.Runtime.PinnedConn) :
    LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    let _ ← (LeanIn.Runtime.PinnedConn.route pc).admissionPush item
    pure ()

/-- The public owner-lane escape used for TID sampling in a pinned body. -/
def ownerIO {α : Type} (pc : LeanIn.Runtime.PinnedConn)
    (action : IO α) : LeanIn.Runtime.Pinned (Except IO.Error α) := do
  match ← LeanIn.Runtime.PinnedConn.awaitLeaf (α := α) pc (fun resume => do
      let r : Except IO.Error α ←
        try
          let value ← action
          pure (.ok value)
        catch error =>
          pure (.error error)
      resume (match r with
        | .ok value => .value value
        | .error error => .error error)) with
  | .value value => pure (.ok value)
  | .error error => pure (.error error)
  | .abort error => pure (.error error)

/-! ## Scripted bytes -/

def recvSize : UInt64 := 65536

def sendOne : ByteArray := "send:alpha;".toUTF8

def sendAllChunks : Array ByteArray :=
  #["sendAll:one;".toUTF8, "sendAll:two;".toUTF8]

def sendAsyncData : ByteArray := "sendAsync:beta;".toUTF8

def sendAllAsyncChunks : Array ByteArray :=
  #["sendAllAsync:gamma;".toUTF8, "sendAllAsync:delta;".toUTF8]

def oneByteControl : ByteArray := "c".toUTF8

def expectedSendWire : ByteArray :=
  sendOne ++ sendAllChunks.foldl (· ++ ·) ByteArray.empty ++ sendAsyncData
    ++ sendAllAsyncChunks.foldl (· ++ ·) ByteArray.empty ++ oneByteControl

def replyPieceA : ByteArray := "pinned-raw-reply-alpha;".toUTF8
def replyPieceB : ByteArray := "beta-omega;".toUTF8
def scriptedReply : ByteArray := replyPieceA ++ replyPieceB

/-! ## Row 1 structures and compiled received loops -/

structure LaneObs where
  label : String
  beforeTid : Nat
  afterTid : Nat
  beforeLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  afterLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat)

structure RecvObs where
  data : ByteArray := ByteArray.empty
  eof : Bool := false
  error? : Option String := none
  pieces : Nat := 0
  lanes : Array LaneObs := #[]
deriving Inhabited

def toLaneRecord (obs : LaneObs) : LaneRecord :=
  { label := obs.label, beforeTid := obs.beforeTid, afterTid := obs.afterTid,
    beforeLane := obs.beforeLane, afterLane := obs.afterLane }

def lanesToRecords (lanes : Array LaneObs) : Array LaneRecord :=
  lanes.map toLaneRecord

/-- Compiled pinned-body loop for `PinnedConn.recvAsync`: awaits through the connection route's
owner-lane machine-await, accumulates data in order, records the owner lane before and after
each awaited call, and returns on clean EOF or a typed error. -/
async def recvAsyncLoopMachine (c : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (acc : ByteArray) (pieces : Nat) (lanes : Array LaneObs) : RecvObs := do
  let beforeTid : Nat :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let beforeLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let r : Except LeanIn.Net.Error (Option ByteArray) :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.PinnedConn.recvAsync c recvSize))
  let afterTid : Nat :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let afterLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let lanes := lanes.push
    { label := s!"recvAsync#{pieces + 1}", beforeTid := beforeTid, afterTid := afterTid,
      beforeLane := beforeLane, afterLane := afterLane }
  match r with
  | .ok (some bytes) =>
      if bytes.isEmpty then
        return { data := acc, eof := false, error? := some "recvAsync returned empty data",
                 pieces := pieces, lanes := lanes }
      else
        let acc := acc ++ bytes
        let pieces := pieces + 1
        recurse
  | .ok none =>
      return { data := acc, eof := true, error? := none, pieces := pieces, lanes := lanes }
  | .error error =>
      return { data := acc, eof := false, error? := some (describeNetError error),
               pieces := pieces, lanes := lanes }

/-- Compiled pinned-body loop for `PinnedConn.recvWith?` with default controls. -/
async def recvWithLoopMachine (c : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (clock : LeanIn.Runtime.Clock)
    (acc : ByteArray) (pieces : Nat) (lanes : Array LaneObs) : RecvObs := do
  let beforeTid : Nat :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let beforeLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let r : Except LeanIn.Net.Error (Option (Option ByteArray)) :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.PinnedConn.recvWith? c clock ({} : LeanIn.Runtime.PinnedRecvControls)))
  let afterTid : Nat :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let afterLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let lanes := lanes.push
    { label := s!"recvWith?#{pieces + 1}", beforeTid := beforeTid, afterTid := afterTid,
      beforeLane := beforeLane, afterLane := afterLane }
  match r with
  | .ok (some (some bytes)) =>
      if bytes.isEmpty then
        return { data := acc, eof := false, error? := some "recvWith? returned empty data",
                 pieces := pieces, lanes := lanes }
      else
        let acc := acc ++ bytes
        let pieces := pieces + 1
        recurse
  | .ok (some none) =>
      return { data := acc, eof := true, error? := none, pieces := pieces, lanes := lanes }
  | .ok none =>
      return { data := acc, eof := false, error? := some "recvWith? reported deadline/stall none",
               pieces := pieces, lanes := lanes }
  | .error error =>
      return { data := acc, eof := false, error? := some (describeNetError error),
               pieces := pieces, lanes := lanes }

structure SendAsyncObs where
  sendAsyncResult : Except LeanIn.Net.Error Unit
  zeroSendResult : Except LeanIn.Net.Error Unit
  sendAllAsyncResult : Except LeanIn.Net.Error Unit
  emptySendAllResult : Except LeanIn.Net.Error Unit
  controlResult : Except LeanIn.Net.Error Unit
  lanes : Array LaneObs
deriving Inhabited

/-- Compiled pinned-body machine for the awaited send operations, including the zero-size and
empty-payload no-op controls and a same-run one-byte control. -/
async def sendAsyncMachine (c : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (sendAsyncData : ByteArray) (sendAllAsyncChunks : Array ByteArray)
    (oneByteControl : ByteArray) : SendAsyncObs := do
  let l0tid : Nat := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let l0lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let r1 : Except LeanIn.Net.Error Unit :=
    await (LeanIn.Async.awaitOp push (LeanIn.Runtime.PinnedConn.sendAsync c sendAsyncData))
  let l1tid : Nat := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let l1lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let l2tid : Nat := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let l2lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let rZero : Except LeanIn.Net.Error Unit :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.PinnedConn.sendAsync c ByteArray.empty))
  let l3tid : Nat := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let l3lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let l4tid : Nat := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let l4lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let r2 : Except LeanIn.Net.Error Unit :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.PinnedConn.sendAllAsync c sendAllAsyncChunks))
  let l5tid : Nat := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let l5lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let l6tid : Nat := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let l6lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let rEmpty : Except LeanIn.Net.Error Unit :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.PinnedConn.sendAllAsync c #[]))
  let l7tid : Nat := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let l7lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let l8tid : Nat := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let l8lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let rControl : Except LeanIn.Net.Error Unit :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.PinnedConn.sendAsync c oneByteControl))
  let l9tid : Nat := await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let l9lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  return { sendAsyncResult := r1, zeroSendResult := rZero,
           sendAllAsyncResult := r2, emptySendAllResult := rEmpty,
           controlResult := rControl,
           lanes := #[
             { label := "sendAsync", beforeTid := l0tid, afterTid := l1tid,
               beforeLane := l0lane, afterLane := l1lane },
             { label := "zero-size sendAsync", beforeTid := l2tid, afterTid := l3tid,
               beforeLane := l2lane, afterLane := l3lane },
             { label := "sendAllAsync", beforeTid := l4tid, afterTid := l5tid,
               beforeLane := l4lane, afterLane := l5lane },
             { label := "empty sendAllAsync", beforeTid := l6tid, afterTid := l7tid,
               beforeLane := l6lane, afterLane := l7lane },
             { label := "one-byte sendAsync control", beforeTid := l8tid, afterTid := l9tid,
               beforeLane := l8lane, afterLane := l9lane }] }

def recordSendLane (laneRef : IO.Ref (Array LaneRecord)) (label : String)
    (beforeTid afterTid : Nat)
    (beforeLane afterLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat)) : IO Unit :=
  laneRef.modify fun lanes =>
    lanes.push { label := label, beforeTid := beforeTid, afterTid := afterTid,
                 beforeLane := beforeLane, afterLane := afterLane }

def row1SendBody (laneRef : IO.Ref (Array LaneRecord))
    (asyncRef : IO.Ref (Option SendAsyncObs)) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  let beforeTid ← pinnedIO tidNow
  let beforeLane ← pinnedLane
  LeanIn.Runtime.PinnedConn.send pc sendOne
  let afterTid ← pinnedIO tidNow
  let afterLane ← pinnedLane
  pinnedIO (recordSendLane laneRef "send" beforeTid afterTid beforeLane afterLane)
  let beforeTid2 ← pinnedIO tidNow
  let beforeLane2 ← pinnedLane
  LeanIn.Runtime.PinnedConn.sendAll pc sendAllChunks
  let afterTid2 ← pinnedIO tidNow
  let afterLane2 ← pinnedLane
  pinnedIO (recordSendLane laneRef "sendAll" beforeTid2 afterTid2 beforeLane2 afterLane2)
  let routeVal ← (LeanIn.Runtime.PinnedConn.route pc).run
    (fun pc' => sendAsyncMachine pc' (ownerPush pc') sendAsyncData sendAllAsyncChunks
      oneByteControl)
  match routeVal with
  | .ok obs => pinnedIO (asyncRef.set (some obs))
  | .error error => throw error

partial def recvQuestionLoop (pc : LeanIn.Runtime.PinnedConn)
    (obsRef : IO.Ref (Option RecvObs))
    (acc : ByteArray) (pieces : Nat) (lanes : Array LaneObs) :
    LeanIn.Runtime.Pinned Unit := do
  let beforeTid ← pinnedIO tidNow
  let beforeLane ← pinnedLane
  let r ← LeanIn.Runtime.PinnedConn.recv? pc recvSize
  let afterTid ← pinnedIO tidNow
  let afterLane ← pinnedLane
  let lanes := lanes.push
    { label := s!"recv?#{pieces + 1}", beforeTid := beforeTid, afterTid := afterTid,
      beforeLane := beforeLane, afterLane := afterLane }
  match r with
  | some (some bytes) =>
      if bytes.isEmpty then
        pinnedIO (obsRef.set (some
          { data := acc, eof := false, error? := some "recv? returned empty data",
            pieces := pieces, lanes := lanes }))
      else
        let acc := acc ++ bytes
        let pieces := pieces + 1
        recvQuestionLoop pc obsRef acc pieces lanes
  | some none =>
      pinnedIO (obsRef.set (some
        { data := acc, eof := true, error? := none, pieces := pieces, lanes := lanes }))
  | none =>
      pinnedIO (obsRef.set (some
        { data := acc, eof := false, error? := some "recv? reported the owner-stop none",
          pieces := pieces, lanes := lanes }))

def row1RecvQuestionBody (obsRef : IO.Ref (Option RecvObs)) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  recvQuestionLoop pc obsRef ByteArray.empty 0 #[]

partial def recvPlainLoop (pc : LeanIn.Runtime.PinnedConn)
    (obsRef : IO.Ref (Option RecvObs))
    (acc : ByteArray) (pieces : Nat) (lanes : Array LaneObs) :
    LeanIn.Runtime.Pinned Unit := do
  let beforeTid ← pinnedIO tidNow
  let beforeLane ← pinnedLane
  let r ← LeanIn.Runtime.PinnedConn.recv pc recvSize
  let afterTid ← pinnedIO tidNow
  let afterLane ← pinnedLane
  let lanes := lanes.push
    { label := s!"recv#{pieces + 1}", beforeTid := beforeTid, afterTid := afterTid,
      beforeLane := beforeLane, afterLane := afterLane }
  match r with
  | some bytes =>
      if bytes.isEmpty then
        pinnedIO (obsRef.set (some
          { data := acc, eof := false, error? := some "recv returned empty data",
            pieces := pieces, lanes := lanes }))
      else
        let acc := acc ++ bytes
        let pieces := pieces + 1
        recvPlainLoop pc obsRef acc pieces lanes
  | none =>
      pinnedIO (obsRef.set (some
        { data := acc, eof := true, error? := none, pieces := pieces, lanes := lanes }))

def row1RecvPlainBody (obsRef : IO.Ref (Option RecvObs)) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  recvPlainLoop pc obsRef ByteArray.empty 0 #[]

def row1RecvAsyncBody (obsRef : IO.Ref (Option RecvObs)) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  let routeVal ← (LeanIn.Runtime.PinnedConn.route pc).run
    (fun pc' => recvAsyncLoopMachine pc' (ownerPush pc') ByteArray.empty 0 #[])
  match routeVal with
  | .ok obs => pinnedIO (obsRef.set (some obs))
  | .error error => throw error

def row1RecvWithBody (clock : LeanIn.Runtime.Clock)
    (obsRef : IO.Ref (Option RecvObs)) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  let routeVal ← (LeanIn.Runtime.PinnedConn.route pc).run
    (fun pc' => recvWithLoopMachine pc' (ownerPush pc') clock ByteArray.empty 0 #[])
  match routeVal with
  | .ok obs => pinnedIO (obsRef.set (some obs))
  | .error error => throw error

def sendScriptedReply (client : Std.Async.TCP.Socket.Client) : IO Unit := do
  clientSend client replyPieceA
  clientSend client replyPieceB
  clientShutdown client

def checkRecvObs (label : String) (expected : ByteArray) (route : PinnedRouteResult)
    (routeTid? : Option Nat) (token : LeanIn.Sched.Executor.OwnerToken)
    (obs? : Option RecvObs) : IO Bool := do
  let mut ok := true
  ok := (← checkPinnedRouteOk s!"{label}: route returns .ok ()" route.outcome) && ok
  match obs? with
  | none => do
      reportFailure s!"{label}: a receive observation was recorded" "no observation was recorded"
      ok := false
  | some obs => do
      ok := (← checkEqBytes s!"{label}: scripted reply bytes arrive in order without loss"
        expected obs.data) && ok
      ok := (← checkTrue s!"{label}: clean EOF is observed" obs.eof) && ok
      ok := (← checkEq s!"{label}: no typed error is observed" (none : Option String) obs.error?) && ok
      ok := (← checkTrue s!"{label}: at least one data piece was received" (obs.pieces > 0)) && ok
      ok := (← checkLaneRecords label routeTid? token 0 (lanesToRecords obs.lanes)) && ok
  pure ok

def runRow1Send : IO Bool := do
  let label := "pinned-await-exchange send"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let laneRef ← IO.mkRef (#[] : Array LaneRecord)
    let asyncRef ← IO.mkRef (none : Option SendAsyncObs)
    let clientResult ← withPinnedRoute executor 1
      (row1SendBody laneRef asyncRef) (fun _handle address => do
        withClient address fun client => do
          let got ← readAtLeast client expectedSendWire.size
          let trailing ← readToEnd client
          pure (got, trailing))
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok ((got, trailing), route) => do
        let mut ok := true
        ok := (← checkEqBytes
          s!"{label}: send, sendAll, sendAsync and sendAllAsync deliver exact concatenated bytes in program order"
          expectedSendWire got) && ok
        ok := (← checkEqBytes
          s!"{label}: zero-size sendAsync and empty sendAllAsync write no wire bytes beside the one-byte control"
          ByteArray.empty trailing) && ok
        ok := (← checkPinnedRouteOk s!"{label}: route returns .ok ()" route.outcome) && ok
        let lanes ← laneRef.get
        ok := (← checkLaneRecords label route.routeTid token 0 lanes) && ok
        match ← asyncRef.get with
        | none => do
            reportFailure s!"{label}: awaited async send results were recorded"
              "no async observation was recorded"
            ok := false
        | some obs => do
            ok := (← checkNetUnitOk s!"{label}: sendAsync settles .ok ()"
              obs.sendAsyncResult) && ok
            ok := (← checkNetUnitOk s!"{label}: zero-size sendAsync settles .ok ()"
              obs.zeroSendResult) && ok
            ok := (← checkNetUnitOk s!"{label}: sendAllAsync settles .ok ()"
              obs.sendAllAsyncResult) && ok
            ok := (← checkNetUnitOk s!"{label}: empty sendAllAsync settles .ok ()"
              obs.emptySendAllResult) && ok
            ok := (← checkNetUnitOk s!"{label}: one-byte sendAsync control settles .ok ()"
              obs.controlResult) && ok
            ok := (← checkLaneRecords label route.routeTid token 0
              (lanesToRecords obs.lanes)) && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

def runRow1RecvPart (label : String)
    (body : IO.Ref (Option RecvObs) → LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit) :
    IO Bool := do
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let obsRef ← IO.mkRef (none : Option RecvObs)
    let routeBody := body obsRef
    let clientResult ← withPinnedRoute executor 1 routeBody
      (fun _handle address => do
        withClient address fun client => do
          sendScriptedReply client
          readToEnd client)
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok (trailing, route) => do
        let mut ok := true
        ok := (← checkEqBytes s!"{label}: no server bytes follow the scripted reply"
          ByteArray.empty trailing) && ok
        ok := (← checkRecvObs label scriptedReply route route.routeTid token
          (← obsRef.get)) && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

def runRow1RecvAsync : IO Bool :=
  runRow1RecvPart "pinned-await-exchange recvAsync" row1RecvAsyncBody

def runRecvWithDataPart (label : String) : IO Bool := do
  try
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clock hc
    runRow1RecvPart label (row1RecvWithBody clock)
  catch error => do
    reportFailure s!"{label}: clock setup" (describeError error)
    pure false

def runRow1RecvWith : IO Bool :=
  runRecvWithDataPart "pinned-await-exchange recvWith?"

def runRow1RecvQuestion : IO Bool :=
  runRow1RecvPart "pinned-await-exchange recv?" row1RecvQuestionBody

def runRow1RecvPlain : IO Bool :=
  runRow1RecvPart "pinned-await-exchange recv" row1RecvPlainBody

/-! ## Row 2 — stop, deadline, owner close, cancellation and explicit-close races -/

structure DirectObs (α : Type) where
  inner? : Option α := none
  outerError? : Option String := none
  count : Nat := 0
  lanes : Array LaneObs := #[]

structure DirectCancelObs where
  outcomeClass : String := "none"
  count : Nat := 0
  lanes : Array LaneObs := #[]

/-- Run one direct owner-lane `PinnedConn.recvWith?` step inside `route.run`: build the operation
context from the connection route, record the owner lane and TID before the step from the route
context and after it from the callback-supplied context, and complete the route body from the
operation's single continuation with that callback context. -/
def directRecvWithRun (pc : LeanIn.Runtime.PinnedConn) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) (entered? : Option Gate)
    (countRef : IO.Ref Nat) (lanesRef : IO.Ref (Array LaneObs)) :
    LeanIn.Runtime.Pinned
      (Except IO.Error (Except LeanIn.Net.Error (Option (Option ByteArray)))) :=
  (LeanIn.Runtime.PinnedConn.route pc).run (fun pc' =>
    ⟨fun k ctx => do
      let beforeTid ← tidNow
      let beforeLane := ctx.currentOwnerLane?
      let token ← LeanIn.Task.Cancel.new
      let push := ownerPush pc'
      let opCtx := (LeanIn.Runtime.PinnedConn.route pc').opCtx token push
      (LeanIn.Runtime.PinnedConn.recvWith? pc' clock controls).step
        (fun r (ctx' : LeanIn.Task.Ctx) => do
          let afterTid ← tidNow
          let afterLane := ctx'.currentOwnerLane?
          countRef.modify fun count => count + 1
          lanesRef.modify fun lanes => lanes.push
            { label := "recvWith?", beforeTid := beforeTid, afterTid := afterTid,
              beforeLane := beforeLane, afterLane := afterLane }
          k (.ok r) ctx')
        opCtx
      match entered? with
      | some gate => gate.release
      | none => pure ()
      pure ()⟩)

def directRecvWithBody (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) (entered? : Option Gate)
    (obsRef : IO.Ref (Option (DirectObs (Except LeanIn.Net.Error (Option (Option ByteArray)))))) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  let countRef ← pinnedIO (IO.mkRef (0 : Nat))
  let lanesRef ← pinnedIO (IO.mkRef (#[] : Array LaneObs))
  let res ← directRecvWithRun pc clock controls entered? countRef lanesRef
  let count ← pinnedIO countRef.get
  let lanes ← pinnedIO lanesRef.get
  match res with
  | .ok inner =>
      pinnedIO (obsRef.set (some
        { inner? := some inner, outerError? := none, count := count, lanes := lanes }))
  | .error error =>
      pinnedIO (obsRef.set (some
        { inner? := none, outerError? := some (describeError error), count := count,
          lanes := lanes }))

/-- Run one direct owner-lane `PinnedConn.recvAsync` step inside `route.run`, recording its
single callback outcome, count and owner-lane identity, with the after-lane read from the
callback-supplied context and that context passed to the route continuation. The body returns
immediately after the step arms; the caller stops the owner executor to drive the owner-close
settlement. -/
def directRecvAsyncStopBody (entered resultGate : Gate)
    (obsRef : IO.Ref DirectCancelObs) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  let _ ← (LeanIn.Runtime.PinnedConn.route pc).run (fun pc' =>
    ⟨fun k ctx => do
      let beforeTid ← tidNow
      let beforeLane := ctx.currentOwnerLane?
      let token ← LeanIn.Task.Cancel.new
      let push := ownerPush pc'
      let opCtx := (LeanIn.Runtime.PinnedConn.route pc').opCtx token push
      (LeanIn.Runtime.PinnedConn.recvAsync pc' recvSize).step
        (fun r (ctx' : LeanIn.Task.Ctx) => do
          let afterTid ← tidNow
          let afterLane := ctx'.currentOwnerLane?
          obsRef.modify fun obs =>
            { obs with outcomeClass := netRecvClass r, count := obs.count + 1,
                       lanes := obs.lanes.push
                         { label := "recvAsync", beforeTid := beforeTid, afterTid := afterTid,
                           beforeLane := beforeLane, afterLane := afterLane } }
          resultGate.release
          k (.ok ()) ctx')
        opCtx
      entered.release
      pure ()⟩)
  pure ()

/-- Run one direct owner-lane operation whose operation-context token is cancelled from the
check thread after the arm gate: `recvAsync` (kind 0), `sendAsync` (kind 1) or `sendAllAsync`
(kind 2). -/
def directCancelBody (opKind : Nat) (payload : ByteArray) (chunks : Array ByteArray)
    (token : LeanIn.Task.Cancel) (entered : Gate) (obsRef : IO.Ref DirectCancelObs) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  let routeVal ← (LeanIn.Runtime.PinnedConn.route pc).run (fun pc' =>
    ⟨fun k ctx => do
      let beforeTid ← tidNow
      let beforeLane := ctx.currentOwnerLane?
      let push := ownerPush pc'
      let opCtx := (LeanIn.Runtime.PinnedConn.route pc').opCtx token push
      let recordOutcome (ctx' : LeanIn.Task.Ctx) (label outcomeClass : String) : IO Unit := do
        let afterTid ← tidNow
        let afterLane := ctx'.currentOwnerLane?
        obsRef.modify fun obs =>
          { obs with outcomeClass := outcomeClass, count := obs.count + 1,
                     lanes := obs.lanes.push
                       { label := label, beforeTid := beforeTid, afterTid := afterTid,
                         beforeLane := beforeLane, afterLane := afterLane } }
      if opKind == 0 then
        (LeanIn.Runtime.PinnedConn.recvAsync pc' recvSize).step
          (fun r (ctx' : LeanIn.Task.Ctx) => do
            recordOutcome ctx' "recvAsync" (netRecvClass r)
            k (.ok ()) ctx')
          opCtx
      else if opKind == 1 then
        (LeanIn.Runtime.PinnedConn.sendAsync pc' payload).step
          (fun r (ctx' : LeanIn.Task.Ctx) => do
            recordOutcome ctx' "sendAsync" (netRecvClass r)
            k (.ok ()) ctx')
          opCtx
      else
        (LeanIn.Runtime.PinnedConn.sendAllAsync pc' chunks).step
          (fun r (ctx' : LeanIn.Task.Ctx) => do
            recordOutcome ctx' "sendAllAsync" (netRecvClass r)
            k (.ok ()) ctx')
          opCtx
      entered.release
      pure ()⟩)
  match routeVal with
  | .ok () => pure ()
  | .error error => throw error

structure SendAfterCloseObs where
  sendAsyncResult : Except LeanIn.Net.Error Unit
  sendAllAsyncResult : Except LeanIn.Net.Error Unit
  lanes : Array LaneObs
deriving Inhabited

async def sendAfterCloseMachine (c : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (payload : ByteArray) (chunks : Array ByteArray) : SendAfterCloseObs := do
  let beforeTid : Nat :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let beforeLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let r1 : Except LeanIn.Net.Error Unit :=
    await (LeanIn.Async.awaitOp push (LeanIn.Runtime.PinnedConn.sendAsync c payload))
  let after1Tid : Nat :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let after1Lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let before2Tid : Nat :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let before2Lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  let r2 : Except LeanIn.Net.Error Unit :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.PinnedConn.sendAllAsync c chunks))
  let after2Tid : Nat :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO tidNow))
  let after2Lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.awaitOp push LeanIn.Task.Async.currentOwnerLane?)
  return { sendAsyncResult := r1, sendAllAsyncResult := r2,
           lanes := #[
             { label := "sendAsync after explicit close", beforeTid := beforeTid,
               afterTid := after1Tid, beforeLane := beforeLane, afterLane := after1Lane },
             { label := "sendAllAsync after explicit close", beforeTid := before2Tid,
               afterTid := after2Tid, beforeLane := before2Lane, afterLane := after2Lane }] }

def closedSendPayload : ByteArray := "closed-send-payload".toUTF8

def closedSendChunks : Array ByteArray :=
  #["closed-send-a".toUTF8, "closed-send-b".toUTF8]

def row2CloseSendBody (obsRef : IO.Ref (Option SendAfterCloseObs)) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  LeanIn.Runtime.PinnedConn.close pc
  let routeVal ← (LeanIn.Runtime.PinnedConn.route pc).run
    (fun pc' => sendAfterCloseMachine pc' (ownerPush pc') closedSendPayload closedSendChunks)
  match routeVal with
  | .ok obs => pinnedIO (obsRef.set (some obs))
  | .error error => throw error

def largeSendPayload : ByteArray :=
  ByteArray.mk (Array.replicate (8 * 1024 * 1024) (0x5A : UInt8))

def largeSendChunks : Array ByteArray :=
  let chunk : ByteArray := ByteArray.mk (Array.replicate (1024 * 1024) (0x5A : UInt8))
  Array.replicate 16 chunk

def checkDirectInnerCancelled (label : String)
    (obs? : Option (DirectObs (Except LeanIn.Net.Error (Option (Option ByteArray))))) : IO Bool :=
  match obs? with
  | none => do
      reportFailure label "no observation was recorded"
      pure false
  | some obs => do
      let mut ok := true
      match obs.inner? with
      | some inner =>
          ok := (← checkNetCancelled s!"{label}: receive yields .error .cancelled once" inner) && ok
      | none => do
          reportFailure s!"{label}: receive yields .error .cancelled once"
            s!"no receive result was recorded; outer error {reprStr obs.outerError?}"
          ok := false
      ok := (← checkEqNat s!"{label}: continuation settles exactly once" 1 obs.count) && ok
      ok := (← checkEq s!"{label}: no outer route error" (none : Option String) obs.outerError?) && ok
      pure ok

def checkDirectDeadlineNone (label : String)
    (obs? : Option (DirectObs (Except LeanIn.Net.Error (Option (Option ByteArray))))) : IO Bool :=
  match obs? with
  | none => do
      reportFailure label "no observation was recorded"
      pure false
  | some obs => do
      let mut ok := true
      match obs.inner? with
      | some (.ok none) => do
          reportPass s!"{label}: deadline winner yields .ok none"
      | some other => do
          let detail := match other with
            | .ok (some (some bytes)) => s!".ok (some (some {describeBytes bytes}))"
            | .ok (some none) => ".ok (some none)"
            | .ok none => ".ok none"
            | .error error => s!".error ({describeNetError error})"
          reportFailure s!"{label}: deadline winner yields .ok none" s!"observed {detail}"
          ok := false
      | none => do
          reportFailure s!"{label}: deadline winner yields .ok none"
            s!"no receive result was recorded; outer error {reprStr obs.outerError?}"
          ok := false
      ok := (← checkEqNat s!"{label}: continuation settles exactly once" 1 obs.count) && ok
      ok := (← checkEq s!"{label}: no outer route error" (none : Option String) obs.outerError?) && ok
      pure ok

def runRow2Stop : IO Bool := do
  let label := "pinned-await-stop-cancel-close-race stop"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clock hc
    let stop ← newStop
    let entered ← Gate.new
    let obsRef ← IO.mkRef (none : Option
      (DirectObs (Except LeanIn.Net.Error (Option (Option ByteArray)))))
    let controls : LeanIn.Runtime.PinnedRecvControls := { stop := some stop }
    let body := directRecvWithBody clock controls (some entered) obsRef
    let clientResult ← withPinnedRoute executor 1 body (fun _handle address => do
      withClient address fun client => do
        Gate.wait entered
        fireStop stop
        readToEnd client)
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok (trailing, route) => do
        let mut ok := true
        ok := (← checkPinnedRouteOk s!"{label}: route returns .ok ()" route.outcome) && ok
        ok := (← checkEqBytes s!"{label}: client observes no extra bytes" ByteArray.empty trailing) && ok
        ok := (← checkDirectInnerCancelled label (← obsRef.get)) && ok
        let obs? ← obsRef.get
        match obs? with
        | none => pure ()
        | some obs =>
            ok := (← checkLaneRecords label route.routeTid token 0 (lanesToRecords obs.lanes)) && ok
        ok := (← runRecvWithDataPart
          "pinned-await-stop-cancel-close-race stop control") && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

def runRow2Deadline : IO Bool := do
  let label := "pinned-await-stop-cancel-close-race deadline"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let hc ← LeanIn.Runtime.HarnessClock.new
    let baseClock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let arms ← ArmCounter.new
    let clock := recordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
    let controls : LeanIn.Runtime.PinnedRecvControls := { deadline := some bound }
    let obsRef ← IO.mkRef (none : Option
      (DirectObs (Except LeanIn.Net.Error (Option (Option ByteArray)))))
    let body := directRecvWithBody clock controls none obsRef
    let clientResult ← withPinnedRoute executor 1 body (fun _handle address => do
      withClient address fun client => do
        arms.waitAbove 0
        let _ ← LeanIn.Runtime.HarnessClock.advance hc
        readToEnd client)
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok (trailing, route) => do
        let mut ok := true
        ok := (← checkPinnedRouteOk s!"{label}: route returns .ok ()" route.outcome) && ok
        ok := (← checkEqBytes s!"{label}: client observes no extra bytes" ByteArray.empty trailing) && ok
        ok := (← checkDirectDeadlineNone label (← obsRef.get)) && ok
        let obs? ← obsRef.get
        match obs? with
        | none => pure ()
        | some obs =>
            ok := (← checkLaneRecords label route.routeTid token 0 (lanesToRecords obs.lanes)) && ok
        ok := (← runRecvWithDataPart
          "pinned-await-stop-cancel-close-race deadline control") && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

structure PendingReadObs where
  outcome? : Option (Except LeanIn.Net.Error (Option ByteArray)) := none
  count : Nat := 0
  lanes : Array LaneObs := #[]

structure ResumeSlot where
  state : Std.Mutex (Bool × Option (LeanIn.Runtime.PinnedConn.LeafResult Unit → IO Unit))

def ResumeSlot.new : IO ResumeSlot := do
  let state ← Std.Mutex.new (false, none)
  pure { state := state }

def ResumeSlot.register (slot : ResumeSlot)
    (resume : LeanIn.Runtime.PinnedConn.LeafResult Unit → IO Unit) : IO Unit := do
  let done ← slot.state.atomically do
    let (done, _resume?) ← get
    if !done then
      set ((false, some resume) :
        Bool × Option (LeanIn.Runtime.PinnedConn.LeafResult Unit → IO Unit))
    pure done
  if done then resume (.value ())

def ResumeSlot.complete (slot : ResumeSlot) : IO Unit := do
  let resume? ← slot.state.atomically do
    let (_done, resume?) ← get
    set ((true, none) :
      Bool × Option (LeanIn.Runtime.PinnedConn.LeafResult Unit → IO Unit))
    pure resume?
  match resume? with
  | some resume => resume (.value ())
  | none => pure ()

def recordPendingRead (obsRef : IO.Ref PendingReadObs)
    (beforeTid afterTid : Nat)
    (beforeLane afterLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat))
    (result : Except LeanIn.Net.Error (Option ByteArray)) : IO Unit :=
  obsRef.modify fun obs =>
    { obs with outcome? := some result, count := obs.count + 1,
               lanes := obs.lanes.push
                 { label := "recvAsync", beforeTid := beforeTid, afterTid := afterTid,
                   beforeLane := beforeLane, afterLane := afterLane } }

/-- Arm a pending owner-lane `PinnedConn.recvAsync` in a direct step, complete the route body
immediately, then close the live connection on the owner lane and park until the read settles.
The pending read records its after-lane from the callback-supplied context. -/
def directRecvAsyncCloseBody (slot : ResumeSlot) (obsRef : IO.Ref PendingReadObs) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  let routeVal ← (LeanIn.Runtime.PinnedConn.route pc).run (fun pc' =>
    ⟨fun k ctx => do
      let beforeTid ← tidNow
      let beforeLane := ctx.currentOwnerLane?
      let token ← LeanIn.Task.Cancel.new
      let push := ownerPush pc'
      let opCtx := (LeanIn.Runtime.PinnedConn.route pc').opCtx token push
      (LeanIn.Runtime.PinnedConn.recvAsync pc' recvSize).step
        (fun r (ctx' : LeanIn.Task.Ctx) => do
          let afterTid ← tidNow
          let afterLane := ctx'.currentOwnerLane?
          recordPendingRead obsRef beforeTid afterTid beforeLane afterLane r
          slot.complete)
        opCtx
      k (.ok ()) ctx⟩)
  match routeVal with
  | .ok () => pure ()
  | .error error => throw error
  LeanIn.Runtime.PinnedConn.close pc
  match ← LeanIn.Runtime.PinnedConn.awaitLeaf (α := Unit) pc
      (fun resume => slot.register resume) with
  | .value () => pure ()
  | .error error => throw error
  | .abort error => throw error

/-- Run one direct owner-lane pending `PinnedConn.recvAsync` control whose route body completes
from the read continuation, recording the after-lane and continuing the route body with the
callback-supplied context. -/
def directRecvAsyncReadBody (entered : Gate) (obsRef : IO.Ref PendingReadObs) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  let routeVal ← (LeanIn.Runtime.PinnedConn.route pc).run (fun pc' =>
    ⟨fun k ctx => do
      let beforeTid ← tidNow
      let beforeLane := ctx.currentOwnerLane?
      let token ← LeanIn.Task.Cancel.new
      let push := ownerPush pc'
      let opCtx := (LeanIn.Runtime.PinnedConn.route pc').opCtx token push
      (LeanIn.Runtime.PinnedConn.recvAsync pc' recvSize).step
        (fun r (ctx' : LeanIn.Task.Ctx) => do
          let afterTid ← tidNow
          let afterLane := ctx'.currentOwnerLane?
          recordPendingRead obsRef beforeTid afterTid beforeLane afterLane r
          k (.ok ()) ctx')
        opCtx
      entered.release
      pure ()⟩)
  match routeVal with
  | .ok () => pure ()
  | .error error => throw error

def checkPendingReadClosed (label : String) (route : PinnedRouteResult)
    (token : LeanIn.Sched.Executor.OwnerToken) (obs : PendingReadObs) : IO Bool := do
  let mut ok := true
  match obs.outcome? with
  | none => do
      reportFailure s!"{label}: pending recvAsync yields .error (.io detail) once"
        "no recvAsync outcome was recorded"
      ok := false
  | some result => do
      ok := (← checkNetIoNonEmpty
        s!"{label}: pending recvAsync yields .error (.io detail)" result) && ok
      ok := (← checkTrue s!"{label}: pending recvAsync never yields .error .closed"
        (!isNetClosed result)) && ok
      ok := (← checkEqNat s!"{label}: pending recvAsync settles exactly once"
        1 obs.count) && ok
      ok := (← checkLaneRecords label route.routeTid token 0
        (lanesToRecords obs.lanes)) && ok
  pure ok

def checkPendingReadControl (label : String) (route : PinnedRouteResult)
    (token : LeanIn.Sched.Executor.OwnerToken) (expected : ByteArray)
    (obs : PendingReadObs) : IO Bool := do
  let mut ok := true
  match obs.outcome? with
  | none => do
      reportFailure s!"{label}: recvAsync control returns the sent byte"
        "no recvAsync outcome was recorded"
      ok := false
  | some result => do
      match result with
      | .ok (some bytes) =>
          ok := (← checkEqBytes s!"{label}: recvAsync control returns the sent byte"
            expected bytes) && ok
      | other => do
          let detail :=
            match other with
            | .ok none => ".ok none"
            | .ok (some bytes) => s!".ok (some {describeBytes bytes})"
            | .error error => s!".error ({describeNetError error})"
          reportFailure s!"{label}: recvAsync control returns the sent byte"
            s!"observed {detail}"
          ok := false
      ok := (← checkTrue s!"{label}: recvAsync control never yields .error .closed"
        (!isNetClosed result)) && ok
      ok := (← checkEqNat s!"{label}: recvAsync control settles exactly once"
        1 obs.count) && ok
      ok := (← checkLaneRecords label route.routeTid token 0
        (lanesToRecords obs.lanes)) && ok
  pure ok

def readControlByte : ByteArray := "r".toUTF8

def runRow2ExplicitCloseReadControl : IO Bool := do
  let label := "pinned-await-stop-cancel-close-race explicit-close-read control"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let entered ← Gate.new
    let obsRef ← IO.mkRef ({} : PendingReadObs)
    let body := directRecvAsyncReadBody entered obsRef
    let clientResult ← withPinnedRoute executor 1 body (fun _handle address => do
      withClient address fun client => do
        Gate.wait entered
        clientSend client readControlByte
        readToEnd client)
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok (trailing, route) => do
        let mut ok := true
        ok := (← checkPinnedRouteOk s!"{label}: control read route returns .ok ()"
          route.outcome) && ok
        ok := (← checkEqBytes
          s!"{label}: control client observes connection close with no extra bytes"
          ByteArray.empty trailing) && ok
        ok := (← checkPendingReadControl label route token readControlByte
          (← obsRef.get)) && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: control completed without a setup or client failure"
      (describeError error)
    pure false

def runRow2ExplicitCloseRead : IO Bool := do
  let label := "pinned-await-stop-cancel-close-race explicit-close-read"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let slot ← ResumeSlot.new
    let obsRef ← IO.mkRef ({} : PendingReadObs)
    let body := directRecvAsyncCloseBody slot obsRef
    let clientResult ← withPinnedRoute executor 1 body (fun _handle address => do
      withClient address fun client => do
        readToEnd client)
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok (trailing, route) => do
        let mut ok := true
        ok := (← checkPinnedRouteOk s!"{label}: route returns .ok ()" route.outcome) && ok
        ok := (← checkEqBytes s!"{label}: client observes connection close with no extra bytes"
          ByteArray.empty trailing) && ok
        ok := (← checkPendingReadClosed label route token (← obsRef.get)) && ok
        ok := (← runRow2ExplicitCloseReadControl) && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure"
      (describeError error)
    pure false

def runRow2OwnerClose : IO Bool := do
  let label := "pinned-await-stop-cancel-close-race owner-close"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let entered ← Gate.new
    let resultGate ← Gate.new
    let obsRef ← IO.mkRef ({} : DirectCancelObs)
    let body := directRecvAsyncStopBody entered resultGate obsRef
    let clientResult ← withPinnedRoute executor 1 body (fun handle address => do
      withClient address fun client => do
        Gate.wait entered
        handle.executor.stop
        Gate.wait resultGate
        readToEnd client)
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok (trailing, route) => do
        let mut ok := true
        let obs ← obsRef.get
        ok := (← checkEq s!"{label}: pending recvAsync yields .error .closed"
          ".error .closed" obs.outcomeClass) && ok
        ok := (← checkEqNat s!"{label}: pending recvAsync settles exactly once" 1 obs.count) && ok
        ok := (← checkEqBytes s!"{label}: client observes connection close with no extra bytes"
          ByteArray.empty trailing) && ok
        ok := (← checkLaneRecords label route.routeTid token 0 (lanesToRecords obs.lanes)) && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

def checkCancelObs (label : String) (routeTid? : Option Nat)
    (token : LeanIn.Sched.Executor.OwnerToken) (obs : DirectCancelObs) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: operation-context cancellation yields .error .cancelled"
    ".error .cancelled" obs.outcomeClass) && ok
  ok := (← checkEqNat s!"{label}: cancellation settles exactly once" 1 obs.count) && ok
  ok := (← checkLaneRecords label routeTid? token 0 (lanesToRecords obs.lanes)) && ok
  pure ok

def runRow2CancelRecvAsync : IO Bool := do
  let label := "pinned-await-stop-cancel-close-race cancel recvAsync"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let opToken ← LeanIn.Task.Cancel.new
    let cancelCell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
    let entered ← Gate.new
    let obsRef ← IO.mkRef ({} : DirectCancelObs)
    let body := directCancelBody 0 ByteArray.empty #[] opToken entered obsRef
    let clientResult ← withPinnedRoute executor 1 body (fun _handle address => do
      withClient address fun client => do
        Gate.wait entered
        let task := LeanIn.Task.Task.mk cancelCell opToken
        LeanIn.Task.Task.cancel task (LeanIn.Runtime.sharedPush executor) ()
        readToEnd client)
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok (trailing, route) => do
        let mut ok := true
        ok := (← checkPinnedRouteOk s!"{label}: route returns .ok ()" route.outcome) && ok
        ok := (← checkEqBytes s!"{label}: client observes no extra bytes" ByteArray.empty trailing) && ok
        ok := (← checkCancelObs label route.routeTid token (← obsRef.get)) && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

def runRow2CancelSend (label : String) (opKind : Nat)
    (payload : ByteArray) (chunks : Array ByteArray) : IO Bool := do
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let opToken ← LeanIn.Task.Cancel.new
    let cancelCell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
    let entered ← Gate.new
    let obsRef ← IO.mkRef ({} : DirectCancelObs)
    let body := directCancelBody opKind payload chunks opToken entered obsRef
    let clientResult ← withPinnedRoute executor 1 body (fun _handle address => do
      let client ← connectClient address
      Gate.wait entered
      let task := LeanIn.Task.Task.mk cancelCell opToken
      LeanIn.Task.Task.cancel task (LeanIn.Runtime.sharedPush executor) ()
      try clientShutdown client catch _error => pure ())
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok (_, route) => do
        let mut ok := true
        ok := (← checkPinnedRouteOk s!"{label}: route returns .ok ()" route.outcome) && ok
        ok := (← checkCancelObs label route.routeTid token (← obsRef.get)) && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

def runRow2CloseSend : IO Bool := do
  let label := "pinned-await-stop-cancel-close-race explicit-close-send"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let obsRef ← IO.mkRef (none : Option SendAfterCloseObs)
    let body := row2CloseSendBody obsRef
    let clientResult ← withPinnedRoute executor 1 body (fun _handle address => do
      withClient address fun client => do
        readToEnd client)
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok (trailing, route) => do
        let mut ok := true
        ok := (← checkPinnedRouteOk s!"{label}: route returns .ok ()" route.outcome) && ok
        ok := (← checkEqBytes s!"{label}: client observes connection close with no extra bytes"
          ByteArray.empty trailing) && ok
        match ← obsRef.get with
        | none => do
            reportFailure s!"{label}: awaited send results were recorded"
              "no observation was recorded"
            ok := false
        | some obs => do
            ok := (← checkNetIoNonEmpty
              s!"{label}: sendAsync after explicit close yields .error (.io detail)"
              obs.sendAsyncResult) && ok
            ok := (← checkNetIoNonEmpty
              s!"{label}: sendAllAsync after explicit close yields .error (.io detail)"
              obs.sendAllAsyncResult) && ok
            ok := (← checkLaneRecords label route.routeTid token 0
              (lanesToRecords obs.lanes)) && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

/-! ## Row 3 — caller-owned serve: refusals, owner lane, non-blocking launch and stop drain -/

partial def recvLineBytes (pc : LeanIn.Runtime.PinnedConn) (acc : ByteArray) :
    LeanIn.Runtime.Pinned ByteArray := do
  let text := String.fromUTF8! acc
  if (text.splitOn "\n").length > 1 then
    return acc
  else
    match ← LeanIn.Runtime.PinnedConn.recv pc 4096 with
    | some bytes =>
        if bytes.isEmpty then return acc
        else recvLineBytes pc (acc ++ bytes)
    | none => return acc

def row3OneRequest : ByteArray := "pinned-raw-one-request\n".toUTF8
def row3TwoRequest : ByteArray := "pinned-raw-two-request\n".toUTF8

structure Count2BodyRec where
  index : Nat
  entryTid : Nat
  entryLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  afterGateTid : Nat
  afterGateLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  afterRecvTid : Nat
  afterRecvLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  afterSendTid : Nat
  afterSendLane : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  received : ByteArray
  sent : ByteArray
deriving Inhabited

def row3Count2Body (counter : IO.Ref Nat)
    (records : IO.Ref (Array Count2BodyRec))
    (resumeSlot : Std.Mutex (Option (LeanIn.Runtime.PinnedConn.LeafResult Unit → IO Unit)))
    (firstParked secondEntered : Gate) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  let index ← pinnedIO (counter.modifyGet fun n => (n + 1, n + 1))
  let entryTid ← pinnedIO tidNow
  let entryLane ← pinnedLane
  if index == 1 then
    let _parkResult ← LeanIn.Runtime.PinnedConn.awaitLeaf (α := Unit) pc (fun resume => do
      resumeSlot.atomically do set (some resume)
      firstParked.release)
    let afterGateTid ← pinnedIO tidNow
    let afterGateLane ← pinnedLane
    let req ← recvLineBytes pc ByteArray.empty
    let afterRecvTid ← pinnedIO tidNow
    let afterRecvLane ← pinnedLane
    LeanIn.Runtime.PinnedConn.send pc req
    let afterSendTid ← pinnedIO tidNow
    let afterSendLane ← pinnedLane
    pinnedIO (records.modify fun xs => xs.push
      { index := index, entryTid := entryTid, entryLane := entryLane,
        afterGateTid := afterGateTid, afterGateLane := afterGateLane,
        afterRecvTid := afterRecvTid, afterRecvLane := afterRecvLane,
        afterSendTid := afterSendTid, afterSendLane := afterSendLane,
        received := req, sent := req })
  else if index == 2 then
    pinnedIO (secondEntered.release)
    let req ← recvLineBytes pc ByteArray.empty
    let afterRecvTid ← pinnedIO tidNow
    let afterRecvLane ← pinnedLane
    LeanIn.Runtime.PinnedConn.send pc req
    let afterSendTid ← pinnedIO tidNow
    let afterSendLane ← pinnedLane
    pinnedIO (records.modify fun xs => xs.push
      { index := index, entryTid := entryTid, entryLane := entryLane,
        afterGateTid := entryTid, afterGateLane := entryLane,
        afterRecvTid := afterRecvTid, afterRecvLane := afterRecvLane,
        afterSendTid := afterSendTid, afterSendLane := afterSendLane,
        received := req, sent := req })
  else
    pinnedIO (records.modify fun xs => xs.push
      { index := index, entryTid := entryTid, entryLane := entryLane,
        afterGateTid := entryTid, afterGateLane := entryLane,
        afterRecvTid := entryTid, afterRecvLane := entryLane,
        afterSendTid := entryTid, afterSendLane := entryLane,
        received := ByteArray.empty, sent := ByteArray.empty })

def checkCount2Body (label : String) (routeTid? : Option Nat)
    (token : LeanIn.Sched.Executor.OwnerToken) (rec : Count2BodyRec) : IO Bool := do
  let mut ok := true
  let laneAt (stepName : String) (tid : Nat)
      (lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)) : IO Bool :=
    match routeTid? with
    | none => do
        reportFailure s!"{label}: body {rec.index} {stepName} TID equals the route-call TID"
          "no route-call TID was recorded"
        pure false
    | some routeTid =>
        let condition := tid == routeTid && laneMatches token lane? 0
        if condition then do
          reportPass s!"{label}: body {rec.index} {stepName} TID and owner lane equal the accepting route-call lane"
          pure true
        else do
          reportFailure
            s!"{label}: body {rec.index} {stepName} TID and owner lane equal the accepting route-call lane"
            s!"routeTid={routeTid}, tid={tid}, lane={describeLane lane?}"
          pure false
  ok := (← laneAt "entry" rec.entryTid rec.entryLane) && ok
  ok := (← laneAt "after gate" rec.afterGateTid rec.afterGateLane) && ok
  ok := (← laneAt "after recv" rec.afterRecvTid rec.afterRecvLane) && ok
  ok := (← laneAt "after send" rec.afterSendTid rec.afterSendLane) && ok
  let expected := if rec.index == 1 then row3OneRequest else row3TwoRequest
  ok := (← checkEqBytes s!"{label}: body {rec.index} receives the client's scripted bytes without loss"
    expected rec.received) && ok
  ok := (← checkEqBytes s!"{label}: body {rec.index} sends the exact echo bytes"
    expected rec.sent) && ok
  pure ok

def runRow3Count2 : IO Bool := do
  let label := "serve-pinned-owner-lane-stop-drain count2"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let token := LeanIn.Sched.Executor.ownerToken executor
    let counter ← IO.mkRef (0 : Nat)
    let records ← IO.mkRef (#[] : Array Count2BodyRec)
    let resumeSlot ← Std.Mutex.new
      (none : Option (LeanIn.Runtime.PinnedConn.LeafResult Unit → IO Unit))
    let firstParked ← Gate.new
    let secondEntered ← Gate.new
    let body := row3Count2Body counter records resumeSlot firstParked secondEntered
    let clientResult ← withPinnedRoute executor 2 body (fun handle address => do
      withClient address fun client1 => do
        clientSend client1 row3OneRequest
        Gate.wait firstParked
        let client2 ← connectClient address
        try
          clientSend client2 row3TwoRequest
          Gate.wait secondEntered
          let got2 ← readAtLeast client2 row3TwoRequest.size
          let routeDoneBeforeRelease ← handle.routeDoneRef.get
          match ← resumeSlot.atomically do pure (← get) with
          | some resume => resume (.value ())
          | none => throw (IO.userError "body 1 stored no awaitLeaf resume callback")
          let got1 ← readAtLeast client1 row3OneRequest.size
          let trailing1 ← readToEnd client1
          let trailing2 ← readToEnd client2
          pure (got2, trailing2, got1, trailing1, routeDoneBeforeRelease)
        finally
          try clientShutdown client2 catch _error => pure ())
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok ((got2, trailing2, got1, trailing1, routeDoneBeforeRelease), route) => do
        let mut ok := true
        ok := (← checkPinnedRouteOk s!"{label}: route returns .ok () after both connections close"
          route.outcome) && ok
        ok := (← checkEqNat s!"{label}: announce was called once" 1 route.announceCount) && ok
        ok := (← checkEqBytes s!"{label}: second client receives the echoed request bytes"
          row3TwoRequest got2) && ok
        ok := (← checkEqBytes s!"{label}: second client observes no trailing bytes"
          ByteArray.empty trailing2) && ok
        ok := (← checkEqBytes s!"{label}: first client receives the echoed request bytes after release"
          row3OneRequest got1) && ok
        ok := (← checkEqBytes s!"{label}: first client observes no trailing bytes"
          ByteArray.empty trailing1) && ok
        ok := (← checkTrue
          s!"{label}: the route is still in flight after the second connection completes while the first body is parked"
          (!routeDoneBeforeRelease)) && ok
        let recs ← records.get
        ok := (← checkEqNat s!"{label}: both connections ran one body each" 2 recs.size) && ok
        match recs.find? (fun r => r.index == 1), recs.find? (fun r => r.index == 2) with
        | some first, some second => do
            ok := (← checkCount2Body label route.routeTid token first) && ok
            ok := (← checkCount2Body label route.routeTid token second) && ok
        | _, _ => do
            reportFailure s!"{label}: records for both body indexes were found"
              "one or both body index records are missing"
            ok := false
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

def checkPinnedNonOwner (label : String)
    (outcome : Except LeanIn.Runtime.PinnedServeFailure Unit)
    (announceCount bodyRuns : Nat) : IO Bool := do
  let mut ok := true
  match outcome with
  | .error (.refused .nonOwner) => do
      reportPass s!"{label}: returns .error (.refused .nonOwner)"
  | .error (.refused refusal) => do
      reportFailure s!"{label}: returns .error (.refused .nonOwner)"
        s!"observed .error (.refused {reprStr refusal})"
      ok := false
  | .error (.failed cause) => do
      reportFailure s!"{label}: returns .error (.refused .nonOwner)"
        s!"observed .error (.failed ({describeError cause}))"
      ok := false
  | .ok () => do
      reportFailure s!"{label}: returns .error (.refused .nonOwner)" "observed .ok ()"
      ok := false
  ok := (← checkEqNat s!"{label}: announce was never called" 0 announceCount) && ok
  ok := (← checkEqNat s!"{label}: no body was launched" 0 bodyRuns) && ok
  pure ok

def runRow3Refusal : IO Bool := do
  let label := "serve-pinned-owner-lane-stop-drain refusal"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let hooks ← LeanIn.Runtime.Hooks.new
    -- Unbound loop: an absent owner is refused as nonOwner with no announce or body.
    let unbound ← LeanIn.Runtime.Io.CarrierLoop.newUnbound
    let ownerBefore? ← unbound.ownerTid?
    let unboundAnnounce ← IO.mkRef (0 : Nat)
    let unboundBodies ← IO.mkRef (0 : Nat)
    let unboundBody : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun _ => do
      pinnedIO (unboundBodies.modify fun n => n + 1)
    let unboundOutcome ← LeanIn.Runtime.servePinned unbound executor hooks
      (LeanIn.Runtime.loopback 0) (some 0)
      (fun _ _ => unboundAnnounce.modify fun n => n + 1)
      unboundBody
    unbound.bindOwner
    try unbound.shutdownAndFree catch _error => pure ()
    let mut ok := true
    ok := (← checkEq s!"{label}: unbound loop owner is absent" (none : Option Nat)
      ownerBefore?) && ok
    ok := (← checkPinnedNonOwner s!"{label}: unbound loop call" unboundOutcome
      (← unboundAnnounce.get) (← unboundBodies.get)) && ok
    -- Another thread's loop: a non-owner caller is refused as nonOwner with no announce or body.
    let loopCell ← Std.Mutex.new (none : Option LeanIn.Runtime.Io.CarrierLoop)
    let helperReady ← Gate.new
    let helperDone ← Gate.new
    let helperFailure ← Std.Mutex.new (none : Option String)
    let helper ← IO.asTask (do
        try
          LeanIn.Runtime.withCarrierLoop fun lp => do
            loopCell.atomically do set (some lp)
            helperReady.release
            helperDone.wait
        catch error =>
          helperFailure.atomically do set (some (describeError error))) _root_.Task.Priority.dedicated
    Gate.wait helperReady
    let some helperLoop ← loopCell.atomically do pure (← get)
      | throw (IO.userError "the helper thread did not publish its carrier loop")
    let nonOwnerAnnounce ← IO.mkRef (0 : Nat)
    let nonOwnerBodies ← IO.mkRef (0 : Nat)
    let nonOwnerBody : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun _ => do
      pinnedIO (nonOwnerBodies.modify fun n => n + 1)
    let nonOwnerOutcome ← LeanIn.Runtime.servePinned helperLoop executor hooks
      (LeanIn.Runtime.loopback 0) (some 0)
      (fun _ _ => nonOwnerAnnounce.modify fun n => n + 1)
      nonOwnerBody
    helperDone.release
    let helperResult ← IO.wait helper
    match helperResult with
    | .error error => throw error
    | .ok () => pure ()
    ok := (← checkEq s!"{label}: helper carrier-loop thread completed without error"
      (none : Option String) (← helperFailure.atomically do pure (← get))) && ok
    ok := (← checkPinnedNonOwner s!"{label}: another thread's loop call" nonOwnerOutcome
      (← nonOwnerAnnounce.get) (← nonOwnerBodies.get)) && ok
    try executor.stop catch _error => pure ()
    try LeanIn.Runtime.Io.stop catch _error => pure ()
    pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup failure" (describeError error)
    pure false

def row3StopBody (bodyRuns : IO.Ref Nat) (entered : Gate)
    (secondResumeSlot : Std.Mutex
      (Option (LeanIn.Runtime.PinnedConn.LeafResult Unit → IO Unit)))
    (pendingGate : Gate) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  pinnedIO (bodyRuns.modify fun n => n + 1)
  let firstAttempt : LeanIn.Runtime.Pinned
      (Except IO.Error (LeanIn.Runtime.PinnedConn.LeafResult Unit)) := do
    let r ← LeanIn.Runtime.PinnedConn.awaitLeaf (α := Unit) pc (fun _resume => do
      entered.release)
    pure (.ok r)
  let firstRes ← LeanIn.Runtime.Pinned.handle firstAttempt (fun err => pure (.error err))
  let _ ← LeanIn.Runtime.PinnedConn.awaitLeaf (α := Unit) pc (fun resume => do
    secondResumeSlot.atomically do set (some resume)
    pendingGate.release)
  match firstRes with
  | .error error => throw error
  | .ok _ => pure ()

def runRow3StopDrain : IO Bool := do
  let label := "serve-pinned-owner-lane-stop-drain stop-drain"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let bodyRuns ← IO.mkRef (0 : Nat)
    let entered ← Gate.new
    let secondResumeSlot ← Std.Mutex.new
      (none : Option (LeanIn.Runtime.PinnedConn.LeafResult Unit → IO Unit))
    let pendingGate ← Gate.new
    let body := row3StopBody bodyRuns entered secondResumeSlot pendingGate
    let clientResult ← withPinnedRoute executor 1 body (fun handle address => do
      withClient address fun client => do
        Gate.wait entered
        handle.executor.stop
        Gate.wait pendingGate
        let routeDoneBeforeRelease ← handle.routeDoneRef.get
        match ← secondResumeSlot.atomically do pure (← get) with
        | some resume =>
            handle.executor.pushPinnedOwnerRaw 0
              (LeanIn.Task.Item.ofAction (resume (.value ())))
        | none =>
            throw (IO.userError "the stopped body stored no second awaitLeaf resume callback")
        let trailing ← readToEnd client
        pure (trailing, routeDoneBeforeRelease))
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok ((trailing, routeDoneBeforeRelease), route) => do
        let mut ok := true
        ok := (← checkTrue
          s!"{label}: the route stays in flight after executor stop until the parked gate is released"
          (!routeDoneBeforeRelease)) && ok
        ok := (← checkPinnedRouteFailedClosed
          s!"{label}: route returns .error (.failed) with the typed closed-await settlement detail"
          route.outcome) && ok
        ok := (← checkEqBytes s!"{label}: client observes connection close with no extra bytes"
          ByteArray.empty trailing) && ok
        ok := (← checkEqNat s!"{label}: one accepted body ran" 1 (← bodyRuns.get)) && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

def row3ControlBody : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
  let req ← recvLineBytes pc ByteArray.empty
  LeanIn.Runtime.PinnedConn.send pc req

def runRow3Control : IO Bool := do
  let label := "serve-pinned-owner-lane-stop-drain control"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let clientResult ← withPinnedRoute executor 1 row3ControlBody (fun _handle address => do
      withClient address fun client => do
        clientSend client row3OneRequest
        let got ← readAtLeast client row3OneRequest.size
        let trailing ← readToEnd client
        pure (got, trailing))
    match clientResult with
    | .error error => do
        reportFailure s!"{label}: setup and client complete" (describeError error)
        pure false
    | .ok ((got, trailing), route) => do
        let mut ok := true
        ok := (← checkPinnedRouteOk s!"{label}: control run without stop returns .ok ()"
          route.outcome) && ok
        ok := (← checkEqNat s!"{label}: announce was called once" 1 route.announceCount) && ok
        ok := (← checkEqBytes s!"{label}: scripted echo bytes are delivered without loss"
          row3OneRequest got) && ok
        ok := (← checkEqBytes s!"{label}: client observes no trailing bytes"
          ByteArray.empty trailing) && ok
        pure ok
  catch error => do
    reportFailure s!"{label}: row completed without a setup or client failure" (describeError error)
    pure false

end H2PinnedRawOpContract

open H2PinnedRawOpContract

def main : IO UInt32 := do
  let sendOk ← runRow1Send
  let asyncOk ← runRow1RecvAsync
  let withOk ← runRow1RecvWith
  let questionOk ← runRow1RecvQuestion
  let plainOk ← runRow1RecvPlain
  let stopOk ← runRow2Stop
  let deadlineOk ← runRow2Deadline
  let ownerCloseOk ← runRow2OwnerClose
  let explicitCloseReadOk ← runRow2ExplicitCloseRead
  let cancelRecvOk ← runRow2CancelRecvAsync
  let cancelSendOk ← runRow2CancelSend
    "pinned-await-stop-cancel-close-race cancel sendAsync" 1 largeSendPayload #[]
  let cancelSendAllOk ← runRow2CancelSend
    "pinned-await-stop-cancel-close-race cancel sendAllAsync" 2 ByteArray.empty largeSendChunks
  let closeSendOk ← runRow2CloseSend
  let refusalOk ← runRow3Refusal
  let count2Ok ← runRow3Count2
  let stopDrainOk ← runRow3StopDrain
  let controlOk ← runRow3Control
  if sendOk && asyncOk && withOk && questionOk && plainOk
      && stopOk && deadlineOk && ownerCloseOk && explicitCloseReadOk && cancelRecvOk
      && cancelSendOk && cancelSendAllOk && closeSendOk && refusalOk && count2Ok && stopDrainOk
      && controlOk then do
    IO.println "H2 pinned raw-op contract: all assertions passed"
    pure 0
  else do
    IO.println "H2 pinned raw-op contract: at least one assertion failed"
    pure 1

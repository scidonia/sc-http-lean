/-
  H1 fast-path adoption check: the public P252 pinned-lane entry for client
  streaming, the worker and owner-lane observations, and their typed refusals.

  Actor: an unpinned runtime caller — a Task.Async caller on worker 0, a caller
  driven by `Runtime.runFresh` on worker 0 with a worker-1 carrier, a genuine
  `Runtime.Shared` handler served by the public `Runtime.serveShared` route, a
  direct `Task.Async.step` caller with public contexts, and a non-pinned
  compiled `async def` probe through `Runtime.run`.

  Boundary: the public `Runtime.Pinned.start`/`startOn`/`startShared`/
  `startOnShared`, `PinnedEntry.await`/`awaitShared`/`cancelShared` and the
  typed `PinnedEntryRefusal`/`PinnedEntrySettlement`/`PinnedEntryCancel`
  vocabularies; `Task.Async.currentOwnerLane?`/`worker?` and the public `Ctx`
  accessors; public `Runtime.connectPinned` + `PinnedConn.stream` over a
  check-owned loopback peer; `Executor.ownerToken`/`OwnerToken.same`/`metrics`
  and `IO.getTID`.

  Every peer is check-owned and in-process on `127.0.0.1` at an ephemeral port;
  ordering is through one-shot in-process events/join cells and a fake harness
  clock supplies time. No external process, fixture, public network, live-clock
  sleep, elapsed-time assertion or model is used.

  Run from the package directory:
    lake build http-server-leanin-h1-fastpath-adoption-contract &&
    lake exe http-server-leanin-h1-fastpath-adoption-contract
-/
import HttpServerLeanin
import LeanIn.Async
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Async.TCP
import Std.Sync.Mutex

namespace H1FastPathAdoptionContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

def checkEqNat (label : String) (expected actual : Nat) : IO Bool :=
  checkThat label s!"expected {expected}, got {actual}" (expected == actual)

def checkEqString (label : String) (expected actual : String) : IO Bool :=
  checkThat label s!"expected {reprStr expected}, got {reprStr actual}" (expected == actual)

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def describePieces (pieces : Array ByteArray) : String :=
  if pieces.isEmpty then "[]"
  else "[" ++ String.intercalate ", " (pieces.toList.map describeBytes) ++ "]"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  checkThat label s!"expected {describeBytes expected}, got {describeBytes actual}"
    (expected == actual)

def errorText (error : IO.Error) : String :=
  match error with
  | .userError message => message
  | other => toString other

def optText {α : Type} (render : α → String) : Option α → String
  | some value => render value
  | none => "none"

def optStringText (value : Option String) : String := value.getD "none"

def optNatText (value : Option Nat) : String := optText toString value

/-! ## One-shot in-process events and cells -/

structure Event where
  state : Std.Mutex Bool
  cv    : Std.Condvar

def Event.new : IO Event := do
  return { state := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

def Event.signal (ev : Event) : IO Unit := do
  ev.state.atomically do
    set true
    ev.cv.notifyAll

def Event.wait (ev : Event) : IO Unit :=
  ev.state.atomicallyOnce ev.cv (pred := do return (← get)) (k := pure ())

structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv    : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new (none : Option (Except IO.Error Std.Net.SocketAddress))
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))

/-! ## Runtime observation helpers -/

def tidNow : IO Nat := do
  return (← IO.getTID).toNat

def portOf (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

def metricTids {cap : Nat} (e : LeanIn.Runtime.Executor cap) : IO (List Nat) := do
  match ← LeanIn.Sched.Executor.metrics e with
  | some counters => pure (counters.map (fun counter => counter.tid.toNat))
  | none => pure []

def listAt? {α : Type} : List α → Nat → Option α
  | [], _ => none
  | value :: _, 0 => some value
  | _ :: rest, n + 1 => listAt? rest n

def metricTidAt (tids : List Nat) (worker : Nat) : Option Nat :=
  listAt? tids worker

def workerPosition (tids : List Nat) (tid : Nat) : Option Nat :=
  let rec go (index : Nat) : List Nat → Option Nat
    | [] => none
    | candidate :: rest =>
        if candidate == tid then some index else go (index + 1) rest
  go 0 tids

def laneWorker? : Option (LeanIn.Sched.Executor.OwnerToken × Nat) → Option Nat
  | some (_, worker) => some worker
  | none => none

def laneMatches (token : LeanIn.Sched.Executor.OwnerToken)
    (lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)) (worker : Nat) : Bool :=
  match lane? with
  | some (observed, observedWorker) =>
      LeanIn.Sched.Executor.OwnerToken.same observed token && observedWorker == worker
  | none => false

def laneSame (token : LeanIn.Sched.Executor.OwnerToken)
    (left right : Option (LeanIn.Sched.Executor.OwnerToken × Nat)) : Bool :=
  match left, right with
  | none, none => true
  | some (leftToken, leftWorker), some (rightToken, rightWorker) =>
      LeanIn.Sched.Executor.OwnerToken.same leftToken token &&
        LeanIn.Sched.Executor.OwnerToken.same rightToken token &&
        leftWorker == rightWorker
  | _, _ => false

def pinnedIO {α : Type} (act : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared (LeanIn.Runtime.Shared.ofEAsync
    (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)))

def pinnedLane? : LeanIn.Runtime.Pinned (Option (LeanIn.Sched.Executor.OwnerToken × Nat)) :=
  LeanIn.Runtime.Pinned.awaitShared (LeanIn.Runtime.Shared.ofEAsync
    (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.currentOwnerLane?))

def pinnedWorker? : LeanIn.Runtime.Pinned (Option Nat) :=
  LeanIn.Runtime.Pinned.awaitShared (LeanIn.Runtime.Shared.ofEAsync
    (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.worker?))

def sharedIO {α : Type} (act : IO α) : LeanIn.Runtime.Shared (Except IO.Error α) :=
  LeanIn.Runtime.Shared.ofEAsync (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act))

def sharedIOOr {α : Type} (act : IO α) (fallback : α) : LeanIn.Runtime.Shared α := do
  let result ← sharedIO act
  match result with
  | .ok value => pure value
  | .error _ => pure fallback

def eio {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

def refusalName : LeanIn.Runtime.PinnedEntryRefusal → String
  | .noIdentity => "noIdentity"
  | .wrongExecutor => "wrongExecutor"
  | .unregisteredThread => "unregisteredThread"
  | .stoppedLane => "stoppedLane"

def cancelName : LeanIn.Runtime.PinnedEntryCancel → String
  | .requested => "requested"
  | .alreadyDone => "alreadyDone"
  | .stopped => "stopped"

def settlementTag {α : Type} : LeanIn.Runtime.PinnedEntrySettlement α → String
  | .completed _ => "completed"
  | .failed _ => "failed"
  | .cancelled _ => "cancelled"
  | .laneStopped => "laneStopped"

def settlementErrorText {α : Type} : LeanIn.Runtime.PinnedEntrySettlement α → Option String
  | .failed error => some (errorText error)
  | .cancelled error => some (errorText error)
  | .completed _ => none
  | .laneStopped => none

def finishCarriers {cap : Nat} (carriers : LeanIn.Runtime.Carriers cap) : IO Unit := do
  try
    LeanIn.Runtime.Carriers.stop carriers
  finally
    LeanIn.Runtime.Carriers.join carriers

/-! ## Pinned client streaming over a check-owned loopback peer -/

def connectFailureText : LeanIn.Runtime.Io.ConnectFailure → String
  | .timedOut => "the pinned connect timed out"
  | .failed message => s!"the pinned connect failed: {message}"
  | .local message => s!"the pinned connect failed locally: {message}"

def liftConnectEAsync {α : Type}
    (action : LeanIn.Task.EAsync LeanIn.Runtime.Io.ConnectFailure α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error failure => .error (.userError (connectFailureText failure))) ctx') ctx⟩

/-- Connect pinned, run the connection body, and return the body's value on `.done`. -/
def connectSegment {α : Type} (e : LeanIn.Runtime.Executor 256)
    (address : Std.Net.SocketAddress)
    (body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned (Except IO.Error α)) :
    LeanIn.Runtime.Pinned α := do
  let exit ← LeanIn.Runtime.Pinned.awaitShared (LeanIn.Runtime.Shared.ofEAsync
    (liftConnectEAsync (LeanIn.Runtime.connectPinned e address 5000 body)))
  match exit with
  | .done value => pure value
  | .lost cause => throw cause

structure StreamExchange where
  assembled       : ByteArray
  responsePieces  : Nat
  writtenPieces   : Array ByteArray
  endedClean      : Bool

structure StreamResult where
  exchange : StreamExchange
  firstTid : Nat
  postTid  : Nat
  lane?    : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  worker?  : Option Nat

/-- Write two ordered request pieces and read the peer's scripted response pieces to clean
end-of-stream. The peer sends the second response piece only after reading the second request
piece, so the client's second write is ordered after the first response is observed. -/
def streamExchangeInner (req1 req2 resp1 _resp2 : ByteArray)
    (pc : LeanIn.Runtime.PinnedConn) :
    LeanIn.Runtime.Pinned (Except IO.Error StreamExchange) := do
  let stream := LeanIn.Runtime.PinnedConn.stream
  let _ ← stream.write pc req1
  let mut assembled := ByteArray.empty
  let mut pieces := 0
  while assembled.size < resp1.size do
    match ← stream.read pc 65536 with
    | none =>
        throw (.userError "the loopback peer ended before the first scripted response arrived")
    | some chunk =>
        if chunk.size > 0 then
          assembled := assembled ++ chunk
          pieces := pieces + 1
  let _ ← stream.write pc req2
  let mut ended := false
  while !ended do
    match ← stream.read pc 65536 with
    | none => ended := true
    | some chunk =>
        if chunk.size > 0 then
          assembled := assembled ++ chunk
          pieces := pieces + 1
  pure (.ok {
    assembled := assembled,
    responsePieces := pieces,
    writtenPieces := #[req1, req2],
    endedClean := ended })

/-- The pinned body for a streaming exchange. It records its firing TIDs and owner-lane/worker
observations on its pinned steps, then dials the check-owned peer and runs the streaming exchange. -/
def streamBody (e : LeanIn.Runtime.Executor 256) (address : Std.Net.SocketAddress)
    (req1 req2 resp1 resp2 : ByteArray) (bodyRuns : Std.Mutex Nat) :
    LeanIn.Runtime.Pinned StreamResult := do
  let firstTid ← pinnedIO tidNow
  let _ ← pinnedIO (bodyRuns.atomically do
    let n ← get
    set (n + 1))
  let lane? ← pinnedLane?
  let worker? ← pinnedWorker?
  let exchange ← connectSegment e address
    (streamExchangeInner req1 req2 resp1 resp2)
  let postTid ← pinnedIO tidNow
  pure {
    exchange := exchange,
    firstTid := firstTid,
    postTid := postTid,
    lane? := lane?,
    worker? := worker? }

/-! ## Check-owned loopback peer on a LeanIn executor and carrier loop -/

inductive PeerScript where
  | stream (requestSize1 requestSize2 : Nat) (response1 response2 : ByteArray)
  | cancel (requestSize1 : Nat)

structure PeerRecord where
  piece1 : ByteArray := ByteArray.empty
  piece2 : ByteArray := ByteArray.empty
  extra  : ByteArray := ByteArray.empty
  error  : Option String := none

structure Peer where
  port     : Nat
  records  : Std.Mutex (List PeerRecord)
  failure  : Std.Mutex (Option String)
  done     : Event
  task     : _root_.Task (Except IO.Error Unit)

def appendPeerRecord (records : Std.Mutex (List PeerRecord)) (record : PeerRecord) :
    IO Unit := do
  records.atomically do
    let current ← (get : Std.AtomicT (List PeerRecord) IO (List PeerRecord))
    set (current ++ [record])

def recvExactConn (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) (n : Nat) :
    LeanIn.Task.EAsync IO.Error (Except String ByteArray) := do
  let mut accumulated := ByteArray.empty
  let mut ended := false
  while accumulated.size < n && !ended do
    match ← LeanIn.Runtime.Conn.recv conn hooks 65536 with
    | none => ended := true
    | some bytes =>
        if bytes.size > 0 then accumulated := accumulated ++ bytes
  if accumulated.size == n then
    pure (.ok accumulated)
  else
    pure (.error
      s!"the peer script expected {n} bytes and received {accumulated.size} before end of stream")

def readToEndConn (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut accumulated := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Runtime.Conn.recv conn hooks 65536 with
    | none => reading := false
    | some bytes =>
        if bytes.size > 0 then accumulated := accumulated ++ bytes
  pure accumulated

partial def runPeerScripts (listener : LeanIn.Runtime.Listener)
    (hooks : LeanIn.Runtime.Hooks) (records : Std.Mutex (List PeerRecord))
    (scripts : List PeerScript) : LeanIn.Task.EAsync IO.Error Unit := do
  match scripts with
  | [] => pure ()
  | script :: rest =>
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      match script with
      | .stream requestSize1 requestSize2 response1 response2 =>
          let piece1 ← recvExactConn conn hooks requestSize1
          match piece1 with
          | .error detail =>
              let _ ← LeanIn.Runtime.Conn.shutdown conn hooks
              let _ ← eio (appendPeerRecord records { error := some detail })
              pure ()
          | .ok bytes1 =>
              let _ ← LeanIn.Runtime.Conn.send conn hooks response1
              let piece2 ← recvExactConn conn hooks requestSize2
              match piece2 with
              | .error detail =>
                  let _ ← LeanIn.Runtime.Conn.shutdown conn hooks
                  let _ ← eio (appendPeerRecord records
                    { piece1 := bytes1, error := some detail })
                  pure ()
              | .ok bytes2 =>
                  let _ ← LeanIn.Runtime.Conn.send conn hooks response2
                  let _ ← LeanIn.Runtime.Conn.shutdown conn hooks
                  let _ ← eio (appendPeerRecord records
                    { piece1 := bytes1, piece2 := bytes2 })
                  pure ()
      | .cancel requestSize1 =>
          let piece1 ← recvExactConn conn hooks requestSize1
          match piece1 with
          | .error detail =>
              let _ ← eio (appendPeerRecord records { error := some detail })
              pure ()
          | .ok bytes1 =>
              let extra ← readToEndConn conn hooks
              let _ ← eio (appendPeerRecord records
                { piece1 := bytes1, extra := extra })
              pure ()
      runPeerScripts listener hooks records rest

def startPeer (scripts : List PeerScript) : IO Peer := do
  let portState ← Std.Mutex.new (none : Option (Except String Nat))
  let portEvent ← Event.new
  let doneEvent ← Event.new
  let records ← Std.Mutex.new ([] : List PeerRecord)
  let failure ← Std.Mutex.new (none : Option String)
  let task ← IO.asTask (do
      try
        LeanIn.Runtime.withCarrierLoop fun peerLoop => do
          let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
          let address ← LeanIn.Runtime.Listener.sockName listener
          let port := portOf address
          portState.atomically do
            set (some (Except.ok port) : Option (Except String Nat))
          Event.signal portEvent
          let hooks ← LeanIn.Runtime.Hooks.new
          let peerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
          try
            let program : LeanIn.Task.EAsync IO.Error Unit :=
              runPeerScripts listener hooks records scripts
            match ← LeanIn.Runtime.runOn peerLoop peerExecutor program with
            | .ok () => pure ()
            | .error error =>
                failure.atomically do
                  let current ← (get : Std.AtomicT (Option String) IO (Option String))
                  if current.isNone then set (some (errorText error))
          finally
            LeanIn.Sched.Executor.stop peerExecutor
            LeanIn.Runtime.Listener.close listener
      catch error =>
        portState.atomically do
          let current ← (get : Std.AtomicT (Option (Except String Nat)) IO
            (Option (Except String Nat)))
          if current.isNone then
            set (some (Except.error (toString error)) : Option (Except String Nat))
        Event.signal portEvent
        failure.atomically do
          let current ← (get : Std.AtomicT (Option String) IO (Option String))
          if current.isNone then set (some (toString error))
        pure ()
      finally
        Event.signal doneEvent) _root_.Task.Priority.dedicated
  Event.wait portEvent
  match ← portState.atomically do
      pure (← (get : Std.AtomicT (Option (Except String Nat)) IO (Option (Except String Nat)))) with
  | some (.ok port) =>
      pure { port := port, records := records, failure := failure,
             done := doneEvent, task := task }
  | some (.error detail) =>
      Event.wait doneEvent
      throw (IO.userError s!"the check-owned peer failed to start: {detail}")
  | none =>
      throw (IO.userError "the check-owned peer published no startup state")

def Peer.wait (peer : Peer) : IO (List PeerRecord × Option String) := do
  peer.done.wait
  let records ← peer.records.atomically do
    pure (← (get : Std.AtomicT (List PeerRecord) IO (List PeerRecord)))
  let failure ← peer.failure.atomically do
    pure (← (get : Std.AtomicT (Option String) IO (Option String)))
  pure (records, failure)

/-! ## Shared byte/request-response relation assertions -/

def checkStreamExchange (label : String) (value : StreamResult)
    (req1 req2 resp1 resp2 : ByteArray) (record? : Option PeerRecord)
    (peerFailure : Option String) : IO Bool := do
  let mut ok := true
  let exchange := value.exchange
  let expectedWritten := #[req1, req2]
  ok := (← checkThat s!"{label}: body wrote the ordered request pieces"
    s!"expected {describePieces expectedWritten}, got {describePieces exchange.writtenPieces}"
    (exchange.writtenPieces == expectedWritten)) && ok
  ok := (← checkEqBytes s!"{label}: client-assembled response equals the peer script sequence"
    (resp1 ++ resp2) exchange.assembled) && ok
  ok := (← checkThat s!"{label}: client read the response in at least two pieces"
    s!"observed {exchange.responsePieces} data piece(s)"
    (exchange.responsePieces >= 2)) && ok
  ok := (← checkThat s!"{label}: client read reached clean end-of-stream"
    "the reader did not end at a clean end-of-stream"
    exchange.endedClean) && ok
  ok := (← checkThat s!"{label}: the peer recorded no failure"
    s!"peer failure: {optStringText peerFailure}" peerFailure.isNone) && ok
  match record? with
  | none =>
      ok := (← checkThat s!"{label}: the peer recorded the connection pieces"
        "no peer record was produced" false) && ok
  | some record =>
      ok := (← checkThat s!"{label}: the peer recorded no script error"
        s!"peer error: {optStringText record.error}" record.error.isNone) && ok
      let written1 := exchange.writtenPieces[0]?
      let written2 := exchange.writtenPieces[1]?
      ok := (← checkThat s!"{label}: peer-recorded first request piece equals the body's first written piece"
        s!"peer {describeBytes record.piece1}, body {optText describeBytes written1}"
        (match written1 with | some piece => record.piece1 == piece | none => false)) && ok
      ok := (← checkThat s!"{label}: peer-recorded second request piece equals the body's second written piece"
        s!"peer {describeBytes record.piece2}, body {optText describeBytes written2}"
        (match written2 with | some piece => record.piece2 == piece | none => false)) && ok
      ok := (← checkEqBytes s!"{label}: peer recorded no extra request bytes"
        ByteArray.empty record.extra) && ok
  pure ok

/-! ## Shared-route serving helpers -/

def triggerClientTask (announce : Announce) (clientFailure : Std.Mutex (Option String)) :
    IO Unit := do
  try
    let waited ← Announce.wait announce
    match waited with
    | .error error => throw error
    | .ok address =>
        let sock ← Std.Async.TCP.Socket.Client.mk
        Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect sock address)
        let mut reading := true
        while reading do
          match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? sock 65536) with
          | none => reading := false
          | some _ => pure ()
        Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown sock)
  catch error =>
    clientFailure.atomically do
      let current ← (get : Std.AtomicT (Option String) IO (Option String))
      if current.isNone then set (some (toString error))

def runSharedServingRoute (e : LeanIn.Runtime.Executor 256) (announce : Announce)
    (handler : LeanIn.Runtime.Conn → LeanIn.Runtime.Shared (Except IO.Error Unit)) :
    IO (Except IO.Error Unit) := do
  try
    LeanIn.Runtime.withCarrierLoop (fun routeLoop => do
      let hooks ← LeanIn.Runtime.Hooks.new
      try
        LeanIn.Runtime.serveShared routeLoop e hooks (LeanIn.Runtime.loopback 0)
          (some 1) (fun address _ => Announce.publish announce address) handler
      catch error =>
        Announce.fail announce error
        pure (.error error))
  catch error =>
    Announce.fail announce error
    pure (.error error)

/-! ## Scenario `p252-current-lane-client-stream` -/

def streamReqCurrent1 : ByteArray := "p252-current-request-piece-1|".toUTF8
def streamReqCurrent2 : ByteArray := "p252-current-request-piece-2|".toUTF8
def streamRespCurrent1 : ByteArray := "p252-current-response-piece-1|".toUTF8
def streamRespCurrent2 : ByteArray := "p252-current-response-piece-2|".toUTF8

structure CurrentLaneOutcome where
  callerTid : Nat := 0
  metricTids : List Nat := []
  startRefusal : Option LeanIn.Runtime.PinnedEntryRefusal := none
  settlement : String := "none"
  value : Option StreamResult := none
  settlementError : Option String := none
  bodyRuns : Nat := 0

def runCurrentLaneClientStream : IO Bool := do
  let e ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 2
  let peer ← startPeer [.stream streamReqCurrent1.size streamReqCurrent2.size
    streamRespCurrent1 streamRespCurrent2]
  let carriers ← LeanIn.Runtime.startCarriers e 1
  let bodyRuns ← Std.Mutex.new 0
  let body := streamBody e (LeanIn.Runtime.loopback peer.port.toUInt16)
    streamReqCurrent1 streamReqCurrent2 streamRespCurrent1 streamRespCurrent2 bodyRuns
  let state ← Std.Mutex.new ({} : CurrentLaneOutcome)
  let doneEvent ← Event.new
  let caller : LeanIn.Task.Async Unit := do
    let callerTid ← LeanIn.Task.Async.ofIO tidNow
    let tids ← LeanIn.Task.Async.ofIO (metricTids e)
    let started ← LeanIn.Runtime.Pinned.start e body
    match started with
    | .error refusal =>
        LeanIn.Task.Async.ofIO do
          state.atomically do
            let current ← (get : Std.AtomicT CurrentLaneOutcome IO CurrentLaneOutcome)
            set { current with
              callerTid := callerTid, metricTids := tids, startRefusal := some refusal }
          Event.signal doneEvent
    | .ok handle =>
        let settlement ← LeanIn.Runtime.PinnedEntry.await handle
        LeanIn.Task.Async.ofIO do
          let runs ← bodyRuns.atomically do pure (← get)
          state.atomically do
            let current ← (get : Std.AtomicT CurrentLaneOutcome IO CurrentLaneOutcome)
            match settlement with
            | .completed value =>
                set { current with
                  callerTid := callerTid, metricTids := tids, settlement := "completed",
                  value := some value, bodyRuns := runs }
            | other =>
                set { current with
                  callerTid := callerTid, metricTids := tids,
                  settlement := settlementTag other,
                  settlementError := settlementErrorText other, bodyRuns := runs }
          Event.signal doneEvent
  let _ ← LeanIn.Runtime.Spawn.spawn e .normal caller
  Event.wait doneEvent
  let outcome ← state.atomically do
    pure (← (get : Std.AtomicT CurrentLaneOutcome IO CurrentLaneOutcome))
  let (records, peerFailure) ← peer.wait
  finishCarriers carriers
  let label := "p252-current-lane-client-stream"
  let token := LeanIn.Sched.Executor.ownerToken e
  let mut ok := true
  ok := (← checkThat s!"{label}: start accepted"
    s!"start refused: {optText refusalName outcome.startRefusal}"
    outcome.startRefusal.isNone) && ok
  ok := (← checkEqString s!"{label}: settlement is completed"
    "completed" outcome.settlement) && ok
  ok := (← checkThat s!"{label}: settlement carried no failure"
    s!"settlement error: {optStringText outcome.settlementError}"
    outcome.settlementError.isNone) && ok
  ok := (← checkEqNat s!"{label}: body ran exactly once"
    1 outcome.bodyRuns) && ok
  let worker0Tid := metricTidAt outcome.metricTids 0
  ok := (← checkThat s!"{label}: caller TID equals worker-0 carrier metric TID"
    s!"caller {outcome.callerTid}, metric {optNatText worker0Tid}"
    (worker0Tid == some outcome.callerTid)) && ok
  match outcome.value with
  | none =>
      ok := (← checkThat s!"{label}: settlement carried the body's streamed-response value"
        "no value was delivered" false) && ok
  | some value =>
      ok := (← checkThat s!"{label}: body firing TID equals caller/worker-0 carrier TID"
        s!"body {value.firstTid}, caller {outcome.callerTid}, metric {optNatText worker0Tid}"
        (value.firstTid == outcome.callerTid && some value.firstTid == worker0Tid)) && ok
      ok := (← checkEqNat s!"{label}: body kept the owner lane after the streaming exchange"
        value.firstTid value.postTid) && ok
      ok := (← checkThat s!"{label}: owner-lane observation is the executor token at worker 0"
        s!"lane observation mismatch"
        (laneMatches token value.lane? 0)) && ok
      ok := (← checkThat s!"{label}: worker? observation is some 0"
        s!"worker? was {optNatText value.worker?}"
        (value.worker? == some 0)) && ok
      ok := (← checkStreamExchange label value
        streamReqCurrent1 streamReqCurrent2 streamRespCurrent1 streamRespCurrent2
        (listAt? records 0) peerFailure) && ok
  pure ok

/-! ## Scenario `p252-explicit-worker-client-stream` -/

def streamReqExplicit1 : ByteArray := "p252-explicit-request-piece-1|".toUTF8
def streamReqExplicit2 : ByteArray := "p252-explicit-request-piece-2|".toUTF8
def streamRespExplicit1 : ByteArray := "p252-explicit-response-piece-1|".toUTF8
def streamRespExplicit2 : ByteArray := "p252-explicit-response-piece-2|".toUTF8

def runExplicitWorkerClientStream : IO Bool := do
  let e ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 2
  let peer ← startPeer [.stream streamReqExplicit1.size streamReqExplicit2.size
    streamRespExplicit1 streamRespExplicit2]
  let carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
  let bodyRuns ← Std.Mutex.new 0
  let body := streamBody e (LeanIn.Runtime.loopback peer.port.toUInt16)
    streamReqExplicit1 streamReqExplicit2 streamRespExplicit1 streamRespExplicit2 bodyRuns
  let state ← Std.Mutex.new ({} : CurrentLaneOutcome)
  let caller : LeanIn.Task.Async Unit := do
    let callerTid ← LeanIn.Task.Async.ofIO tidNow
    let started ← LeanIn.Runtime.Pinned.startOn e 1 body
    match started with
    | .error refusal =>
        LeanIn.Task.Async.ofIO do
          state.atomically do
            let current ← (get : Std.AtomicT CurrentLaneOutcome IO CurrentLaneOutcome)
            set { current with callerTid := callerTid, startRefusal := some refusal }
    | .ok handle =>
        let settlement ← LeanIn.Runtime.PinnedEntry.await handle
        LeanIn.Task.Async.ofIO do
          let tids ← metricTids e
          let runs ← bodyRuns.atomically do pure (← get)
          state.atomically do
            let current ← (get : Std.AtomicT CurrentLaneOutcome IO CurrentLaneOutcome)
            match settlement with
            | .completed value =>
                set { current with
                  callerTid := callerTid, metricTids := tids, settlement := "completed",
                  value := some value, bodyRuns := runs }
            | other =>
                set { current with
                  callerTid := callerTid, metricTids := tids,
                  settlement := settlementTag other,
                  settlementError := settlementErrorText other, bodyRuns := runs }
  LeanIn.Runtime.runFresh e caller
  let outcome ← state.atomically do
    pure (← (get : Std.AtomicT CurrentLaneOutcome IO CurrentLaneOutcome))
  let (records, peerFailure) ← peer.wait
  finishCarriers carriers
  let label := "p252-explicit-worker-client-stream"
  let token := LeanIn.Sched.Executor.ownerToken e
  let mut ok := true
  ok := (← checkThat s!"{label}: start accepted"
    s!"start refused: {optText refusalName outcome.startRefusal}"
    outcome.startRefusal.isNone) && ok
  ok := (← checkEqString s!"{label}: settlement is completed"
    "completed" outcome.settlement) && ok
  ok := (← checkThat s!"{label}: settlement carried no failure"
    s!"settlement error: {optStringText outcome.settlementError}"
    outcome.settlementError.isNone) && ok
  ok := (← checkEqNat s!"{label}: body ran exactly once"
    1 outcome.bodyRuns) && ok
  let worker1Tid := metricTidAt outcome.metricTids 1
  ok := (← checkThat s!"{label}: worker-1 carrier metric TID differs from the caller TID"
    s!"caller {outcome.callerTid}, metric {optNatText worker1Tid}"
    (match worker1Tid with | some tid => tid != outcome.callerTid | none => false)) && ok
  match outcome.value with
  | none =>
      ok := (← checkThat s!"{label}: settlement carried the body's streamed-response value"
        "no value was delivered" false) && ok
  | some value =>
      ok := (← checkThat s!"{label}: body firing TID equals worker-1 carrier TID and differs from caller TID"
        s!"body {value.firstTid}, caller {outcome.callerTid}, metric {optNatText worker1Tid}"
        (some value.firstTid == worker1Tid && value.firstTid != outcome.callerTid)) && ok
      ok := (← checkEqNat s!"{label}: body kept the explicit worker lane after the streaming exchange"
        value.firstTid value.postTid) && ok
      ok := (← checkThat s!"{label}: owner-lane observation is the executor token at worker 1"
        "lane observation mismatch"
        (laneMatches token value.lane? 1)) && ok
      ok := (← checkThat s!"{label}: worker? observation is some 1"
        s!"worker? was {optNatText value.worker?}"
        (value.worker? == some 1)) && ok
      ok := (← checkStreamExchange label value
        streamReqExplicit1 streamReqExplicit2 streamRespExplicit1 streamRespExplicit2
        (listAt? records 0) peerFailure) && ok
  pure ok

/-! ## Scenario `p252-shared-wrapper-cancel-refusal` -/

def streamReqShared1 : ByteArray := "p252-shared-accepted-request-piece-1|".toUTF8
def streamReqShared2 : ByteArray := "p252-shared-accepted-request-piece-2|".toUTF8
def streamRespShared1 : ByteArray := "p252-shared-accepted-response-piece-1|".toUTF8
def streamRespShared2 : ByteArray := "p252-shared-accepted-response-piece-2|".toUTF8
def streamReqSharedExplicit1 : ByteArray := "p252-shared-explicit-request-piece-1|".toUTF8
def streamReqSharedExplicit2 : ByteArray := "p252-shared-explicit-request-piece-2|".toUTF8
def streamRespSharedExplicit1 : ByteArray := "p252-shared-explicit-response-piece-1|".toUTF8
def streamRespSharedExplicit2 : ByteArray := "p252-shared-explicit-response-piece-2|".toUTF8
def cancelStreamPiece : ByteArray := "p252-shared-cancel-pre-piece|".toUTF8

structure SharedArmState where
  handlerTid : Nat := 0
  accepted : Option StreamResult := none
  acceptedError : Option String := none
  acceptedRuns : Nat := 0
  explicit : Option StreamResult := none
  explicitError : Option String := none
  explicitRuns : Nat := 0
  refusal : Option LeanIn.Runtime.PinnedEntryRefusal := none
  refusalAccepted : Bool := false
  refusedRuns : Nat := 0
  cancelStartError : Option String := none
  cancelResult : Option LeanIn.Runtime.PinnedEntryCancel := none
  cancelSettlement : String := "none"
  cancelReason : String := ""
  cancelError : Option String := none
  cancelCleanupCount : Nat := 0

def updateSharedState (state : Std.Mutex SharedArmState)
    (f : SharedArmState → SharedArmState) : LeanIn.Runtime.Shared Unit :=
  sharedIOOr (state.atomically do
    let current ← (get : Std.AtomicT SharedArmState IO SharedArmState)
    set (f current)) ()

def runSharedWrapperCancelRefusal : IO Bool := do
  let e ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 2
  let eOther ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 2
  let hc ← LeanIn.Runtime.HarnessClock.new
  let peer ← startPeer [
    .stream streamReqShared1.size streamReqShared2.size
      streamRespShared1 streamRespShared2,
    .stream streamReqSharedExplicit1.size streamReqSharedExplicit2.size
      streamRespSharedExplicit1 streamRespSharedExplicit2,
    .cancel cancelStreamPiece.size]
  let peerAddress := LeanIn.Runtime.loopback peer.port.toUInt16
  let acceptedRuns ← Std.Mutex.new 0
  let explicitRuns ← Std.Mutex.new 0
  let refusedRuns ← Std.Mutex.new 0
  let cleanupCount ← Std.Mutex.new 0
  let state ← Std.Mutex.new ({} : SharedArmState)
  let body1 := streamBody e peerAddress
    streamReqShared1 streamReqShared2 streamRespShared1 streamRespShared2 acceptedRuns
  let body2 := streamBody e peerAddress
    streamReqSharedExplicit1 streamReqSharedExplicit2
    streamRespSharedExplicit1 streamRespSharedExplicit2 explicitRuns
  let bodyRefused : LeanIn.Runtime.Pinned Unit := do
    let _ ← pinnedIO (refusedRuns.atomically do
      let n ← get
      set (n + 1))
    pure ()
  let sentCell ← LeanIn.Task.Join.new (α := Unit)
  let sentToken ← LeanIn.Task.Cancel.new
  let sentHandle : LeanIn.Task.Task Unit := { cell := sentCell, token := sentToken }
  let cancelReason : IO.Error := IO.userError "p252-shared-cancel-reason"
  let cancelBody : LeanIn.Runtime.Pinned Unit :=
    LeanIn.Runtime.Pinned.handle
      (do
        let _ ← connectSegment e peerAddress (fun pc => do
          let stream := LeanIn.Runtime.PinnedConn.stream
          LeanIn.Runtime.Pinned.finally
            (do
              let _ ← stream.write pc cancelStreamPiece
              let _ ← pinnedIO (do
                let _ ← LeanIn.Task.Join.resolveFirst? sentCell (LeanIn.Runtime.sharedPush e) ()
                pure ())
              let _ ← LeanIn.Runtime.Pinned.sleep (LeanIn.Runtime.HarnessClock.clock hc) 1000
              pure (.ok ()))
            (do
              let _ ← pinnedIO (do
                let _ ← LeanIn.Task.Join.resolveFirst? sentCell (LeanIn.Runtime.sharedPush e) ()
                cleanupCount.atomically do
                  let n ← get
                  set (n + 1))
              LeanIn.Runtime.Pinned.handle
                (do
                  let _ ← LeanIn.Runtime.PinnedConn.shutdown pc
                  LeanIn.Runtime.PinnedConn.close pc)
                (fun _ => pure ())))
        pure ())
      (fun error => do
        let _ ← pinnedIO (do
          let _ ← LeanIn.Task.Join.resolveFirst? sentCell (LeanIn.Runtime.sharedPush e) ()
          pure ())
        throw error)
  let handler : LeanIn.Runtime.Conn → LeanIn.Runtime.Shared (Except IO.Error Unit) := fun _ => do
    let handlerTid ← sharedIOOr tidNow 0
    let _ ← updateSharedState state (fun s => { s with handlerTid := handlerTid })
    -- Arm 1: current-lane Shared start, await and streaming exchange.
    let r1 ← LeanIn.Runtime.Pinned.startShared e body1
    match r1 with
    | .error refusal =>
        let _ ← updateSharedState state (fun s => { s with
          acceptedError := some s!"startShared refusal {refusalName refusal}" })
        pure ()
    | .ok handle1 =>
        let settlement1 ← LeanIn.Runtime.PinnedEntry.awaitShared handle1
        let runs1 ← sharedIOOr (acceptedRuns.atomically do pure (← get)) 0
        match settlement1 with
        | .completed value =>
            let _ ← updateSharedState state (fun s => { s with
              accepted := some value, acceptedRuns := runs1 })
            pure ()
        | other =>
            let _ ← updateSharedState state (fun s => { s with
              acceptedRuns := runs1, acceptedError := some (settlementTag other) })
            pure ()
    -- Arm 2: explicit worker-1 Shared start, await and streaming exchange.
    let r2 ← LeanIn.Runtime.Pinned.startOnShared e 1 body2
    match r2 with
    | .error refusal =>
        let _ ← updateSharedState state (fun s => { s with
          explicitError := some s!"startOnShared refusal {refusalName refusal}" })
        pure ()
    | .ok handle2 =>
        let settlement2 ← LeanIn.Runtime.PinnedEntry.awaitShared handle2
        let runs2 ← sharedIOOr (explicitRuns.atomically do pure (← get)) 0
        match settlement2 with
        | .completed value =>
            let _ ← updateSharedState state (fun s => { s with
              explicit := some value, explicitRuns := runs2 })
            pure ()
        | other =>
            let _ ← updateSharedState state (fun s => { s with
              explicitRuns := runs2, explicitError := some (settlementTag other) })
            pure ()
    -- Arm 3: wrong-executor typed refusal with the accepted body-run control.
    let r3 ← LeanIn.Runtime.Pinned.startShared eOther bodyRefused
    let runs3 ← sharedIOOr (refusedRuns.atomically do pure (← get)) 0
    match r3 with
    | .error refusal =>
        let _ ← updateSharedState state (fun s => { s with
          refusal := some refusal, refusedRuns := runs3 })
        pure ()
    | .ok _ =>
        let _ ← updateSharedState state (fun s => { s with
          refusalAccepted := true, refusedRuns := runs3 })
        pure ()
    -- Arm 4: cancel the streamed body and settle with the exact reason and one cleanup.
    let r4 ← LeanIn.Runtime.Pinned.startShared e cancelBody
    match r4 with
    | .error refusal =>
        let _ ← updateSharedState state (fun s => { s with
          cancelStartError := some s!"startShared refusal {refusalName refusal}" })
        pure ()
    | .ok handle4 =>
        let _ ← LeanIn.Runtime.Shared.ofEAsync
          (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.await sentHandle))
        let cancelAnswer ← LeanIn.Runtime.PinnedEntry.cancelShared handle4 cancelReason
        let _ ← updateSharedState state (fun s => { s with cancelResult := some cancelAnswer })
        let settlement4 ← LeanIn.Runtime.PinnedEntry.awaitShared handle4
        let cleanup ← sharedIOOr (cleanupCount.atomically do pure (← get)) 0
        match settlement4 with
        | .cancelled error =>
            let _ ← updateSharedState state (fun s => { s with
              cancelSettlement := "cancelled", cancelReason := errorText error,
              cancelCleanupCount := cleanup })
            pure ()
        | other =>
            let _ ← updateSharedState state (fun s => { s with
              cancelSettlement := settlementTag other, cancelError := settlementErrorText other,
              cancelCleanupCount := cleanup })
            pure ()
    pure (.ok ())
  let announce ← Announce.new
  let carriers1 ← LeanIn.Runtime.startCarriersFrom e 1 1
  let callerTid ← tidNow
  let clientFailure ← Std.Mutex.new (none : Option String)
  let clientTask ← IO.asTask
    (triggerClientTask announce clientFailure) _root_.Task.Priority.dedicated
  let routeOutcome ← runSharedServingRoute e announce handler
  match routeOutcome with
  | .error error => Announce.fail announce error
  | .ok () => pure ()
  let clientOutcome : Option String ← match ← IO.wait clientTask with
    | .ok () => pure none
    | .error error => pure (some (toString error))
  let clientError ← clientFailure.atomically do
    pure (← (get : Std.AtomicT (Option String) IO (Option String)))
  let tids ← metricTids e
  let outcome ← state.atomically do
    pure (← (get : Std.AtomicT SharedArmState IO SharedArmState))
  let (records, peerFailure) ← peer.wait
  finishCarriers carriers1
  let label := "p252-shared-wrapper-cancel-refusal"
  let token := LeanIn.Sched.Executor.ownerToken e
  let worker1Tid := metricTidAt tids 1
  let mut ok := true
  ok := (← checkThat s!"{label}: shared route completed normally"
    s!"route outcome error or client error {optStringText clientOutcome}"
    ((match routeOutcome with | .ok () => true | .error _ => false) && clientOutcome.isNone &&
      clientError.isNone)) && ok
  ok := (← checkEqString s!"{label}: handler ran on the calling worker-0 lane"
    (toString callerTid) (toString outcome.handlerTid)) && ok
  -- Accepted current-lane arm.
  ok := (← checkThat s!"{label}: startShared accepted"
    s!"accepted arm error: {optStringText outcome.acceptedError}" outcome.acceptedError.isNone) && ok
  ok := (← checkEqNat s!"{label}: accepted body ran once"
    1 outcome.acceptedRuns) && ok
  match outcome.accepted with
  | none =>
      ok := (← checkThat s!"{label}: accepted arm settled .completed with its value"
        "no completed value" false) && ok
  | some value =>
      ok := (← checkEqNat s!"{label}: accepted body TID equals handler TID"
        outcome.handlerTid value.firstTid) && ok
      ok := (← checkThat s!"{label}: accepted body owner-lane observation is the executor token at worker 0"
        "lane observation mismatch" (laneMatches token value.lane? 0)) && ok
      ok := (← checkThat s!"{label}: accepted body worker? observation is some 0"
        s!"worker? was {optNatText value.worker?}" (value.worker? == some 0)) && ok
      ok := (← checkStreamExchange s!"{label}: accepted arm" value
        streamReqShared1 streamReqShared2 streamRespShared1 streamRespShared2
        (listAt? records 0) peerFailure) && ok
  -- Explicit worker-1 arm.
  ok := (← checkThat s!"{label}: startOnShared accepted"
    s!"explicit arm error: {optStringText outcome.explicitError}" outcome.explicitError.isNone) && ok
  ok := (← checkEqNat s!"{label}: explicit body ran once"
    1 outcome.explicitRuns) && ok
  match outcome.explicit with
  | none =>
      ok := (← checkThat s!"{label}: explicit arm settled .completed with its value"
        "no completed value" false) && ok
  | some value =>
      ok := (← checkThat s!"{label}: explicit body TID equals worker-1 carrier TID"
        s!"body {value.firstTid}, metric {optNatText worker1Tid}"
        (some value.firstTid == worker1Tid)) && ok
      ok := (← checkThat s!"{label}: explicit body owner-lane observation is the executor token at worker 1"
        "lane observation mismatch" (laneMatches token value.lane? 1)) && ok
      ok := (← checkThat s!"{label}: explicit body worker? observation is some 1"
        s!"worker? was {optNatText value.worker?}" (value.worker? == some 1)) && ok
      ok := (← checkStreamExchange s!"{label}: explicit arm" value
        streamReqSharedExplicit1 streamReqSharedExplicit2
        streamRespSharedExplicit1 streamRespSharedExplicit2
        (listAt? records 1) peerFailure) && ok
  -- Wrong-executor refusal with accepted control.
  ok := (← checkThat s!"{label}: wrong-executor start returns typed .wrongExecutor"
    s!"refusal {optText refusalName outcome.refusal}, accepted {outcome.refusalAccepted}"
    ((match outcome.refusal with | some .wrongExecutor => true | _ => false) &&
      !outcome.refusalAccepted)) && ok
  ok := (← checkEqNat s!"{label}: refused body never ran while accepted control ran once"
    0 outcome.refusedRuns) && ok
  ok := (← checkEqNat s!"{label}: accepted control body-run count is one"
    1 outcome.acceptedRuns) && ok
  -- Cancellation arm.
  ok := (← checkThat s!"{label}: cancel arm startShared accepted"
    s!"cancel start error: {optStringText outcome.cancelStartError}"
    outcome.cancelStartError.isNone) && ok
  ok := (← checkThat s!"{label}: cancelShared returns .requested"
    s!"cancel answer {optText cancelName outcome.cancelResult}"
    (match outcome.cancelResult with | some .requested => true | _ => false)) && ok
  ok := (← checkEqString s!"{label}: awaitShared settles .cancelled"
    "cancelled" outcome.cancelSettlement) && ok
  ok := (← checkEqString s!"{label}: cancellation reason is the exact supplied reason"
    "p252-shared-cancel-reason" outcome.cancelReason) && ok
  ok := (← checkThat s!"{label}: cancel settlement carried no unexpected error"
    s!"cancel error: {optStringText outcome.cancelError}" outcome.cancelError.isNone) && ok
  ok := (← checkEqNat s!"{label}: cleanup finalizer ran exactly once"
    1 outcome.cancelCleanupCount) && ok
  match listAt? records 2 with
  | none =>
      ok := (← checkThat s!"{label}: cancel peer recorded the pre-cancel piece and no post-cancel bytes"
        "no peer record for the cancel arm" false) && ok
  | some record =>
      ok := (← checkThat s!"{label}: cancel peer recorded no script error"
        s!"peer error: {optStringText record.error}" record.error.isNone) && ok
      ok := (← checkEqBytes s!"{label}: cancel peer recorded the pre-cancel streamed bytes"
        cancelStreamPiece record.piece1) && ok
      ok := (← checkEqBytes s!"{label}: cancel peer recorded no post-cancel bytes"
        ByteArray.empty record.extra) && ok
      ok := (← checkEqBytes s!"{label}: cancel peer recorded no second request piece"
        ByteArray.empty record.piece2) && ok
  pure ok

/-! ## Scenario `wo-live-carrier-identity` -/

def makeRuntimeCtx (e : LeanIn.Runtime.Executor 256) : IO LeanIn.Task.Ctx := do
  let cancel ← LeanIn.Task.Cancel.new
  let shared := LeanIn.Runtime.sharedPush e
  pure (LeanIn.Task.Ctx.at cancel
    (fun _ item => shared item)
    shared
    (fun n item =>
      LeanIn.Sched.Executor.tryPushPinnedRaw e n (LeanIn.Task.Item.sendable item).val)
    (LeanIn.Sched.Executor.ownerToken e) {} 0
    (ownerIdentities := LeanIn.Runtime.ownerIdentities e))

structure LiveObservation where
  arm : Nat
  firedTid : Nat
  lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  worker? : Option Nat

structure LiveState where
  obs0 : Option LiveObservation := none
  obs1 : Option LiveObservation := none

def runLiveCarrierIdentity : IO Bool := do
  let e ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 2
  let carriers ← LeanIn.Runtime.startCarriers e 2
  let ctx ← makeRuntimeCtx e
  let state ← Std.Mutex.new ({} : LiveState)
  let doneCount ← Std.Mutex.new 0
  let doneEvent ← Event.new
  let fireArm (w : Nat) : IO Unit := do
    let item := LeanIn.Task.Item.ofDeferred ctx (fun firingCtx => do
      (LeanIn.Task.Async.currentOwnerLane?).step (fun lane firingCtx1 =>
        (LeanIn.Task.Async.worker?).step (fun worker _ => do
          let firedTid ← tidNow
          let observation : LiveObservation :=
            { arm := w, firedTid := firedTid, lane? := lane, worker? := worker }
          state.atomically do
            let current ← (get : Std.AtomicT LiveState IO LiveState)
            if w == 0 then
              set { current with obs0 := some observation }
            else
              set { current with obs1 := some observation }
          let n ← doneCount.atomically do
            let n ← get
            set (n + 1)
            pure (n + 1)
          if n >= 2 then Event.signal doneEvent else pure ()) firingCtx1) firingCtx)
    LeanIn.Sched.Executor.pushPinnedRaw e w item
  fireArm 0
  fireArm 1
  Event.wait doneEvent
  let tids ← metricTids e
  let stateSnapshot ← state.atomically do
    pure (← (get : Std.AtomicT LiveState IO LiveState))
  finishCarriers carriers
  let label := "wo-live-carrier-identity"
  let token := LeanIn.Sched.Executor.ownerToken e
  let mut ok := true
  let checkArm (w : Nat) (obs? : Option LiveObservation) : IO Bool := do
    let mut armOk := true
    match obs? with
    | none =>
        armOk := (← checkThat s!"{label}: worker {w} arm ran"
          "the carrier step did not record an observation" false) && armOk
    | some obs =>
        let expectedTid := metricTidAt tids w
        armOk := (← checkThat s!"{label}: worker {w} firing TID equals its worker-ordered metric TID"
          s!"fired {obs.firedTid}, metric {optNatText expectedTid}"
          (expectedTid == some obs.firedTid)) && armOk
        armOk := (← checkThat s!"{label}: worker {w} currentOwnerLane? is the owner token at worker {w}"
          "lane observation mismatch"
          (laneMatches token obs.lane? w)) && armOk
        armOk := (← checkThat s!"{label}: worker {w} worker? is some {w}"
          s!"worker? was {optNatText obs.worker?}"
          (obs.worker? == some w)) && armOk
        let position := workerPosition tids obs.firedTid
        armOk := (← checkThat s!"{label}: worker {w} lane worker equals the firing position in metrics and worker?"
          s!"lane {optNatText (laneWorker? obs.lane?)}, position {optNatText position}, worker? {optNatText obs.worker?}"
          (position == some w && laneWorker? obs.lane? == obs.worker? &&
            obs.worker? == some w)) && armOk
    pure armOk
  ok := (← checkArm 0 stateSnapshot.obs0) && ok
  ok := (← checkArm 1 stateSnapshot.obs1) && ok
  pure ok

/-! ## Scenario `wo-unbound-synthetic-metadata` -/

structure ContextObservation where
  lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  worker? : Option Nat
  directLane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  directWorker? : Option Nat

def observeContext (ctx : LeanIn.Task.Ctx) : IO ContextObservation := do
  let cell ← Std.Mutex.new
    (none : Option (Option (LeanIn.Sched.Executor.OwnerToken × Nat) × Option Nat))
  (LeanIn.Task.Async.currentOwnerLane?).step (fun lane ctx1 =>
    (LeanIn.Task.Async.worker?).step (fun worker _ => do
      cell.atomically do
        set (some (lane, worker) :
          Option (Option (LeanIn.Sched.Executor.OwnerToken × Nat) × Option Nat))) ctx1) ctx
  let observed ← match ← cell.atomically do
      pure (← (get : Std.AtomicT
        (Option (Option (LeanIn.Sched.Executor.OwnerToken × Nat) × Option Nat)) IO
        (Option (Option (LeanIn.Sched.Executor.OwnerToken × Nat) × Option Nat)))) with
    | some pair => pure pair
    | none => throw (IO.userError "the observation steps did not run")
  pure {
    lane? := observed.1,
    worker? := observed.2,
    directLane? := ctx.currentOwnerLane?,
    directWorker? := ctx.worker? }

def checkContextObservation (label : String) (token : LeanIn.Sched.Executor.OwnerToken)
    (obs : ContextObservation) (expectedLane : Option Nat) (expectedWorker : Option Nat) :
    IO Bool := do
  let mut ok := true
  let laneOk := match expectedLane with
    | none => obs.lane?.isNone
    | some worker => laneMatches token obs.lane? worker
  ok := (← checkThat s!"{label}: currentOwnerLane? matches the expected observation"
    "lane observation mismatch" laneOk) && ok
  ok := (← checkThat s!"{label}: worker? matches the expected observation"
    s!"worker? was {optNatText obs.worker?}"
    (obs.worker? == expectedWorker)) && ok
  ok := (← checkThat s!"{label}: currentOwnerLane? agrees with the direct Ctx accessor"
    "the task-op and direct accessor disagreed"
    (laneSame token obs.lane? obs.directLane?)) && ok
  ok := (← checkThat s!"{label}: worker? agrees with the direct Ctx accessor"
    "the task-op and direct accessor disagreed"
    (obs.worker? == obs.directWorker?)) && ok
  pure ok

def runUnboundSyntheticMetadata : IO Bool := do
  let e ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 2
  let token := LeanIn.Sched.Executor.ownerToken e
  let cancel ← LeanIn.Task.Cancel.new
  let dummy : LeanIn.Task.Item → BaseIO Unit := fun _ => pure ()
  let unbound := LeanIn.Task.Ctx.unbound cancel dummy
  let syntheticContext (worker : Nat) (workerKnown : Bool) : LeanIn.Task.Ctx :=
    { cancel := cancel
      resume := dummy
      routeAt := fun _ _ => pure ()
      resumeShared := dummy
      ownerWake := none
      executorToken := none
      worker := worker
      workerKnown := workerKnown
      «local» := {} }
  let noIdentity := syntheticContext 7 false
  let metadataOnly := syntheticContext 5 true
  let obsUnbound ← observeContext unbound
  let obsNoIdentity ← observeContext noIdentity
  let obsMetadataOnly ← observeContext metadataOnly
  let liveProg : LeanIn.Task.Async ContextObservation :=
    ⟨fun k ctx => do
      let obs ← observeContext ctx
      k obs ctx⟩
  let (_, obsLive) ← LeanIn.Runtime.runCarriersWait e 2 liveProg
  let label := "wo-unbound-synthetic-metadata"
  let mut ok := true
  ok := (← checkContextObservation s!"{label}: Ctx.unbound" token obsUnbound none none) && ok
  ok := (← checkThat s!"{label}: Ctx.unbound invents no default worker 0"
    "worker? reported some 0 on Ctx.unbound" (obsUnbound.worker? != some 0)) && ok
  ok := (← checkContextObservation s!"{label}: synthetic no-identity context with worker := 7"
    token obsNoIdentity none none) && ok
  ok := (← checkThat s!"{label}: synthetic no-identity context invents no default worker 0"
    "worker? reported some 0 on the no-identity context" (obsNoIdentity.worker? != some 0)) && ok
  ok := (← checkContextObservation s!"{label}: metadata-only context with worker := 5"
    token obsMetadataOnly none (some 5)) && ok
  ok := (← checkThat s!"{label}: metadata-only context invents no default worker 0"
    "worker? reported some 0 on the metadata-only context"
    (obsMetadataOnly.worker? != some 0)) && ok
  ok := (← checkThat s!"{label}: live carrier control returns some for both observations"
    "the live control did not report both observations"
    (match obsLive.lane?, obsLive.worker? with
     | some (_, laneWorker), some worker =>
         laneMatches token obsLive.lane? laneWorker && laneWorker == worker
     | _, _ => false)) && ok
  ok := (← checkThat s!"{label}: live carrier control token matches the executor owner token"
    "the live token did not match"
    (match obsLive.lane? with
     | some (observed, _) => LeanIn.Sched.Executor.OwnerToken.same observed token
     | none => false)) && ok
  ok := (← checkThat s!"{label}: live carrier control direct accessors agree"
    "live task-op and direct accessor disagreed"
    (laneSame token obsLive.lane? obsLive.directLane? &&
      obsLive.worker? == obsLive.directWorker?)) && ok
  pure ok

/-! ## Scenario `wo-compiled-ownerless-and-refusal` -/

structure CompiledObservation where
  lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)
  worker? : Option Nat

structure CompiledStore where
  state : Std.Mutex (Option CompiledObservation)

def CompiledStore.new : IO CompiledStore := do
  pure { state := ← Std.Mutex.new (none : Option CompiledObservation) }

def CompiledStore.put (store : CompiledStore)
    (lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat)) (worker? : Option Nat) :
    IO Unit := do
  store.state.atomically do
    set (some { lane? := lane?, worker? := worker? } : Option CompiledObservation)

def CompiledStore.readObservation (store : CompiledStore) :
    IO (Option CompiledObservation) :=
  store.state.atomically do
    pure (← (get : Std.AtomicT (Option CompiledObservation) IO
      (Option CompiledObservation)))

async def woCompiledProbe (u : Unit) (push : LeanIn.Task.Item → BaseIO Unit)
    (store : CompiledStore) : String := do
  let lane : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
    await (LeanIn.Async.Machine.awaitOp push (LeanIn.Task.Async.currentOwnerLane?))
  let worker : Option Nat :=
    await (LeanIn.Async.Machine.awaitOp push (LeanIn.Task.Async.worker?))
  (do store.put lane worker)
  return "compiled-probe-done"

structure LiveControlResult where
  firedTid : Nat := 0
  metricTids : List Nat := []
  lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat) := none
  worker? : Option Nat := none
  startRefusal : Option LeanIn.Runtime.PinnedEntryRefusal := none
  settlement : String := "none"
  settlementValue : Option String := none
  settlementError : Option String := none
  bodyTid : Option Nat := none
  bodyValue : Option String := none
  controlRuns : Nat := 0

def runStepCapture {α : Type} (action : LeanIn.Task.Async α) (ctx : LeanIn.Task.Ctx) :
    IO (Option α) := do
  let cell ← Std.Mutex.new (none : Option α)
  action.step (fun value _ => cell.atomically do
    set (some value : Option α)) ctx
  cell.atomically do
    pure (← (get : Std.AtomicT (Option α) IO (Option α)))

def runCompiledOwnerlessAndRefusal : IO Bool := do
  -- Non-pinned compiled probe through Runtime.run.
  let eCompiled ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 2
  let store ← CompiledStore.new
  let compiledRun : Except IO.Error String ← try
      LeanIn.Runtime.run eCompiled
        (woCompiledProbe () (LeanIn.Runtime.sharedPush eCompiled) store)
    catch error =>
      pure (.error (.userError (toString error)))
  let compiledObservation ← store.readObservation
  -- Shared executor for the unbound refusal and the live monadic control.
  let e ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 2
  let token := LeanIn.Sched.Executor.ownerToken e
  let refusedRuns ← Std.Mutex.new 0
  let refusedBody : LeanIn.Runtime.Pinned Unit := do
    let _ ← pinnedIO (refusedRuns.atomically do
      let n ← get
      set (n + 1))
    pure ()
  let cancel ← LeanIn.Task.Cancel.new
  let unbound := LeanIn.Task.Ctx.unbound cancel (LeanIn.Runtime.sharedPush e)
  let refusedResult? ← runStepCapture
    (LeanIn.Runtime.Pinned.start e refusedBody) unbound
  let refusedRunCount ← refusedRuns.atomically do pure (← get)
  let controlRuns ← Std.Mutex.new 0
  let bodyTidRef ← Std.Mutex.new (none : Option Nat)
  let bodyValueRef ← Std.Mutex.new (none : Option String)
  let controlBody : LeanIn.Runtime.Pinned String := do
    let tid ← pinnedIO tidNow
    let n ← pinnedIO (controlRuns.atomically do
      let n ← get
      set (n + 1)
      pure (n + 1))
    let value := s!"wo-control-body-{n}-{tid}"
    let _ ← pinnedIO do
      bodyTidRef.atomically do
        set (some tid : Option Nat)
      bodyValueRef.atomically do
        set (some value : Option String)
    pure value
  let liveProg : LeanIn.Task.Async LiveControlResult := do
    let firedTid ← LeanIn.Task.Async.ofIO tidNow
    let tids ← LeanIn.Task.Async.ofIO (metricTids e)
    let lane? ← LeanIn.Task.Async.currentOwnerLane?
    let worker? ← LeanIn.Task.Async.worker?
    let started ← LeanIn.Runtime.Pinned.start e controlBody
    match started with
    | .error refusal =>
        LeanIn.Task.Async.ofIO do
          let bodyTid ← bodyTidRef.atomically do
            pure (← (get : Std.AtomicT (Option Nat) IO (Option Nat)))
          let bodyValue ← bodyValueRef.atomically do
            pure (← (get : Std.AtomicT (Option String) IO (Option String)))
          let runs ← controlRuns.atomically do pure (← get)
          pure {
            firedTid := firedTid, metricTids := tids, lane? := lane?, worker? := worker?,
            startRefusal := some refusal, bodyTid := bodyTid, bodyValue := bodyValue,
            controlRuns := runs }
    | .ok handle =>
        let settlement ← LeanIn.Runtime.PinnedEntry.await handle
        LeanIn.Task.Async.ofIO do
          let bodyTid ← bodyTidRef.atomically do
            pure (← (get : Std.AtomicT (Option Nat) IO (Option Nat)))
          let bodyValue ← bodyValueRef.atomically do
            pure (← (get : Std.AtomicT (Option String) IO (Option String)))
          let runs ← controlRuns.atomically do pure (← get)
          match settlement with
          | .completed value =>
              pure {
                firedTid := firedTid, metricTids := tids, lane? := lane?, worker? := worker?,
                settlement := "completed", settlementValue := some value,
                bodyTid := bodyTid, bodyValue := bodyValue, controlRuns := runs }
          | other =>
              pure {
                firedTid := firedTid, metricTids := tids, lane? := lane?, worker? := worker?,
                settlement := settlementTag other,
                settlementError := settlementErrorText other,
                bodyTid := bodyTid, bodyValue := bodyValue, controlRuns := runs }
  let (_, live) ← LeanIn.Runtime.runCarriersWait e 2 liveProg
  let label := "wo-compiled-ownerless-and-refusal"
  let mut ok := true
  ok := (← checkThat s!"{label}: compiled non-pinned probe completed"
    (match compiledRun with
     | .ok value => s!"expected compiled-probe-done, got {reprStr value}"
     | .error error => s!"compiled probe failed: {errorText error}")
    (match compiledRun with | .ok "compiled-probe-done" => true | _ => false)) && ok
  match compiledObservation with
  | none =>
      ok := (← checkThat s!"{label}: compiled probe observed both task ops"
        "the compiled probe recorded no observation" false) && ok
  | some obs =>
      ok := (← checkThat s!"{label}: compiled non-pinned currentOwnerLane? is none"
        "the compiled observation returned some"
        (obs.lane?.isNone)) && ok
      ok := (← checkThat s!"{label}: compiled non-pinned worker? is none"
        "the compiled observation returned some"
        (obs.worker? == none)) && ok
  ok := (← checkThat s!"{label}: unbound synthetic Pinned.start returns .error .noIdentity"
    "the unbound start did not return .noIdentity"
    (match refusedResult? with
     | some (.error .noIdentity) => true
     | _ => false)) && ok
  ok := (← checkEqNat s!"{label}: refused body-run count is zero"
    0 refusedRunCount) && ok
  ok := (← checkThat s!"{label}: live monadic control currentOwnerLane? is the executor token"
    "the live lane observation mismatch"
    (match live.lane? with
     | some (observed, _) => LeanIn.Sched.Executor.OwnerToken.same observed token
     | none => false)) && ok
  ok := (← checkThat s!"{label}: live monadic control worker? and lane worker agree with the firing TID position"
    s!"worker? {optNatText live.worker?}, lane {optNatText (laneWorker? live.lane?)}, fired {live.firedTid}"
    (match live.worker?, laneWorker? live.lane? with
     | some worker, some laneWorker =>
         worker == laneWorker &&
           live.worker? == workerPosition live.metricTids live.firedTid
     | _, _ => false)) && ok
  ok := (← checkThat s!"{label}: live Pinned.start was accepted"
    s!"start refused: {optText refusalName live.startRefusal}"
    live.startRefusal.isNone) && ok
  ok := (← checkEqString s!"{label}: live Pinned.start settled .completed"
    "completed" live.settlement) && ok
  ok := (← checkThat s!"{label}: live settlement carried no failure"
    s!"settlement error: {optStringText live.settlementError}"
    live.settlementError.isNone) && ok
  ok := (← checkEqNat s!"{label}: control body ran exactly once"
    1 live.controlRuns) && ok
  ok := (← checkThat s!"{label}: control body ran on the live firing lane"
    s!"body TID {optNatText live.bodyTid}, fired {live.firedTid}"
    (live.bodyTid == some live.firedTid)) && ok
  ok := (← checkThat s!"{label}: settled value equals the control body's own value"
    s!"settled {optStringText live.settlementValue}, body {optStringText live.bodyValue}"
    (match live.settlementValue, live.bodyValue with
     | some settled, some bodyValue => settled == bodyValue
     | _, _ => false)) && ok
  ok := (← checkThat s!"{label}: compiled none differs from live some in the same run"
    "the compiled and live observations did not differ as expected"
    (match compiledObservation with
     | some compiled =>
         compiled.lane?.isNone && compiled.worker? == none &&
           (match live.lane?, live.worker? with
            | some _, some _ => true
            | _, _ => false)
     | none => false)) && ok
  pure ok

/-! ## Scenario `f246-shared-route-direct-op-fast-path` -/

def f246Label : String := "f246-shared-route-direct-op-fast-path"

def f246Target : String := "/f246/direct-op"
def f246RequestBody : ByteArray := "f246-request-body-exact-bytes".toUTF8
def f246Request : ByteArray :=
  (("POST " ++ f246Target
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nContent-Length: "
    ++ toString f246RequestBody.size ++ "\r\n\r\n").toUTF8 ++ f246RequestBody)
def f246ResponseBody : ByteArray := "f246-handler-response-source-bytes".toUTF8
def f246ResponseStatus : Nat := 209
def f246ResponseHeaderName : String := "X-F246-Scripted"
def f246ResponseHeaderValue : String := "f246-handler-response-source"
def f246ControlGreeting : ByteArray := "f246-control-peer-greeting".toUTF8
def f246ControlRequest : ByteArray := "f246-control-non-direct-request".toUTF8

structure F246HandlerObservation where
  runs : Nat := 0
  entryTid : Option Nat := none
  target : Option String := none
  body : Option ByteArray := none
  bodyEnded : Bool := false

structure F246RunOutcome where
  callerTid : Nat := 0
  h0 : Nat := 0
  f0 : Nat := 0
  h1 : Nat := 0
  f1 : Nat := 0
  route : Except IO.Error Unit := .ok ()
  failures : Array IO.Error := #[]
  handler : F246HandlerObservation := {}
  clientWire : Option ByteArray := none
  clientFailure : Option String := none
  controlConnected : Bool := false
  controlReceive : Option ByteArray := none
  controlServerError : Option String := none
  controlPeerReceived : Option ByteArray := none
  controlPeerFailure : Option String := none
  cH0 : Nat := 0
  cF0 : Nat := 0
  cH1 : Nat := 0
  cF1 : Nat := 0

def f246UpdateHandler (state : Std.Mutex F246HandlerObservation)
    (f : F246HandlerObservation → F246HandlerObservation) : IO Unit :=
  state.atomically do
    let current ← (get : Std.AtomicT F246HandlerObservation IO F246HandlerObservation)
    set (f current)

def f246ReadHandler (state : Std.Mutex F246HandlerObservation) :
    IO F246HandlerObservation :=
  state.atomically do
    pure (← (get : Std.AtomicT F246HandlerObservation IO F246HandlerObservation))

def f246OnePieceReader (bytes : ByteArray) : IO Http.BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def f246Source (bytes : ByteArray) : Http.BodySource :=
  { length := some bytes.size, openReader := f246OnePieceReader bytes }

def f246HeaderFields (headers : Array Http.Header) (name : String) : Array Http.Header :=
  headers.filter fun header => header.nameEq name

def f246ScriptedHeader : IO Http.Header := do
  match Http.Header.of? f246ResponseHeaderName f246ResponseHeaderValue with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check's scripted header is invalid: {reprStr error}")

structure F246ParsedResponse where
  statusCode : Nat
  headers : Array Http.Header
  body : ByteArray

def f246ParseResponse (wire : ByteArray) : Except String F246ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .post
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ => throw s!"the served response is incomplete ({wire.size} bytes arrived)"
  | .terminal _ => throw s!"the served response ended before a status line ({wire.size} bytes arrived)"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ =>
          pure { statusCode := head.status.code, headers := head.headers, body := body }
      | .error error => throw s!"the served response body does not complete: {repr error}"
      | _ => throw "the served response body did not reach its terminal state"

def f246RouteOutcomeText : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => s!"error:{errorText error}"

def f246HttpClientTask (announce : Announce) (request : ByteArray)
    (wireRef : Std.Mutex (Option ByteArray))
    (failureRef : Std.Mutex (Option String)) : IO Unit := do
  try
    match ← Announce.wait announce with
    | .error error => throw error
    | .ok address => do
        let sock ← Std.Async.TCP.Socket.Client.mk
        Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect sock address)
        Std.Async.Async.block (Std.Async.TCP.Socket.Client.send sock request)
        let mut wire := ByteArray.empty
        let mut reading := true
        while reading do
          match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? sock 65536) with
          | none => reading := false
          | some bytes => wire := wire ++ bytes
        wireRef.atomically do
          set (some wire : Option ByteArray)
        Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown sock)
  catch error =>
    failureRef.atomically do
      let current ← (get : Std.AtomicT (Option String) IO (Option String))
      if current.isNone then
        set (some (toString error))

structure F246ControlPeer where
  port : Nat
  received : Std.Mutex (Option ByteArray)
  failure : Std.Mutex (Option String)
  done : Event

def startF246ControlPeer (greeting request : ByteArray) : IO F246ControlPeer := do
  let server ← Std.Async.TCP.Socket.Server.mk
  server.bind (LeanIn.Runtime.loopback 0)
  server.listen 8
  let bound ← server.getSockName
  let receivedRef ← Std.Mutex.new (none : Option ByteArray)
  let failureRef ← Std.Mutex.new (none : Option String)
  let done ← Event.new
  let _ ← IO.asTask (do
      try
        let client ← Std.Async.Async.block server.accept
        Std.Async.Async.block (client.sendAll #[greeting])
        let mut acc := ByteArray.empty
        let mut complete := false
        while !complete do
          match ← Std.Async.Async.block (client.recv? 65536) with
          | none => complete := true
          | some bytes =>
              acc := acc ++ bytes
              if acc.size >= request.size then
                complete := true
        receivedRef.atomically do
          set (some acc : Option ByteArray)
        Std.Async.Async.block client.shutdown
      catch error =>
        failureRef.atomically do
          let current ← (get : Std.AtomicT (Option String) IO (Option String))
          if current.isNone then
            set (some (toString error))
      finally
        Event.signal done) _root_.Task.Priority.dedicated
  pure { port := portOf bound, received := receivedRef, failure := failureRef, done := done }

def f246RecvRaw (c : LeanIn.Runtime.Conn) (size : UInt64) :
    LeanIn.Task.EAsync IO.Error (Option ByteArray) :=
  ⟨fun k ctx => LeanIn.Runtime.Io.recvRaw c size fun result => k result ctx⟩

def f246SendAllRaw (c : LeanIn.Runtime.Conn) (chunks : Array ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit :=
  ⟨fun k ctx => LeanIn.Runtime.Io.sendAllRaw c chunks fun result =>
    k (match result with | .ok () => .ok () | .error error => .error error) ctx⟩

/-- Drive one raw receive and raw send on an ordinary (non-direct-view) loopback connection on the
caller's loop: read the peer's scripted greeting, send the scripted request bytes, and close with a
raw close. -/
def f246ControlProbe (c : LeanIn.Runtime.Conn) (greeting request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut received := ByteArray.empty
  let mut complete := false
  while !complete do
    if received.size >= greeting.size then
      complete := true
    else
      let chunk? ← f246RecvRaw c 65536
      match chunk? with
      | none => complete := true
      | some chunk =>
          if chunk.isEmpty then
            complete := true
          else
            received := received ++ chunk
  if received != greeting then
    throw (IO.userError
      s!"f246 control raw receive saw {received.size} bytes different from the peer greeting")
  let _ ← f246SendAllRaw c #[request]
  let closed ← monadLift (LeanIn.Runtime.Io.closeRaw c)
  if closed then
    return received
  else
    throw (IO.userError "f246 control raw exchange: the loop refused the close")

def runF246SharedRouteDirectOpFastPath : IO Bool := do
  let label := f246Label
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let handlerState ← Std.Mutex.new ({} : F246HandlerObservation)
  let failuresRef ← IO.mkRef (#[] : Array IO.Error)
  let clientWireRef ← Std.Mutex.new (none : Option ByteArray)
  let clientFailureRef ← Std.Mutex.new (none : Option String)
  let scriptedHeader ← f246ScriptedHeader
  let responseSource := f246Source f246ResponseBody
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request => do
      let entryTid ← (monadLift tidNow : LeanIn.Task.EAsync IO.Error Nat)
      monadLift (f246UpdateHandler handlerState fun current =>
        { current with runs := current.runs + 1, entryTid := some entryTid })
      let target := request.head.target
      let mut body := ByteArray.empty
      let mut ended := false
      while !ended do
        let read : Http.BodyRead ←
          (monadLift request.body.next : LeanIn.Task.EAsync IO.Error Http.BodyRead)
        match read with
        | .piece piece => body := body ++ piece
        | .end => ended := true
        | .error detail =>
            throw (IO.userError s!"f246 handler request body failed: {detail}")
      monadLift (f246UpdateHandler handlerState fun current =>
        { current with target := some target, body := some body, bodyEnded := ended })
      pure { status := { code := f246ResponseStatus }, headers := #[scriptedHeader],
             body := some responseSource }
  let outcome : F246RunOutcome ← LeanIn.Runtime.withCarrierLoop fun loop => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let callerTid := (← IO.getTID).toNat
    let (h0, f0) ← LeanIn.Runtime.Io.CarrierLoop.directOpCounts context.loop
    let clientTask ← IO.asTask
      (f246HttpClientTask announce f246Request clientWireRef clientFailureRef)
      _root_.Task.Priority.dedicated
    let routeOutcome : Except IO.Error Unit ←
      try
        HttpServerLeanin.serveH1SinglePinnedBuffered context (LeanIn.Runtime.loopback 0) (some 1)
          (fun address _ => Announce.publish announce address) handler {} (fun error =>
            failuresRef.modify fun failures => failures.push error)
      catch error =>
        Announce.fail announce error
        pure (.error error)
    let (h1, f1) ← LeanIn.Runtime.Io.CarrierLoop.directOpCounts context.loop
    let _clientOutcome : Except IO.Error Unit ←
      match ← IO.wait clientTask with
      | .ok () => pure (.ok ())
      | .error error => pure (.error error)
    let (cH0, cF0) ← LeanIn.Runtime.Io.CarrierLoop.directOpCounts context.loop
    let peer ← startF246ControlPeer f246ControlGreeting f246ControlRequest
    let connected : Except IO.Error LeanIn.Runtime.Conn ←
      try
        LeanIn.Runtime.runOn context.loop context.executor
          (LeanIn.Runtime.Io.connect (LeanIn.Runtime.loopback peer.port.toUInt16) 5000)
      catch error => pure (.error error)
    let mut controlConnected := false
    let mut controlReceive : Option ByteArray := none
    let mut controlServerError : Option String := none
    match connected with
    | .error error =>
        controlServerError := some (errorText error)
    | .ok conn =>
        controlConnected := true
        let exchange : Except IO.Error ByteArray ←
          try
            LeanIn.Runtime.runOn context.loop context.executor
              (f246ControlProbe conn f246ControlGreeting f246ControlRequest)
          catch error => pure (.error error)
        match exchange with
        | .ok received => controlReceive := some received
        | .error error =>
            controlServerError := some (errorText error)
            try
              let _ ← LeanIn.Runtime.Io.closeRaw conn
              pure ()
            catch _ => pure ()
    if controlConnected then Event.wait peer.done else pure ()
    let peerReceived ← peer.received.atomically do
      pure (← (get : Std.AtomicT (Option ByteArray) IO (Option ByteArray)))
    let peerFailure ← peer.failure.atomically do
      pure (← (get : Std.AtomicT (Option String) IO (Option String)))
    let (cH1, cF1) ← LeanIn.Runtime.Io.CarrierLoop.directOpCounts context.loop
    executor.stop
    let failures ← failuresRef.get
    let handlerObs ← f246ReadHandler handlerState
    let clientWire ← clientWireRef.atomically do
      pure (← (get : Std.AtomicT (Option ByteArray) IO (Option ByteArray)))
    let clientFailure ← clientFailureRef.atomically do
      pure (← (get : Std.AtomicT (Option String) IO (Option String)))
    pure ({
      callerTid := callerTid, h0 := h0, f0 := f0, h1 := h1, f1 := f1,
      route := routeOutcome, failures := failures, handler := handlerObs,
      clientWire := clientWire, clientFailure := clientFailure,
      controlConnected := controlConnected, controlReceive := controlReceive,
      controlServerError := controlServerError, controlPeerReceived := peerReceived,
      controlPeerFailure := peerFailure, cH0 := cH0, cF0 := cF0,
      cH1 := cH1, cF1 := cF1 } : F246RunOutcome)
  let mut ok := true
  ok := (← checkThat s!"{label}: serveShared route returned .ok ()"
    s!"route outcome: {f246RouteOutcomeText outcome.route}"
    (match outcome.route with | .ok () => true | .error _ => false)) && ok
  ok := (← checkThat s!"{label}: client exchange completed without error"
    s!"client error: {optStringText outcome.clientFailure}"
    outcome.clientFailure.isNone) && ok
  ok := (← checkThat s!"{label}: onBodyFailure received no connection failure"
    s!"{outcome.failures.size} failure(s) reported" outcome.failures.isEmpty) && ok
  ok := (← checkEqNat s!"{label}: handler ran exactly once" 1 outcome.handler.runs) && ok
  ok := (← checkThat s!"{label}: handler entry TID equals the caller worker-0 TID"
    s!"handler {optNatText outcome.handler.entryTid}, caller {outcome.callerTid}"
    (outcome.handler.entryTid == some outcome.callerTid)) && ok
  ok := (← checkThat s!"{label}: handler observed the client-sent request target"
    s!"handler target {optStringText outcome.handler.target}, expected {reprStr f246Target}"
    (outcome.handler.target == some f246Target)) && ok
  ok := (← checkThat s!"{label}: handler observed the client-sent request body bytes"
    s!"handler body {optText describeBytes outcome.handler.body}, expected {describeBytes f246RequestBody}"
    (match outcome.handler.body with
     | some body => body == f246RequestBody
     | none => false)) && ok
  ok := (← checkThat s!"{label}: handler read the request body to its end"
    "the handler did not observe the body end" outcome.handler.bodyEnded) && ok
  match outcome.clientWire with
  | none =>
      ok := (← checkThat s!"{label}: parsed response status, headers and body bind to the handler source"
        "the client captured no response wire" false) && ok
  | some wire =>
      match f246ParseResponse wire with
      | .error detail =>
          ok := (← checkThat s!"{label}: parsed response status, headers and body bind to the handler source"
            detail false) && ok
      | .ok parsed =>
          ok := (← checkEqNat s!"{label}: response status equals the handler scripted status"
            f246ResponseStatus parsed.statusCode) && ok
          ok := (← checkEqBytes s!"{label}: response body equals the handler's scripted body-source bytes"
            f246ResponseBody parsed.body) && ok
          let scriptedFields := f246HeaderFields parsed.headers f246ResponseHeaderName
          ok := (← checkThat s!"{label}: response carries one scripted header with the handler's value"
            s!"expected one {f246ResponseHeaderName}: {f246ResponseHeaderValue}, got {scriptedFields.size} field(s)"
            (scriptedFields.size == 1 &&
              (match scriptedFields[0]? with
               | some field => field.value == f246ResponseHeaderValue
               | none => false))) && ok
          let lengthFields := f246HeaderFields parsed.headers "content-length"
          ok := (← checkThat s!"{label}: response declares the scripted body-source length"
            s!"expected one Content-Length {f246ResponseBody.size}, got {lengthFields.size} field(s)"
            (lengthFields.size == 1 &&
              (match lengthFields[0]? with
               | some field => field.value == toString f246ResponseBody.size
               | none => false))) && ok
  ok := (← checkThat s!"{label}: qualifying serveShared directOpCounts direct hits increase (h0={outcome.h0}, f0={outcome.f0}, h1={outcome.h1}, f1={outcome.f1})"
    s!"expected h1 > h0, observed (h0,f0)=({outcome.h0},{outcome.f0}) and (h1,f1)=({outcome.h1},{outcome.f1})"
    (outcome.h1 > outcome.h0)) && ok
  ok := (← checkThat s!"{label}: qualifying serveShared directOpCounts fallbacks are unchanged (h0={outcome.h0}, f0={outcome.f0}, h1={outcome.h1}, f1={outcome.f1})"
    s!"expected f1 == f0, observed (h0,f0)=({outcome.h0},{outcome.f0}) and (h1,f1)=({outcome.h1},{outcome.f1})"
    (outcome.f1 == outcome.f0)) && ok
  ok := (← checkThat s!"{label}: non-direct control connection opened on the caller's loop"
    s!"control server error: {optStringText outcome.controlServerError}, connected {outcome.controlConnected}"
    (outcome.controlConnected && outcome.controlServerError.isNone)) && ok
  ok := (← checkThat s!"{label}: non-direct control raw receive observed the peer greeting bytes"
    s!"received {optText describeBytes outcome.controlReceive}"
    (match outcome.controlReceive with
     | some bytes => bytes == f246ControlGreeting
     | none => false)) && ok
  ok := (← checkThat s!"{label}: non-direct control raw send delivered the scripted request to the peer"
    s!"peer failure {optStringText outcome.controlPeerFailure}, received {optText describeBytes outcome.controlPeerReceived}"
    (outcome.controlPeerFailure.isNone &&
      (match outcome.controlPeerReceived with
       | some bytes => bytes == f246ControlRequest
       | none => false))) && ok
  ok := (← checkThat s!"{label}: non-direct control raw receive/send leaves directOpCounts direct hits unchanged (ch0={outcome.cH0}, cf0={outcome.cF0}, ch1={outcome.cH1}, cf1={outcome.cF1})"
    s!"expected control direct-hit delta 0, observed (ch0,cf0)=({outcome.cH0},{outcome.cF0}) and (ch1,cf1)=({outcome.cH1},{outcome.cF1})"
    (outcome.cH1 == outcome.cH0)) && ok
  pure ok

end H1FastPathAdoptionContract

def main : IO UInt32 := do
  let mut ok := true
  ok := (← H1FastPathAdoptionContract.runCurrentLaneClientStream) && ok
  ok := (← H1FastPathAdoptionContract.runExplicitWorkerClientStream) && ok
  ok := (← H1FastPathAdoptionContract.runSharedWrapperCancelRefusal) && ok
  ok := (← H1FastPathAdoptionContract.runLiveCarrierIdentity) && ok
  ok := (← H1FastPathAdoptionContract.runUnboundSyntheticMetadata) && ok
  ok := (← H1FastPathAdoptionContract.runCompiledOwnerlessAndRefusal) && ok
  ok := (← H1FastPathAdoptionContract.runF246SharedRouteDirectOpFastPath) && ok
  pure (if ok then 0 else 1)

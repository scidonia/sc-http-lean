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

  The S300 rows below are preservation observations: the public route's parse-pending head
  buffer serves later pipelined requests without calling `PinnedConn.recvWithPinned`, so the
  pipelined row records the observed route path rather than claiming a direct
  owner-buffered-read field assertion. The S1 and S3 steady-state windows and the S4 inline
  window send one request at a time on a keep-alive connection, so their request heads arrive
  with an empty buffer and exercise the sequential empty-buffer fallback receive path; the
  separate fallback control row records that path's observed counts beside its typed outcomes.

  The S1 owner-lane fast-path scenarios drive the public
  `HttpServerLeanin.serveH1SinglePinnedStreaming` route on a caller-owned carrier loop and the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` route at one carrier over a check-owned loopback
  HTTP/1.1 client and a scripted `PinnedStreamingHandler` returning an exact
  `BodySource.ofBytes` eager fixed response. After a warm-up request and at handler-entry
  boundaries around N = 8 steady-state bodyless keep-alive GETs, the check compares each
  response's exact bytes and parsed status, headers, body and framing against the check-owned
  reference response, observes the handler's owner lane, worker and thread identity through
  public runtime observations, and asserts from public `Executor.snapshot` that
  `pinnedBroadcasts` does not change and `pinnedTaken` increases by at most two settlements
  per steady-state request. Same-run controls assert the existing per-call deadline,
  pre-fired stop, peer half-close and malformed framing refusal outcomes on both routes.

  The S3 pinned buffered fast-path scenario drives the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` route at one carrier with a check-owned
  loopback HTTP/1.1 client and a scripted synchronous `BufferedHandler` returning an exact
  `BodySource.ofBytes` fixed response. After a warm-up keep-alive GET and at handler-entry
  boundaries around N = 8 steady-state bodyless keep-alive GETs, the check compares each
  response's exact bytes and parsed status, headers, body and framing against the check-owned
  reference response, observes the handler's owner lane, worker and thread identity through
  public runtime observations, and asserts from public `Executor.snapshot` that
  `pinnedBroadcasts` does not change and `pinnedTaken` increases by at most two settlements
  per steady-state request. Same-run controls assert peer half-close, malformed framing 400
  refusal, buffered-body POST delivery, scripted handler-error containment, and explicit
  readControls deadline and pre-fired stop outcomes on the buffered route.

  The S4 dispatch inline fast-path scenarios drive the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedDispatch` and
  `HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport` routes at one carrier with
  default `DispatchOptions`, check-owned loopback HTTP/1.1 clients, and a scripted synchronous
  `.inline` handler returning an exact `BodySource.ofBytes` fixed response. After a warm-up
  bodyless keep-alive GET and around N = 8 steady-state bodyless keep-alive GETs, each
  response's exact bytes and parsed status, headers, body and framing equal the check-owned
  reference response, the connection stays reusable, handler `lane?` observations stay
  non-none and equal, the inline handler observes the route's owner lane and worker,
  `pinnedBroadcasts` does not change, and `pinnedTaken` increases within the observed inline
  steady-state bound. Same-run controls assert explicit readControls deadline and pre-fired
  stop error outcomes, running cancellation under `.abort` with the handler's cancellation
  token observed and empty failure callbacks, and inline handler-failure teardown with the
  fixed five-step `DispatchReport` shape and no mailbox close report. The mailbox selection
  keeps its existing bounded route behavior and is covered by the mailbox, dispatch and drain
  contracts.

  The S300 eager-receive observation rows drive the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` route with a check-owned loopback
  HTTP/1.1 client and a scripted `PinnedStreamingHandler` returning exact `BodySource.ofBytes`
  fixed responses. A pipelined row sends N = 8 bodyless requests in one write and compares every
  exact response and its reusable connection against the check-owned reference while recording
  the observed `pinnedTaken` and zero `pinnedBroadcasts` delta across the batch; it also records
  the parse-pending path that consumes later pipelined heads without a connection receive. An
  EOF observation sends one request then half-closes the peer write side and asserts the exact
  response and clean close. A fallback control row drives sequential empty-buffer bodyless
  requests one at a time for exact parity, reuse and observed `pinnedTaken` with zero
  `pinnedBroadcasts`, then asserts the existing typed deadline, pre-fired stop, peer half-close
  and handler-error containment outcomes on the same route.

  Run from the package directory:
    lake build http-server-leanin-h1-fastpath-adoption-contract &&
    lake exe http-server-leanin-h1-fastpath-adoption-contract
-/
import HttpServerLeanin
import HttpServerLeanin.Dispatch
import LeanIn.Async
import LeanIn.Net.Tcp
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

/-! ## Scenario `s1-pinned-streaming-owner-lane-fast-path` -/

def s1Body : ByteArray := "s1-pinned-streaming-response-body-exact".toUTF8
def s1WarmupTarget : String := "/s1/warmup"
def s1FirstSteadyTarget : String := "/s1/first-steady"
def s1SteadyTarget : String := "/s1/steady"
def s1BarrierTarget : String := "/s1/barrier"
def s1MalformedTarget : String := "/s1/malformed"
def s1SteadyRequests : Nat := 8
def s1ReadDeadlineMs : Nat := 50

def s1SumNat (values : List Nat) : Nat :=
  values.foldl (fun acc value => acc + value) 0

structure S1ParsedResponse where
  statusCode : Nat
  headers : Array Http.Header
  body : ByteArray

def s1HeaderFields (headers : Array Http.Header) (name : String) : Array Http.Header :=
  headers.filter fun header => header.nameEq name

structure S1ResponseRef where
  response : Http.Server.Response
  wire : ByteArray

def s1ContentLengthHeader (value : String) : IO Http.Header := do
  match Http.Header.of? "Content-Length" value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check's Content-Length field is invalid: {reprStr error}")

def s1ConnectionCloseHeader : IO Http.Header := do
  match Http.Header.of? "Connection" "close" with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check's Connection field is invalid: {reprStr error}")

def s1MakeResponse (body : ByteArray) : IO S1ResponseRef := do
  let contentLength ← s1ContentLengthHeader (toString body.size)
  let response : Http.Server.Response :=
    { status := { code := 200 }, headers := #[contentLength],
      body := some (Http.BodySource.ofBytes body) }
  match Http.H1.encodeResponseHead response.status response.headers response.version "" with
  | .error error =>
      throw (IO.userError s!"the check's reference response head does not encode: {repr error}")
  | .ok head =>
      pure { response := response, wire := head ++ body }

def s1MakeRefusalWire : IO ByteArray := do
  let contentLength ← s1ContentLengthHeader "0"
  let connectionClose ← s1ConnectionCloseHeader
  match Http.H1.encodeResponseHead { code := 400 } #[contentLength, connectionClose]
      Http.Version.http11 "" with
  | .error error =>
      throw (IO.userError s!"the check's reference refusal head does not encode: {repr error}")
  | .ok head => pure head

inductive S1ClientResponse where
  | complete (raw : ByteArray) (parsed : S1ParsedResponse)
  | closed (received : Nat) (detail : String)
  | malformed (detail : String)

partial def s1ReadResponse (sock : Std.Async.TCP.Socket.Client)
    (state : Http.Wire.DecoderState) (raw : ByteArray) (body : ByteArray)
    (received : Nat) : IO S1ClientResponse := do
  let incoming? : Except String (Option ByteArray) ←
    try
      let received? ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? sock 65536)
      pure (.ok received?)
    catch error =>
      pure (.error (toString error))
  match incoming? with
  | .error detail =>
      pure (.malformed s!"the loopback receive failed: {detail}")
  | .ok none =>
      pure (.closed received "the peer closed before a complete response")
  | .ok (some bytes) =>
      let raw' := raw ++ bytes
      let received' := received + bytes.size
      match Http.Wire.Decoder.step {} state bytes with
      | .error error =>
          pure (.malformed s!"the served response does not parse: {repr error}")
      | .terminal _ =>
          pure (.malformed "the decoder reached a terminal state before a response completed")
      | .needMore next =>
          s1ReadResponse sock next raw' body received'
      | .data chunk next =>
          let body' := body ++ chunk
          match next.phase with
          | .complete =>
              match next.head? with
              | none =>
                  pure (.malformed "the served response did not deliver a parsed head")
              | some head =>
                  pure (.complete raw'
                    { statusCode := head.status.code
                      headers := head.headers
                      body := body' })
          | _ =>
              s1ReadResponse sock next raw' body' received'

def s1SendBytes (sock : Std.Async.TCP.Socket.Client) (bytes : ByteArray) : IO Unit := do
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send sock bytes)

def s1CloseSocket (sock : Std.Async.TCP.Socket.Client) : IO Unit := do
  try
    Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown sock)
  catch _error =>
    pure ()

def s1Connect (port : Nat) : IO Std.Async.TCP.Socket.Client := do
  let sock ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block
    (Std.Async.TCP.Socket.Client.connect sock (LeanIn.Runtime.loopback port.toUInt16))
  pure sock

def s1WithSocket {α : Type} (port : Nat)
    (action : Std.Async.TCP.Socket.Client → IO α) : IO α := do
  let sock ← s1Connect port
  let result : Except IO.Error α ←
    try
      let value ← action sock
      pure (.ok value)
    catch error =>
      pure (.error error)
  s1CloseSocket sock
  match result with
  | .ok value => pure value
  | .error error => throw error

partial def s1ReadToEndBytes (sock : Std.Async.TCP.Socket.Client)
    (acc : ByteArray := ByteArray.empty) : IO ByteArray := do
  match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? sock 65536) with
  | none => pure acc
  | some bytes => s1ReadToEndBytes sock (acc ++ bytes)

def s1KeepAliveRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

def s1MalformedRequest : ByteArray :=
  ("GET " ++ s1MalformedTarget
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\nContent-Length: 1\r\n\r\n").toUTF8

def s1CheckResponse (label : String) (response : S1ClientResponse)
    (expected : S1ResponseRef) : IO Bool :=
  match response with
  | .complete raw parsed => do
      let wireOk ← checkEqBytes
        s!"{label}: exact response bytes equal the check-owned reference bytes"
        expected.wire raw
      let lengthFields := s1HeaderFields parsed.headers "content-length"
      let connectionFields := s1HeaderFields parsed.headers "connection"
      let parsedOk :=
        parsed.statusCode == expected.response.status.code &&
        parsed.body == s1Body &&
        lengthFields.size == 1 &&
        (match lengthFields[0]? with
         | some field => field.value == toString s1Body.size
         | none => false) &&
        connectionFields.isEmpty
      let parsedCheck ← checkThat
        s!"{label}: parsed response status, body, Content-Length and reusable connection bind to the reference"
        s!"status {parsed.statusCode}, body {describeBytes parsed.body}, Content-Length fields {lengthFields.size}, Connection fields {connectionFields.size}"
        parsedOk
      pure (wireOk && parsedCheck)
  | .closed received detail => do
      reportFailure
        s!"{label}: exact response bytes equal the check-owned reference bytes"
        s!"no complete response: closed after {received} bytes: {detail}"
      pure false
  | .malformed detail => do
      reportFailure
        s!"{label}: exact response bytes equal the check-owned reference bytes" detail
      pure false

structure S1HandlerObservation where
  handlerLane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat) := none
  handlerWorker? : Option Nat := none
  handlerTid? : Option Nat := none
  warmupRuns : Nat := 0
  steadyEntries : Nat := 0
  barrierEntries : Nat := 0

structure S1WindowGates where
  s0Reached : Event
  s0Release : Event
  s1Reached : Event
  s1Release : Event

def s1UpdateObservation (state : Std.Mutex S1HandlerObservation)
    (f : S1HandlerObservation → S1HandlerObservation) : IO Unit :=
  state.atomically do
    let current ← (get : Std.AtomicT S1HandlerObservation IO S1HandlerObservation)
    set (f current)

def s1ReadObservation (state : Std.Mutex S1HandlerObservation) :
    IO S1HandlerObservation :=
  state.atomically do
    pure (← (get : Std.AtomicT S1HandlerObservation IO S1HandlerObservation))

def s1WindowHandler (observation : Std.Mutex S1HandlerObservation)
    (gates : S1WindowGates) (expected : S1ResponseRef)
    (warmupTarget firstSteadyTarget steadyTarget barrierTarget : String) :
    HttpServerLeanin.PinnedStreamingHandler Unit :=
  fun () request => do
    let target := request.head.target
    if target == warmupTarget then do
      let lane? ← pinnedLane?
      let worker? ← pinnedWorker?
      let tid ← pinnedIO tidNow
      let _ ← LeanIn.Runtime.PinnedConn.liftIO
        (s1UpdateObservation observation fun current =>
          { current with
            handlerLane? := lane?
            handlerWorker? := worker?
            handlerTid? := some tid
            warmupRuns := current.warmupRuns + 1 })
      pure expected.response
    else if target == firstSteadyTarget then do
      let _ ← LeanIn.Runtime.PinnedConn.liftIO do
        observation.atomically do
          let current ← (get : Std.AtomicT S1HandlerObservation IO S1HandlerObservation)
          set { current with steadyEntries := current.steadyEntries + 1 }
        Event.signal gates.s0Reached
        Event.wait gates.s0Release
      pure expected.response
    else if target == barrierTarget then do
      let _ ← LeanIn.Runtime.PinnedConn.liftIO do
        observation.atomically do
          let current ← (get : Std.AtomicT S1HandlerObservation IO S1HandlerObservation)
          set { current with barrierEntries := current.barrierEntries + 1 }
        Event.signal gates.s1Reached
        Event.wait gates.s1Release
      pure expected.response
    else
      pure expected.response

inductive S1RouteKind where
  | single
  | group

def s1RouteName : S1RouteKind → String
  | .single => "single"
  | .group => "group"

structure S1StartedRoute where
  kind : S1RouteKind
  executor : LeanIn.Runtime.Executor 256
  address : Std.Net.SocketAddress
  port : Nat
  serverTask : _root_.Task (Except IO.Error Unit)
  routeResultRef : IO.Ref (Option String)
  outerErrorRef : IO.Ref (Option String)
  failures : Std.Mutex (Array IO.Error)
  routeTid? : Option Nat

def s1StartRoute (kind : S1RouteKind) (handler : HttpServerLeanin.PinnedStreamingHandler Unit)
    (readControls : HttpServerLeanin.ReadControls := {})
    (executor? : Option (LeanIn.Runtime.Executor 256) := none) :
    IO (Except String S1StartedRoute) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    match executor? with
    | some existing => pure existing
    | none => LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let routeResultRef ← IO.mkRef (none : Option String)
  let outerErrorRef ← IO.mkRef (none : Option String)
  let routeTidRef ← IO.mkRef (none : Option Nat)
  let failures ← Std.Mutex.new (#[] : Array IO.Error)
  let recordFailure : IO.Error → IO Unit := fun error => do
    failures.atomically do
      let current ← (get : Std.AtomicT (Array IO.Error) IO (Array IO.Error))
      set (current.push error)
  let serverTask ← IO.asTask (do
      try
        match kind with
        | .single =>
            LeanIn.Runtime.withCarrierLoop fun loop => do
              routeTidRef.set (some (← IO.getTID).toNat)
              let outcome ← HttpServerLeanin.serveH1SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0)
                handler
                (count? := some 1)
                (announce := fun address _ => Announce.publish announce address)
                (onBodyFailure := recordFailure)
                (readControls := readControls)
              routeResultRef.set (some (match outcome with
                | .ok () => "ok"
                | .error failure =>
                    let text :=
                      match failure with
                      | .refused refusal =>
                          match refusal with
                          | .nonOwner => "refused nonOwner"
                          | .unregisteredThread => "refused unregisteredThread"
                          | .stoppedLane => "refused stoppedLane"
                      | .failed cause => errorText cause
                    s!"route error: {text}"))
        | .group =>
            routeTidRef.set (some (← IO.getTID).toNat)
            let (_carriers, outcome) ← HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor () 1
              (LeanIn.Runtime.loopback 0) handler
              (count? := some 1)
              (announce := fun address _ => Announce.publish announce address)
              (readControls := readControls)
            routeResultRef.set (some (match outcome with
              | .ok () => "ok"
              | .error error => errorText error))
      catch error =>
        outerErrorRef.set (some (toString error))
        Announce.fail announce error) _root_.Task.Priority.dedicated
  let _watch ← IO.asTask (do
      match ← IO.wait serverTask with
      | .ok () =>
          Announce.fail announce
            (IO.userError "the pinned route ended before announcing its address")
      | .error error => Announce.fail announce error) _root_.Task.Priority.dedicated
  match ← Announce.wait announce with
  | .error error =>
      try executor.stop catch _error => pure ()
      let _ ← IO.wait serverTask
      LeanIn.Runtime.Io.stop
      pure (.error (errorText error))
  | .ok address =>
      let routeTid? ← routeTidRef.get
      pure (.ok
        { kind := kind
          executor := executor
          address := address
          port := portOf address
          serverTask := serverTask
          routeResultRef := routeResultRef
          outerErrorRef := outerErrorRef
          failures := failures
          routeTid? := routeTid? })

def s1FinishRoute (started : S1StartedRoute) :
    IO (Except IO.Error String × Array IO.Error) := do
  let served ← IO.wait started.serverTask
  let routeResult? ← started.routeResultRef.get
  let outerError? ← started.outerErrorRef.get
  let failures ← started.failures.atomically do
    pure (← (get : Std.AtomicT (Array IO.Error) IO (Array IO.Error)))
  try started.executor.stop catch _error => pure ()
  LeanIn.Runtime.Io.stop
  let summary : Except IO.Error String :=
    match served with
    | .error error => .error error
    | .ok () =>
        match routeResult? with
        | some text =>
            if text == "ok" then .ok text else .error (IO.userError text)
        | none =>
            match outerError? with
            | some text => .error (IO.userError text)
            | none => .error (IO.userError "no route outcome was recorded")
  pure (summary, failures)

def s1CheckRouteOk (label : String) (summary : Except IO.Error String) : IO Bool :=
  match summary with
  | .ok _ => do
      IO.println s!"PASS {label}"
      pure true
  | .error error => do
      reportFailure label (errorText error)
      pure false

def s1CheckLoopbackAddress (label : String) (address : Std.Net.SocketAddress) : IO Bool :=
  match address with
  | .v4 bound =>
      checkThat label
        s!"observed address {toString bound.addr} and port {bound.port.toNat}"
        (bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0)
  | other =>
      checkThat label s!"observed {toString other}" false

def s1CheckHandlerObservation (label : String) (started : S1StartedRoute)
    (observation : S1HandlerObservation) : IO Bool := do
  let token := LeanIn.Sched.Executor.ownerToken started.executor
  let mut ok := true
  ok := (← checkThat s!"{label}: handler observed the route's owner lane at worker 0"
    s!"observed lane {optText (fun pair => s!"worker-{pair.2}") observation.handlerLane?}"
    (laneMatches token observation.handlerLane? 0)) && ok
  ok := (← checkThat s!"{label}: handler observed worker 0"
    s!"observed worker? {optNatText observation.handlerWorker?}"
    (observation.handlerWorker? == some 0)) && ok
  match observation.handlerTid? with
  | none =>
      ok := (← checkThat s!"{label}: handler observed its thread identity"
        "no handler thread identity was recorded" false) && ok
  | some tid =>
      match started.kind with
      | .single =>
          match started.routeTid? with
          | some routeTid =>
              ok := (← checkThat s!"{label}: handler thread identity equals the route calling thread"
                s!"handler TID {tid}, route thread TID {routeTid}"
                (tid == routeTid)) && ok
          | none =>
              ok := (← checkThat s!"{label}: handler observed its thread identity"
                "no route thread identity was recorded" false) && ok
      | .group =>
          let tids ← metricTids started.executor
          match metricTidAt tids 0 with
          | some carrierTid =>
              ok := (← checkThat s!"{label}: handler thread identity equals the worker-0 carrier thread"
                s!"handler TID {tid}, worker-0 carrier TID {carrierTid}"
                (tid == carrierTid)) && ok
          | none =>
              ok := (← checkThat s!"{label}: handler thread identity equals the worker-0 carrier thread"
                s!"no worker-0 carrier TID was reported (handler TID {tid})" false) && ok
  pure ok

structure S1WindowOutcome where
  warmup : Option S1ClientResponse := none
  steady : Array S1ClientResponse := #[]
  barrier : Option S1ClientResponse := none
  error : Option String := none

def s1WindowClient (port : Nat) (requests : Nat) : IO S1WindowOutcome := do
  let mut outcome : S1WindowOutcome := {}
  try
    let sock ← s1Connect port
    try
      s1SendBytes sock (s1KeepAliveRequest s1WarmupTarget)
      let warmup ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
        ByteArray.empty ByteArray.empty 0
      outcome := { outcome with warmup := some warmup }
      let mut steady : Array S1ClientResponse := #[]
      s1SendBytes sock (s1KeepAliveRequest s1FirstSteadyTarget)
      let firstResponse ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
        ByteArray.empty ByteArray.empty 0
      steady := steady.push firstResponse
      for _ in List.range (requests - 1) do
        s1SendBytes sock (s1KeepAliveRequest s1SteadyTarget)
        let response ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
          ByteArray.empty ByteArray.empty 0
        steady := steady.push response
      outcome := { outcome with steady := steady }
      s1SendBytes sock (s1KeepAliveRequest s1BarrierTarget)
      let barrier ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
        ByteArray.empty ByteArray.empty 0
      outcome := { outcome with barrier := some barrier }
    finally
      s1CloseSocket sock
  catch error =>
    outcome := { outcome with error := some (toString error) }
  pure outcome

def s1CheckSteadyResponses (label : String) (responses : Array S1ClientResponse)
    (expected : S1ResponseRef) : IO Bool := do
  let mut ok := true
  let mut index := 0
  for response in responses.toList do
    index := index + 1
    ok := (← s1CheckResponse s!"{label} {index}" response expected) && ok
  ok := (← checkEqNat s!"{label}: steady-state response count" s1SteadyRequests responses.size) && ok
  pure ok

def s1RunWindowScenario (kind : S1RouteKind) : IO Bool := do
  let label := s!"s1-pinned-streaming-owner-lane-fast-path {s1RouteName kind}"
  try
    let expected ← s1MakeResponse s1Body
    let observation ← Std.Mutex.new ({} : S1HandlerObservation)
    let s0Reached ← Event.new
    let s0Release ← Event.new
    let s1Reached ← Event.new
    let s1Release ← Event.new
    let gates : S1WindowGates :=
      { s0Reached := s0Reached, s0Release := s0Release,
        s1Reached := s1Reached, s1Release := s1Release }
    let handler := s1WindowHandler observation gates expected
      s1WarmupTarget s1FirstSteadyTarget s1SteadyTarget s1BarrierTarget
    match ← s1StartRoute kind handler with
    | .error detail =>
        reportFailure s!"{label}: the public route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        ok := (← s1CheckLoopbackAddress
          s!"{label}: announced route address is IPv4 loopback with a nonzero port"
          started.address) && ok
        let clientTask ← IO.asTask (s1WindowClient started.port s1SteadyRequests)
          _root_.Task.Priority.dedicated
        Event.wait gates.s0Reached
        let snapshot0 ← LeanIn.Sched.Executor.snapshot started.executor
        Event.signal gates.s0Release
        Event.wait gates.s1Reached
        let snapshot1 ← LeanIn.Sched.Executor.snapshot started.executor
        Event.signal gates.s1Release
        let clientOutcome ←
          match ← IO.wait clientTask with
          | .ok outcome => pure outcome
          | .error error =>
              pure { ({} : S1WindowOutcome) with error := some (toString error) }
        let (routeSummary, failures) ← s1FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        match kind with
        | .single =>
            ok := (← checkThat s!"{label}: onBodyFailure received no connection failure"
              s!"{failures.size} failure(s) reported" failures.isEmpty) && ok
        | .group => pure ()
        let observed ← s1ReadObservation observation
        ok := (← s1CheckHandlerObservation label started observed) && ok
        match clientOutcome.error with
        | some detail =>
            ok := (← checkThat s!"{label}: the loopback client completed the keep-alive exchange"
              detail false) && ok
        | none => do
            match clientOutcome.warmup with
            | some warmup =>
                ok := (← s1CheckResponse s!"{label}: warm-up response" warmup expected) && ok
            | none =>
                ok := (← checkThat s!"{label}: warm-up response"
                  "no warm-up response was recorded" false) && ok
            ok := (← s1CheckSteadyResponses s!"{label}: steady-state response"
              clientOutcome.steady expected) && ok
            match clientOutcome.barrier with
            | some barrier =>
                ok := (← s1CheckResponse s!"{label}: barrier response" barrier expected) && ok
            | none =>
                ok := (← checkThat s!"{label}: barrier response"
                  "no barrier response was recorded" false) && ok
        let takenBefore := s1SumNat snapshot0.pinnedTaken
        let takenAfter := s1SumNat snapshot1.pinnedTaken
        let takenDelta := takenAfter - takenBefore
        let bound := 2 * s1SteadyRequests
        ok := (← checkThat
          s!"{label}: pinnedBroadcasts delta across the steady-state window is zero"
          s!"pinnedBroadcasts before {snapshot0.pinnedBroadcasts}, after {snapshot1.pinnedBroadcasts}, delta {snapshot1.pinnedBroadcasts - snapshot0.pinnedBroadcasts}"
          (snapshot1.pinnedBroadcasts == snapshot0.pinnedBroadcasts)) && ok
        ok := (← checkThat
          s!"{label}: pinnedTaken delta across {s1SteadyRequests} steady-state requests is bounded by 2 per request (observed delta {takenDelta}, bound {bound})"
          s!"pinnedTaken before {snapshot0.pinnedTaken}, after {snapshot1.pinnedTaken}, delta {takenDelta}, bound {bound}"
          (takenDelta <= bound)) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the scenario completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

structure S1ArmCounter where
  state : Std.Mutex Nat
  cv : Std.Condvar

def S1ArmCounter.new : IO S1ArmCounter := do
  let state ← Std.Mutex.new 0
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def S1ArmCounter.bump (counter : S1ArmCounter) : IO Unit :=
  counter.state.atomically do
    set ((← get) + 1)
    counter.cv.notifyAll

def S1ArmCounter.waitAbove (counter : S1ArmCounter) (before : Nat) : IO Unit :=
  counter.state.atomicallyOnce counter.cv
    (pred := do return (← get) > before)
    (k := pure ())

def s1RecordingClock (base : LeanIn.Runtime.Clock) (arms : S1ArmCounter) :
    LeanIn.Runtime.Clock :=
  { base with
    schedule := fun delay cancel fire => do
      base.schedule delay cancel fire
      arms.bump
    scheduleCancel := fun delay cancel fire onCancel => do
      let retire ← base.scheduleCancel delay cancel fire onCancel
      arms.bump
      pure retire }

def s1NewStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def s1FireStop (stop : LeanIn.Task.Task Unit) : IO Unit :=
  LeanIn.Task.Cancel.cancel stop.token

def s1CheckExactFailure (label expectedMessage : String)
    (failures : Array IO.Error) : IO Bool :=
  match failures.toList with
  | [failure] =>
      checkThat label
        s!"expected {reprStr expectedMessage}, got {reprStr (errorText failure)}"
        (errorText failure == expectedMessage)
  | other =>
      checkThat label
        s!"expected exactly one failure {reprStr expectedMessage}, got {other.length} failure(s)"
        false

def s1CountingHandler (called : IO.Ref Nat) (expected : S1ResponseRef) :
    HttpServerLeanin.PinnedStreamingHandler Unit :=
  fun () _ => do
    let _ ← LeanIn.Runtime.PinnedConn.liftIO (called.modify fun count => count + 1)
    pure expected.response

def s1CheckControlCalledZero (label : String) (called : IO.Ref Nat) : IO Bool := do
  let count ← called.get
  checkEqNat s!"{label}: the refused or closed connection invokes no handler" 0 count

def s1CheckControlRouteOutcome (label : String) (kind : S1RouteKind)
    (expectedMessage : String) (summary : Except IO.Error String) : IO Bool :=
  match kind with
  | .single => s1CheckRouteOk s!"{label}: public route returns .ok ()" summary
  | .group =>
      match summary with
      | .ok _ =>
          checkThat s!"{label}: public route returns the existing error outcome"
            s!"expected route error {reprStr expectedMessage}, got ok" false
      | .error error =>
          checkThat s!"{label}: public route returns the existing error outcome"
            s!"expected route error {reprStr expectedMessage}, got {reprStr (errorText error)}"
            (errorText error == expectedMessage)

def s1RunDeadlineControl (kind : S1RouteKind) : IO Bool := do
  let label := s!"s1-pinned-streaming-fast-path-controls {s1RouteName kind} deadline"
  try
    let expected ← s1MakeResponse s1Body
    let called ← IO.mkRef (0 : Nat)
    let handler := s1CountingHandler called expected
    let harnessClock ← LeanIn.Runtime.HarnessClock.new
    let clockExecutor ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
    let baseClock := LeanIn.Runtime.HarnessClock.clockWithWake harnessClock
      (LeanIn.Runtime.sharedPush clockExecutor)
    let arms ← S1ArmCounter.new
    let clock := s1RecordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset :=
      Std.Time.Millisecond.Offset.ofNat s1ReadDeadlineMs
    let readControls : HttpServerLeanin.ReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    match ← s1StartRoute kind handler readControls (executor? := some clockExecutor) with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => do
          arms.waitAbove 0
          let _ ← LeanIn.Runtime.HarnessClock.advance harnessClock
          s1ReadToEndBytes sock
        let (routeSummary, failures) ← s1FinishRoute started
        ok := (← s1CheckControlRouteOutcome label kind
          "the request head read expired" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: the expired head-read deadline closes with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        match kind with
        | .single =>
            ok := (← s1CheckExactFailure
              s!"{label}: onBodyFailure receives the exact expired error once"
              "the request head read expired" failures) && ok
        | .group => pure ()
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s1RunStopControl (kind : S1RouteKind) : IO Bool := do
  let label := s!"s1-pinned-streaming-fast-path-controls {s1RouteName kind} pre-fired-stop"
  try
    let expected ← s1MakeResponse s1Body
    let called ← IO.mkRef (0 : Nat)
    let handler := s1CountingHandler called expected
    let stop ← s1NewStop
    s1FireStop stop
    let readControls : HttpServerLeanin.ReadControls := { stop? := some stop }
    match ← s1StartRoute kind handler readControls with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => s1ReadToEndBytes sock
        let (routeSummary, failures) ← s1FinishRoute started
        ok := (← s1CheckControlRouteOutcome label kind
          "the request head read was stopped" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: the pre-fired stop closes with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        match kind with
        | .single =>
            ok := (← s1CheckExactFailure
              s!"{label}: onBodyFailure receives the exact stopped error once"
              "the request head read was stopped" failures) && ok
        | .group => pure ()
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s1RunHalfCloseControl (kind : S1RouteKind) : IO Bool := do
  let label := s!"s1-pinned-streaming-fast-path-controls {s1RouteName kind} peer-half-close"
  try
    let expected ← s1MakeResponse s1Body
    let called ← IO.mkRef (0 : Nat)
    let handler := s1CountingHandler called expected
    match ← s1StartRoute kind handler with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => do
          Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown sock)
          s1ReadToEndBytes sock
        let (routeSummary, failures) ← s1FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: a peer close before any request ends the connection with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        match kind with
        | .single =>
            ok := (← checkThat s!"{label}: onBodyFailure receives no connection failure"
              s!"{failures.size} failure(s) reported" failures.isEmpty) && ok
        | .group => pure ()
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s1RunMalformedControl (kind : S1RouteKind) : IO Bool := do
  let label := s!"s1-pinned-streaming-fast-path-controls {s1RouteName kind} malformed-framing-refusal"
  try
    let expected ← s1MakeResponse s1Body
    let expectedRefusalWire ← s1MakeRefusalWire
    let called ← IO.mkRef (0 : Nat)
    let handler := s1CountingHandler called expected
    match ← s1StartRoute kind handler with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let (response, trailing) ← s1WithSocket started.port fun sock => do
          s1SendBytes sock s1MalformedRequest
          let response ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
            ByteArray.empty ByteArray.empty 0
          let trailing ← s1ReadToEndBytes sock
          pure (response, trailing)
        let (routeSummary, failures) ← s1FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: the framing refusal closes after the refusal with no trailing bytes"
          ByteArray.empty trailing) && ok
        match response with
        | .complete raw parsed => do
            ok := (← checkEqBytes
              s!"{label}: the framing refusal writes the exact check-owned refusal bytes"
              expectedRefusalWire raw) && ok
            let contentLengthFields := s1HeaderFields parsed.headers "content-length"
            let connectionFields := s1HeaderFields parsed.headers "connection"
            let refusedOk :=
              parsed.statusCode == 400 &&
              parsed.body.isEmpty &&
              contentLengthFields.size == 1 &&
              (match contentLengthFields[0]? with
               | some field => field.value == "0"
               | none => false) &&
              connectionFields.size == 1 &&
              (match connectionFields[0]? with
               | some field => field.value == "close"
               | none => false)
            ok := (← checkThat
              s!"{label}: the refusal parses to status 400 with no body, one zero Content-Length and one Connection: close"
              s!"status {parsed.statusCode}, body {describeBytes parsed.body}, Content-Length fields {contentLengthFields.size}, Connection fields {connectionFields.size}"
              refusedOk) && ok
        | .closed received detail =>
            ok := (← checkThat s!"{label}: the framing refusal response parses"
              s!"no complete response: closed after {received} bytes: {detail}" false) && ok
        | .malformed detail =>
            ok := (← checkThat s!"{label}: the framing refusal response parses" detail false) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        match kind with
        | .single =>
            ok := (← checkThat s!"{label}: onBodyFailure receives no connection failure"
              s!"{failures.size} failure(s) reported" failures.isEmpty) && ok
        | .group => pure ()
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s1RunControls (kind : S1RouteKind) : IO Bool := do
  let mut ok := true
  ok := (← s1RunDeadlineControl kind) && ok
  ok := (← s1RunStopControl kind) && ok
  ok := (← s1RunHalfCloseControl kind) && ok
  ok := (← s1RunMalformedControl kind) && ok
  pure ok

/-! ## Scenario `s3-pinned-buffered-owner-lane-fast-path` -/

def s3Body : ByteArray := "s3-pinned-buffered-response-body-exact".toUTF8
def s3PostBody : ByteArray := "s3-buffered-request-body-exact".toUTF8
def s3WarmupTarget : String := "/s3/warmup"
def s3FirstSteadyTarget : String := "/s3/first-steady"
def s3SteadyTarget : String := "/s3/steady"
def s3BarrierTarget : String := "/s3/barrier"
def s3MalformedTarget : String := "/s3/malformed"
def s3PostTarget : String := "/s3/post-body"
def s3ErrorTarget : String := "/s3/handler-error"
def s3SteadyRequests : Nat := 8
def s3ReadDeadlineMs : Nat := 50
def s3HandlerErrorMessage : String := "s3-buffered-handler-failure"

structure S3ResponseRef where
  response : Http.Server.Response
  body : ByteArray
  wire : ByteArray

def s3MakeResponse (body : ByteArray) : IO S3ResponseRef := do
  let contentLength ← s1ContentLengthHeader (toString body.size)
  let response : Http.Server.Response :=
    { status := { code := 200 }, headers := #[contentLength],
      body := some (Http.BodySource.ofBytes body) }
  match Http.H1.encodeResponseHead response.status response.headers response.version "" with
  | .error error =>
      throw (IO.userError s!"the check's reference response head does not encode: {repr error}")
  | .ok head =>
      pure { response := response, body := body, wire := head ++ body }

def s3CheckResponse (label : String) (response : S1ClientResponse)
    (expected : S3ResponseRef) : IO Bool :=
  match response with
  | .complete raw parsed => do
      let wireOk ← checkEqBytes
        s!"{label}: exact response bytes equal the check-owned reference bytes"
        expected.wire raw
      let lengthFields := s1HeaderFields parsed.headers "content-length"
      let connectionFields := s1HeaderFields parsed.headers "connection"
      let parsedOk :=
        parsed.statusCode == expected.response.status.code &&
        parsed.body == expected.body &&
        lengthFields.size == 1 &&
        (match lengthFields[0]? with
         | some field => field.value == toString expected.body.size
         | none => false) &&
        connectionFields.isEmpty
      let parsedCheck ← checkThat
        s!"{label}: parsed response status, body, Content-Length and reusable connection bind to the reference"
        s!"status {parsed.statusCode}, body {describeBytes parsed.body}, Content-Length fields {lengthFields.size}, Connection fields {connectionFields.size}"
        parsedOk
      pure (wireOk && parsedCheck)
  | .closed received detail => do
      reportFailure
        s!"{label}: exact response bytes equal the check-owned reference bytes"
        s!"no complete response: closed after {received} bytes: {detail}"
      pure false
  | .malformed detail => do
      reportFailure
        s!"{label}: exact response bytes equal the check-owned reference bytes" detail
      pure false

def s3CheckSteadyResponses (label : String) (responses : Array S1ClientResponse)
    (expected : S3ResponseRef) : IO Bool := do
  let mut ok := true
  let mut index := 0
  for response in responses.toList do
    index := index + 1
    ok := (← s3CheckResponse s!"{label} {index}" response expected) && ok
  ok := (← checkEqNat s!"{label}: steady-state response count" s3SteadyRequests responses.size) && ok
  pure ok

def s3KeepAliveRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

def s3MalformedRequest : ByteArray :=
  ("GET " ++ s3MalformedTarget
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\nContent-Length: 1\r\n\r\n").toUTF8

def s3PostRequest (target : String) (body : ByteArray) : ByteArray :=
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString body.size ++ "\r\n\r\n").toUTF8 ++ body)

def s3ObserveWarmup (observation : Std.Mutex S1HandlerObservation)
    (lane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat))
    (worker? : Option Nat) (tid : Nat) : IO Unit :=
  s1UpdateObservation observation fun current =>
    { current with
      handlerLane? := lane?
      handlerWorker? := worker?
      handlerTid? := some tid
      warmupRuns := current.warmupRuns + 1 }

def s3EnterFirstSteady (observation : Std.Mutex S1HandlerObservation)
    (gates : S1WindowGates) : IO Unit := do
  s1UpdateObservation observation fun current =>
    { current with steadyEntries := current.steadyEntries + 1 }
  Event.signal gates.s0Reached
  Event.wait gates.s0Release

def s3EnterBarrier (observation : Std.Mutex S1HandlerObservation)
    (gates : S1WindowGates) : IO Unit := do
  s1UpdateObservation observation fun current =>
    { current with barrierEntries := current.barrierEntries + 1 }
  Event.signal gates.s1Reached
  Event.wait gates.s1Release

def s3WindowHandler (observation : Std.Mutex S1HandlerObservation)
    (gates : S1WindowGates) (expected : S3ResponseRef)
    (warmupTarget firstSteadyTarget barrierTarget : String) :
    HttpServerLeanin.BufferedHandler Unit :=
  fun () request => do
    let target := request.head.target
    if target == warmupTarget then do
      let lane? ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.currentOwnerLane?
      let worker? ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.worker?
      let tid ← (monadLift tidNow : LeanIn.Task.EAsync IO.Error Nat)
      let _ ← (monadLift (s3ObserveWarmup observation lane? worker? tid) :
        LeanIn.Task.EAsync IO.Error Unit)
      pure expected.response
    else if target == firstSteadyTarget then do
      let _ ← (monadLift (s3EnterFirstSteady observation gates) :
        LeanIn.Task.EAsync IO.Error Unit)
      pure expected.response
    else if target == barrierTarget then do
      let _ ← (monadLift (s3EnterBarrier observation gates) :
        LeanIn.Task.EAsync IO.Error Unit)
      pure expected.response
    else
      pure expected.response

structure S3StartedRoute where
  executor : LeanIn.Runtime.Executor 256
  address : Std.Net.SocketAddress
  port : Nat
  serverTask : _root_.Task (Except IO.Error Unit)
  routeResultRef : IO.Ref (Option String)
  outerErrorRef : IO.Ref (Option String)
  failures : Std.Mutex (Array IO.Error)
  carriersRef : IO.Ref (Option (LeanIn.Runtime.Carriers 256))

def s3StartRoute (handler : HttpServerLeanin.BufferedHandler Unit)
    (readControls : HttpServerLeanin.ReadControls := {})
    (executor? : Option (LeanIn.Runtime.Executor 256) := none) :
    IO (Except String S3StartedRoute) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    match executor? with
    | some existing => pure existing
    | none => LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let routeResultRef ← IO.mkRef (none : Option String)
  let outerErrorRef ← IO.mkRef (none : Option String)
  let carriersRef ← IO.mkRef (none : Option (LeanIn.Runtime.Carriers 256))
  let failures ← Std.Mutex.new (#[] : Array IO.Error)
  let recordFailure : IO.Error → IO Unit := fun error => do
    failures.atomically do
      let current ← (get : Std.AtomicT (Array IO.Error) IO (Array IO.Error))
      set (current.push error)
  let serverTask ← IO.asTask (do
      try
        let (carriers, outcome) ←
          HttpServerLeanin.serveH1CarrierGroupPinnedBuffered executor () 1
            (LeanIn.Runtime.loopback 0) handler
            (count? := some 1)
            (announce := fun address _ => Announce.publish announce address)
            (onBodyFailure := recordFailure)
            (readControls := readControls)
        carriersRef.set (some carriers)
        routeResultRef.set (some (match outcome with
          | .ok () => "ok"
          | .error error => errorText error))
      catch error =>
        outerErrorRef.set (some (toString error))
        Announce.fail announce error) _root_.Task.Priority.dedicated
  let _watch ← IO.asTask (do
      match ← IO.wait serverTask with
      | .ok () =>
          Announce.fail announce
            (IO.userError "the pinned buffered route ended before announcing its address")
      | .error error => Announce.fail announce error) _root_.Task.Priority.dedicated
  match ← Announce.wait announce with
  | .error error =>
      try executor.stop catch _error => pure ()
      let _ ← IO.wait serverTask
      LeanIn.Runtime.Io.stop
      pure (.error (errorText error))
  | .ok address =>
      pure (.ok
        { executor := executor
          address := address
          port := portOf address
          serverTask := serverTask
          routeResultRef := routeResultRef
          outerErrorRef := outerErrorRef
          failures := failures
          carriersRef := carriersRef })

def s3FinishRoute (started : S3StartedRoute) :
    IO (Except IO.Error String × Array IO.Error) := do
  let served ← IO.wait started.serverTask
  let routeResult? ← started.routeResultRef.get
  let outerError? ← started.outerErrorRef.get
  let failures ← started.failures.atomically do
    pure (← (get : Std.AtomicT (Array IO.Error) IO (Array IO.Error)))
  try started.executor.stop catch _error => pure ()
  match ← started.carriersRef.get with
  | some carriers =>
      try finishCarriers carriers catch _error => pure ()
  | none => pure ()
  LeanIn.Runtime.Io.stop
  let summary : Except IO.Error String :=
    match served with
    | .error error => .error error
    | .ok () =>
        match routeResult? with
        | some text =>
            if text == "ok" then .ok text else .error (IO.userError text)
        | none =>
            match outerError? with
            | some text => .error (IO.userError text)
            | none => .error (IO.userError "no route outcome was recorded")
  pure (summary, failures)

def s3CheckHandlerObservation (label : String) (started : S3StartedRoute)
    (observation : S1HandlerObservation) : IO Bool := do
  let token := LeanIn.Sched.Executor.ownerToken started.executor
  let mut ok := true
  ok := (← checkThat s!"{label}: handler observed the route's owner lane at worker 0"
    s!"observed lane {optText (fun pair => s!"worker-{pair.2}") observation.handlerLane?}"
    (laneMatches token observation.handlerLane? 0)) && ok
  ok := (← checkThat s!"{label}: handler observed worker 0"
    s!"observed worker? {optNatText observation.handlerWorker?}"
    (observation.handlerWorker? == some 0)) && ok
  match observation.handlerTid? with
  | none =>
      ok := (← checkThat s!"{label}: handler observed its thread identity"
        "no handler thread identity was recorded" false) && ok
  | some tid =>
      let tids ← metricTids started.executor
      match metricTidAt tids 0 with
      | some carrierTid =>
          ok := (← checkThat s!"{label}: handler thread identity equals the worker-0 carrier thread"
            s!"handler TID {tid}, worker-0 carrier TID {carrierTid}"
            (tid == carrierTid)) && ok
      | none =>
          ok := (← checkThat s!"{label}: handler thread identity equals the worker-0 carrier thread"
            s!"no worker-0 carrier TID was reported (handler TID {tid})" false) && ok
  pure ok

def s3WindowClient (port : Nat) (requests : Nat) : IO S1WindowOutcome := do
  let mut outcome : S1WindowOutcome := {}
  try
    let sock ← s1Connect port
    try
      s1SendBytes sock (s3KeepAliveRequest s3WarmupTarget)
      let warmup ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
        ByteArray.empty ByteArray.empty 0
      outcome := { outcome with warmup := some warmup }
      let mut steady : Array S1ClientResponse := #[]
      s1SendBytes sock (s3KeepAliveRequest s3FirstSteadyTarget)
      let firstResponse ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
        ByteArray.empty ByteArray.empty 0
      steady := steady.push firstResponse
      for _ in List.range (requests - 1) do
        s1SendBytes sock (s3KeepAliveRequest s3SteadyTarget)
        let response ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
          ByteArray.empty ByteArray.empty 0
        steady := steady.push response
      outcome := { outcome with steady := steady }
      s1SendBytes sock (s3KeepAliveRequest s3BarrierTarget)
      let barrier ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
        ByteArray.empty ByteArray.empty 0
      outcome := { outcome with barrier := some barrier }
    finally
      s1CloseSocket sock
  catch error =>
    outcome := { outcome with error := some (toString error) }
  pure outcome

def s3RunWindowScenario : IO Bool := do
  let label := "s3-pinned-buffered-owner-lane-fast-path sequential-empty-buffer"
  try
    let expected ← s3MakeResponse s3Body
    let observation ← Std.Mutex.new ({} : S1HandlerObservation)
    let s0Reached ← Event.new
    let s0Release ← Event.new
    let s1Reached ← Event.new
    let s1Release ← Event.new
    let gates : S1WindowGates :=
      { s0Reached := s0Reached, s0Release := s0Release,
        s1Reached := s1Reached, s1Release := s1Release }
    let handler := s3WindowHandler observation gates expected
      s3WarmupTarget s3FirstSteadyTarget s3BarrierTarget
    match ← s3StartRoute handler with
    | .error detail =>
        reportFailure s!"{label}: the public route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        ok := (← s1CheckLoopbackAddress
          s!"{label}: announced route address is IPv4 loopback with a nonzero port"
          started.address) && ok
        let clientTask ← IO.asTask (s3WindowClient started.port s3SteadyRequests)
          _root_.Task.Priority.dedicated
        Event.wait gates.s0Reached
        let snapshot0 ← LeanIn.Sched.Executor.snapshot started.executor
        Event.signal gates.s0Release
        Event.wait gates.s1Reached
        let snapshot1 ← LeanIn.Sched.Executor.snapshot started.executor
        Event.signal gates.s1Release
        let clientOutcome ←
          match ← IO.wait clientTask with
          | .ok outcome => pure outcome
          | .error error =>
              pure { ({} : S1WindowOutcome) with error := some (toString error) }
        let (routeSummary, failures) ← s3FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        ok := (← checkThat s!"{label}: onBodyFailure received no connection failure"
          s!"{failures.size} failure(s) reported" failures.isEmpty) && ok
        let observed ← s1ReadObservation observation
        ok := (← s3CheckHandlerObservation label started observed) && ok
        match clientOutcome.error with
        | some detail =>
            ok := (← checkThat s!"{label}: the loopback client completed the keep-alive exchange"
              detail false) && ok
        | none => do
            match clientOutcome.warmup with
            | some warmup =>
                ok := (← s3CheckResponse s!"{label}: warm-up response" warmup expected) && ok
            | none =>
                ok := (← checkThat s!"{label}: warm-up response"
                  "no warm-up response was recorded" false) && ok
            ok := (← s3CheckSteadyResponses s!"{label}: steady-state response"
              clientOutcome.steady expected) && ok
            match clientOutcome.barrier with
            | some barrier =>
                ok := (← s3CheckResponse s!"{label}: barrier response" barrier expected) && ok
            | none =>
                ok := (← checkThat s!"{label}: barrier response"
                  "no barrier response was recorded" false) && ok
        let takenBefore := s1SumNat snapshot0.pinnedTaken
        let takenAfter := s1SumNat snapshot1.pinnedTaken
        let takenDelta := takenAfter - takenBefore
        let bound := 2 * s3SteadyRequests
        ok := (← checkThat
          s!"{label}: pinnedBroadcasts delta across the steady-state window is zero"
          s!"pinnedBroadcasts before {snapshot0.pinnedBroadcasts}, after {snapshot1.pinnedBroadcasts}, delta {snapshot1.pinnedBroadcasts - snapshot0.pinnedBroadcasts}"
          (snapshot1.pinnedBroadcasts == snapshot0.pinnedBroadcasts)) && ok
        ok := (← checkThat
          s!"{label}: pinnedTaken delta across {s3SteadyRequests} steady-state requests is bounded by 2 per request (observed delta {takenDelta}, bound {bound})"
          s!"pinnedTaken before {snapshot0.pinnedTaken}, after {snapshot1.pinnedTaken}, delta {takenDelta}, bound {bound}"
          (takenDelta <= bound)) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the scenario completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

/-! ## S3 same-run controls -/

def s3Bump (called : IO.Ref Nat) : IO Unit :=
  called.modify fun count => count + 1

def s3CountingHandler (called : IO.Ref Nat) (expected : S3ResponseRef) :
    HttpServerLeanin.BufferedHandler Unit :=
  fun () _request => do
    let _ ← (monadLift (s3Bump called) : LeanIn.Task.EAsync IO.Error Unit)
    pure expected.response

def s3ErrorHandler (called : IO.Ref Nat) (message : String) :
    HttpServerLeanin.BufferedHandler Unit :=
  fun () _request => do
    let _ ← (monadLift (s3Bump called) : LeanIn.Task.EAsync IO.Error Unit)
    throw (IO.userError message)

def s3RunHalfCloseControl : IO Bool := do
  let label := "s3-pinned-buffered-fast-path-controls peer-half-close"
  try
    let expected ← s3MakeResponse s3Body
    let called ← IO.mkRef (0 : Nat)
    let handler := s3CountingHandler called expected
    match ← s3StartRoute handler with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => do
          Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown sock)
          s1ReadToEndBytes sock
        let (routeSummary, failures) ← s3FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: a peer close before any request ends the connection with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        ok := (← checkThat s!"{label}: onBodyFailure receives no connection failure"
          s!"{failures.size} failure(s) reported" failures.isEmpty) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s3RunMalformedControl : IO Bool := do
  let label := "s3-pinned-buffered-fast-path-controls malformed-framing-refusal"
  try
    let expected ← s3MakeResponse s3Body
    let expectedRefusalWire ← s1MakeRefusalWire
    let called ← IO.mkRef (0 : Nat)
    let handler := s3CountingHandler called expected
    match ← s3StartRoute handler with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let (response, trailing) ← s1WithSocket started.port fun sock => do
          s1SendBytes sock s3MalformedRequest
          let response ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
            ByteArray.empty ByteArray.empty 0
          let trailing ← s1ReadToEndBytes sock
          pure (response, trailing)
        let (routeSummary, failures) ← s3FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: the framing refusal closes after the refusal with no trailing bytes"
          ByteArray.empty trailing) && ok
        match response with
        | .complete raw parsed => do
            ok := (← checkEqBytes
              s!"{label}: the framing refusal writes the exact check-owned refusal bytes"
              expectedRefusalWire raw) && ok
            let contentLengthFields := s1HeaderFields parsed.headers "content-length"
            let connectionFields := s1HeaderFields parsed.headers "connection"
            let refusedOk :=
              parsed.statusCode == 400 &&
              parsed.body.isEmpty &&
              contentLengthFields.size == 1 &&
              (match contentLengthFields[0]? with
               | some field => field.value == "0"
               | none => false) &&
              connectionFields.size == 1 &&
              (match connectionFields[0]? with
               | some field => field.value == "close"
               | none => false)
            ok := (← checkThat
              s!"{label}: the refusal parses to status 400 with no body, one zero Content-Length and one Connection: close"
              s!"status {parsed.statusCode}, body {describeBytes parsed.body}, Content-Length fields {contentLengthFields.size}, Connection fields {connectionFields.size}"
              refusedOk) && ok
        | .closed received detail =>
            ok := (← checkThat s!"{label}: the framing refusal response parses"
              s!"no complete response: closed after {received} bytes: {detail}" false) && ok
        | .malformed detail =>
            ok := (← checkThat s!"{label}: the framing refusal response parses" detail false) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        ok := (← checkThat s!"{label}: onBodyFailure receives no connection failure"
          s!"{failures.size} failure(s) reported" failures.isEmpty) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

structure S3BodyObservation where
  body : ByteArray := ByteArray.empty
  ended : Bool := false

def s3RecordBodyObservation (state : Std.Mutex S3BodyObservation)
    (body : ByteArray) (ended : Bool) : IO Unit :=
  state.atomically do
    set ({ body := body, ended := ended } : S3BodyObservation)

def s3BodyControlHandler (state : Std.Mutex S3BodyObservation)
    (expected : S3ResponseRef) : HttpServerLeanin.BufferedHandler Unit :=
  fun () request => do
    let mut body := ByteArray.empty
    let mut ended := false
    while !ended do
      let read : Http.BodyRead ←
        (monadLift request.body.next : LeanIn.Task.EAsync IO.Error Http.BodyRead)
      match read with
      | .piece piece => body := body ++ piece
      | .end => ended := true
      | .error detail =>
          throw (IO.userError s!"the check's buffered request-body read failed: {detail}")
    let _ ← (monadLift (s3RecordBodyObservation state body ended) :
      LeanIn.Task.EAsync IO.Error Unit)
    pure expected.response

def s3RunBodyControl : IO Bool := do
  let label := "s3-pinned-buffered-fast-path-controls bodyful-post-buffered-body"
  try
    let expected ← s3MakeResponse s3Body
    let observation ← Std.Mutex.new ({} : S3BodyObservation)
    let handler := s3BodyControlHandler observation expected
    match ← s3StartRoute handler with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let response ← s1WithSocket started.port fun sock => do
          s1SendBytes sock (s3PostRequest s3PostTarget s3PostBody)
          let response ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
            ByteArray.empty ByteArray.empty 0
          pure response
        let (routeSummary, failures) ← s3FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        ok := (← s3CheckResponse s!"{label}: response" response expected) && ok
        let observed ← observation.atomically do
          pure (← (get : Std.AtomicT S3BodyObservation IO S3BodyObservation))
        ok := (← checkThat s!"{label}: the buffered handler received the exact complete request body"
          s!"observed {describeBytes observed.body}, ended {observed.ended}"
          (observed.body == s3PostBody && observed.ended)) && ok
        ok := (← checkThat s!"{label}: onBodyFailure receives no connection failure"
          s!"{failures.size} failure(s) reported" failures.isEmpty) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s3RunErrorContainmentControl : IO Bool := do
  let label := "s3-pinned-buffered-fast-path-controls handler-error-containment"
  try
    let called ← IO.mkRef (0 : Nat)
    let handler := s3ErrorHandler called s3HandlerErrorMessage
    match ← s3StartRoute handler with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => do
          s1SendBytes sock (s3KeepAliveRequest s3ErrorTarget)
          s1ReadToEndBytes sock
        let (routeSummary, failures) ← s3FinishRoute started
        ok := (← s1CheckRouteOk
          s!"{label}: public route returns .ok () after a contained handler failure"
          routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: the failing connection closes with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← s1CheckExactFailure
          s!"{label}: onBodyFailure receives the exact handler error once"
          s3HandlerErrorMessage failures) && ok
        let count ← called.get
        ok := (← checkEqNat s!"{label}: the scripted handler was invoked once" 1 count) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s3RunDeadlineControl : IO Bool := do
  let label := "s3-pinned-buffered-fast-path-controls deadline"
  try
    let expected ← s3MakeResponse s3Body
    let called ← IO.mkRef (0 : Nat)
    let handler := s3CountingHandler called expected
    let harnessClock ← LeanIn.Runtime.HarnessClock.new
    let clockExecutor ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
    let baseClock := LeanIn.Runtime.HarnessClock.clockWithWake harnessClock
      (LeanIn.Runtime.sharedPush clockExecutor)
    let arms ← S1ArmCounter.new
    let clock := s1RecordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset :=
      Std.Time.Millisecond.Offset.ofNat s3ReadDeadlineMs
    let readControls : HttpServerLeanin.ReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    match ← s3StartRoute handler readControls (executor? := some clockExecutor) with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => do
          arms.waitAbove 0
          let _ ← LeanIn.Runtime.HarnessClock.advance harnessClock
          s1ReadToEndBytes sock
        let (routeSummary, failures) ← s3FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: the expired head-read deadline closes with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        ok := (← s1CheckExactFailure
          s!"{label}: onBodyFailure receives the exact expired error once"
          "the request head read expired" failures) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s3RunStopControl : IO Bool := do
  let label := "s3-pinned-buffered-fast-path-controls pre-fired-stop"
  try
    let expected ← s3MakeResponse s3Body
    let called ← IO.mkRef (0 : Nat)
    let handler := s3CountingHandler called expected
    let stop ← s1NewStop
    s1FireStop stop
    let readControls : HttpServerLeanin.ReadControls := { stop? := some stop }
    match ← s3StartRoute handler readControls with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => s1ReadToEndBytes sock
        let (routeSummary, failures) ← s3FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: the pre-fired stop closes with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        ok := (← s1CheckExactFailure
          s!"{label}: onBodyFailure receives the exact stopped error once"
          "the request head read was stopped" failures) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s3RunControls : IO Bool := do
  let mut ok := true
  ok := (← s3RunHalfCloseControl) && ok
  ok := (← s3RunMalformedControl) && ok
  ok := (← s3RunBodyControl) && ok
  ok := (← s3RunErrorContainmentControl) && ok
  ok := (← s3RunDeadlineControl) && ok
  ok := (← s3RunStopControl) && ok
  pure ok

/-! ## S300 eager-receive pipelined, EOF and fallback observations -/

def s300PipelineRequests : Nat := 8
def s300FallbackRequests : Nat := 8
def s300PipelineTarget (index : Nat) : String := s!"/s300/pipeline/{index}"
def s300BarrierTarget : String := "/s300/barrier"
def s300EofTarget : String := "/s300/eof"
def s300FallbackTarget (index : Nat) : String := s!"/s300/fallback/{index}"
def s300ErrorTarget : String := "/s300/error"
def s300HandlerErrorMessage : String := "s300-handler-failure"
def s300PipelineTakenBound : Nat := 0
def s300FallbackTakenBound : Nat := 64
def s300ReadDeadlineMs : Nat := 50

def s300WindowHandler (observation : Std.Mutex S1HandlerObservation)
    (gates : S1WindowGates) (firstTarget lastTarget : String)
    (expected : S1ResponseRef) :
    HttpServerLeanin.PinnedStreamingHandler Unit :=
  fun () request => do
    let target := request.head.target
    if target == firstTarget then do
      let _ ← LeanIn.Runtime.PinnedConn.liftIO do
        s1UpdateObservation observation fun current =>
          { current with steadyEntries := current.steadyEntries + 1 }
        Event.signal gates.s0Reached
        Event.wait gates.s0Release
      pure expected.response
    else if target == lastTarget then do
      let _ ← LeanIn.Runtime.PinnedConn.liftIO do
        s1UpdateObservation observation fun current =>
          { current with steadyEntries := current.steadyEntries + 1 }
        Event.signal gates.s1Reached
        Event.wait gates.s1Release
      pure expected.response
    else if target == s300BarrierTarget then do
      let _ ← LeanIn.Runtime.PinnedConn.liftIO
        (s1UpdateObservation observation fun current =>
          { current with barrierEntries := current.barrierEntries + 1 })
      pure expected.response
    else do
      let _ ← LeanIn.Runtime.PinnedConn.liftIO
        (s1UpdateObservation observation fun current =>
          { current with steadyEntries := current.steadyEntries + 1 })
      pure expected.response

partial def s300ReadResponseBytewise (sock : Std.Async.TCP.Socket.Client)
    (state : Http.Wire.DecoderState) (raw : ByteArray) (body : ByteArray)
    (received : Nat) : IO S1ClientResponse := do
  let incoming? : Except String (Option ByteArray) ←
    try
      let received? ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? sock 1)
      pure (.ok received?)
    catch error =>
      pure (.error (toString error))
  match incoming? with
  | .error detail =>
      pure (.malformed s!"the loopback receive failed: {detail}")
  | .ok none =>
      pure (.closed received "the peer closed before a complete response")
  | .ok (some bytes) =>
      let raw' := raw ++ bytes
      let received' := received + bytes.size
      match Http.Wire.Decoder.step {} state bytes with
      | .error error =>
          pure (.malformed s!"the served response does not parse: {repr error}")
      | .terminal _ =>
          pure (.malformed "the decoder reached a terminal state before a response completed")
      | .needMore next =>
          s300ReadResponseBytewise sock next raw' body received'
      | .data chunk next =>
          let body' := body ++ chunk
          match next.phase with
          | .complete =>
              match next.head? with
              | none =>
                  pure (.malformed "the served response did not deliver a parsed head")
              | some head =>
                  pure (.complete raw'
                    { statusCode := head.status.code
                      headers := head.headers
                      body := body' })
          | _ =>
              s300ReadResponseBytewise sock next raw' body' received'

def s300PipelinedClient (port : Nat) : IO S1WindowOutcome := do
  let mut outcome : S1WindowOutcome := {}
  try
    let sock ← s1Connect port
    try
      let mut batch := ByteArray.empty
      for index in List.range s300PipelineRequests do
        batch := batch ++ s1KeepAliveRequest (s300PipelineTarget (index + 1))
      s1SendBytes sock batch
      let mut responses : Array S1ClientResponse := #[]
      for _ in List.range s300PipelineRequests do
        let response ← s300ReadResponseBytewise sock
          (Http.Wire.DecoderState.initialFor .get) ByteArray.empty ByteArray.empty 0
        responses := responses.push response
      outcome := { outcome with steady := responses }
      s1SendBytes sock (s1KeepAliveRequest s300BarrierTarget)
      let barrier ← s300ReadResponseBytewise sock
        (Http.Wire.DecoderState.initialFor .get) ByteArray.empty ByteArray.empty 0
      outcome := { outcome with barrier := some barrier }
    finally
      s1CloseSocket sock
  catch error =>
    outcome := { outcome with error := some (toString error) }
  pure outcome

def s300SequentialClient (port : Nat) : IO S1WindowOutcome := do
  let mut outcome : S1WindowOutcome := {}
  try
    let sock ← s1Connect port
    try
      let mut responses : Array S1ClientResponse := #[]
      for index in List.range s300FallbackRequests do
        s1SendBytes sock (s1KeepAliveRequest (s300FallbackTarget (index + 1)))
        let response ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
          ByteArray.empty ByteArray.empty 0
        responses := responses.push response
      outcome := { outcome with steady := responses }
    finally
      s1CloseSocket sock
  catch error =>
    outcome := { outcome with error := some (toString error) }
  pure outcome

def s300CheckResponses (label : String) (responses : Array S1ClientResponse)
    (expectedCount : Nat) (expected : S1ResponseRef) : IO Bool := do
  let mut ok := true
  let mut index := 0
  for response in responses.toList do
    index := index + 1
    ok := (← s1CheckResponse s!"{label} {index}" response expected) && ok
  ok := (← checkEqNat s!"{label}: response count" expectedCount responses.size) && ok
  pure ok

def s300RunPipelinedScenario : IO Bool := do
  let label := "s300-eager-receive-pipelined"
  try
    let expected ← s1MakeResponse s1Body
    let observation ← Std.Mutex.new ({} : S1HandlerObservation)
    let s0Reached ← Event.new
    let s0Release ← Event.new
    let s1Reached ← Event.new
    let s1Release ← Event.new
    let gates : S1WindowGates :=
      { s0Reached := s0Reached, s0Release := s0Release,
        s1Reached := s1Reached, s1Release := s1Release }
    let handler := s300WindowHandler observation gates
      (s300PipelineTarget 1) (s300PipelineTarget s300PipelineRequests) expected
    match ← s1StartRoute .group handler with
    | .error detail =>
        reportFailure s!"{label}: the public streaming route starts and announces its address"
          detail
        pure false
    | .ok started => do
        let mut ok := true
        ok := (← s1CheckLoopbackAddress
          s!"{label}: announced route address is IPv4 loopback with a nonzero port"
          started.address) && ok
        let clientTask ← IO.asTask (s300PipelinedClient started.port)
          _root_.Task.Priority.dedicated
        Event.wait s0Reached
        let snapshot0 ← LeanIn.Sched.Executor.snapshot started.executor
        Event.signal s0Release
        Event.wait s1Reached
        let snapshot1 ← LeanIn.Sched.Executor.snapshot started.executor
        Event.signal s1Release
        let clientOutcome ←
          match ← IO.wait clientTask with
          | .ok outcome => pure outcome
          | .error error =>
              pure { ({} : S1WindowOutcome) with error := some (toString error) }
        let (routeSummary, _failures) ← s1FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        let observed ← s1ReadObservation observation
        ok := (← checkEqNat s!"{label}: pipelined handler-entry count"
          s300PipelineRequests observed.steadyEntries) && ok
        ok := (← checkEqNat s!"{label}: barrier handler-entry count"
          1 observed.barrierEntries) && ok
        match clientOutcome.error with
        | some detail =>
            ok := (← checkThat s!"{label}: the loopback client completed the pipelined exchange"
              detail false) && ok
        | none => do
            ok := (← s300CheckResponses s!"{label}: pipelined response"
              clientOutcome.steady s300PipelineRequests expected) && ok
            match clientOutcome.barrier with
            | some barrier =>
                ok := (← s1CheckResponse s!"{label}: reused-connection barrier response"
                  barrier expected) && ok
            | none =>
                ok := (← checkThat s!"{label}: reused-connection barrier response"
                  "no barrier response was recorded" false) && ok
        let takenBefore := s1SumNat snapshot0.pinnedTaken
        let takenAfter := s1SumNat snapshot1.pinnedTaken
        let takenDelta := takenAfter - takenBefore
        let broadcastDelta := snapshot1.pinnedBroadcasts - snapshot0.pinnedBroadcasts
        ok := (← checkThat
          s!"{label}: pinnedBroadcasts delta across the pipelined batch is zero (observed delta {broadcastDelta})"
          s!"pinnedBroadcasts before {snapshot0.pinnedBroadcasts}, after {snapshot1.pinnedBroadcasts}, delta {broadcastDelta}"
          (snapshot1.pinnedBroadcasts == snapshot0.pinnedBroadcasts)) && ok
        ok := (← checkThat
          s!"{label}: pinnedTaken delta across the pipelined batch is recorded and bounded (observed delta {takenDelta}, bound {s300PipelineTakenBound})"
          s!"pinnedTaken before {snapshot0.pinnedTaken}, after {snapshot1.pinnedTaken}, delta {takenDelta}, bound {s300PipelineTakenBound}"
          (takenDelta <= s300PipelineTakenBound)) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the scenario completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s300RunEofControl : IO Bool := do
  let label := "s300-eager-receive-eof-repeat-control"
  try
    let expected ← s1MakeResponse s1Body
    let called ← IO.mkRef (0 : Nat)
    let handler := s1CountingHandler called expected
    match ← s1StartRoute .group handler with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let (response, trailing) ← s1WithSocket started.port fun sock => do
          s1SendBytes sock (s1KeepAliveRequest s300EofTarget)
          Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown sock)
          let response ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
            ByteArray.empty ByteArray.empty 0
          let trailing ← s1ReadToEndBytes sock
          pure (response, trailing)
        let (routeSummary, _failures) ← s1FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        ok := (← s1CheckResponse s!"{label}: response before the peer EOF" response expected) && ok
        ok := (← checkEqBytes
          s!"{label}: the peer EOF after the response closes the connection with no trailing bytes"
          ByteArray.empty trailing) && ok
        let count ← called.get
        ok := (← checkEqNat s!"{label}: the request handler was invoked once" 1 count) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s300RunFallbackSequentialControl : IO Bool := do
  let label := "s300-eager-receive-fallback-controls sequential-empty-buffer"
  try
    let expected ← s1MakeResponse s1Body
    let observation ← Std.Mutex.new ({} : S1HandlerObservation)
    let s0Reached ← Event.new
    let s0Release ← Event.new
    let s1Reached ← Event.new
    let s1Release ← Event.new
    let gates : S1WindowGates :=
      { s0Reached := s0Reached, s0Release := s0Release,
        s1Reached := s1Reached, s1Release := s1Release }
    let handler := s300WindowHandler observation gates
      (s300FallbackTarget 1) (s300FallbackTarget s300FallbackRequests) expected
    match ← s1StartRoute .group handler with
    | .error detail =>
        reportFailure s!"{label}: the public streaming route starts and announces its address"
          detail
        pure false
    | .ok started => do
        let mut ok := true
        let clientTask ← IO.asTask (s300SequentialClient started.port)
          _root_.Task.Priority.dedicated
        Event.wait s0Reached
        let snapshot0 ← LeanIn.Sched.Executor.snapshot started.executor
        Event.signal s0Release
        Event.wait s1Reached
        let snapshot1 ← LeanIn.Sched.Executor.snapshot started.executor
        Event.signal s1Release
        let clientOutcome ←
          match ← IO.wait clientTask with
          | .ok outcome => pure outcome
          | .error error =>
              pure { ({} : S1WindowOutcome) with error := some (toString error) }
        let (routeSummary, _failures) ← s1FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        let observed ← s1ReadObservation observation
        ok := (← checkEqNat s!"{label}: sequential handler-entry count"
          s300FallbackRequests observed.steadyEntries) && ok
        match clientOutcome.error with
        | some detail =>
            ok := (← checkThat s!"{label}: the loopback client completed the sequential exchange"
              detail false) && ok
        | none => do
            ok := (← s300CheckResponses s!"{label}: sequential response"
              clientOutcome.steady s300FallbackRequests expected) && ok
        let takenBefore := s1SumNat snapshot0.pinnedTaken
        let takenAfter := s1SumNat snapshot1.pinnedTaken
        let takenDelta := takenAfter - takenBefore
        let broadcastDelta := snapshot1.pinnedBroadcasts - snapshot0.pinnedBroadcasts
        ok := (← checkThat
          s!"{label}: pinnedBroadcasts delta across the sequential window is zero (observed delta {broadcastDelta})"
          s!"pinnedBroadcasts before {snapshot0.pinnedBroadcasts}, after {snapshot1.pinnedBroadcasts}, delta {broadcastDelta}"
          (snapshot1.pinnedBroadcasts == snapshot0.pinnedBroadcasts)) && ok
        ok := (← checkThat
          s!"{label}: pinnedTaken delta across the sequential empty-buffer window is recorded and bounded (observed delta {takenDelta}, bound {s300FallbackTakenBound})"
          s!"pinnedTaken before {snapshot0.pinnedTaken}, after {snapshot1.pinnedTaken}, delta {takenDelta}, bound {s300FallbackTakenBound}"
          (takenDelta <= s300FallbackTakenBound)) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the scenario completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s300RunFallbackDeadlineControl : IO Bool := do
  let label := "s300-eager-receive-fallback-controls deadline"
  try
    let expected ← s1MakeResponse s1Body
    let called ← IO.mkRef (0 : Nat)
    let handler := s1CountingHandler called expected
    let harnessClock ← LeanIn.Runtime.HarnessClock.new
    let clockExecutor ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
    let baseClock := LeanIn.Runtime.HarnessClock.clockWithWake harnessClock
      (LeanIn.Runtime.sharedPush clockExecutor)
    let arms ← S1ArmCounter.new
    let clock := s1RecordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset :=
      Std.Time.Millisecond.Offset.ofNat s300ReadDeadlineMs
    let readControls : HttpServerLeanin.ReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    match ← s1StartRoute .group handler readControls (executor? := some clockExecutor) with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => do
          arms.waitAbove 0
          let _ ← LeanIn.Runtime.HarnessClock.advance harnessClock
          s1ReadToEndBytes sock
        let (routeSummary, _failures) ← s1FinishRoute started
        ok := (← s1CheckControlRouteOutcome label .group
          "the request head read expired" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: the expired head-read deadline closes with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s300RunFallbackStopControl : IO Bool := do
  let label := "s300-eager-receive-fallback-controls pre-fired-stop"
  try
    let expected ← s1MakeResponse s1Body
    let called ← IO.mkRef (0 : Nat)
    let handler := s1CountingHandler called expected
    let stop ← s1NewStop
    s1FireStop stop
    let readControls : HttpServerLeanin.ReadControls := { stop? := some stop }
    match ← s1StartRoute .group handler readControls with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => s1ReadToEndBytes sock
        let (routeSummary, _failures) ← s1FinishRoute started
        ok := (← s1CheckControlRouteOutcome label .group
          "the request head read was stopped" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: the pre-fired stop closes with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s300RunFallbackCloseControl : IO Bool := do
  let label := "s300-eager-receive-fallback-controls peer-half-close"
  try
    let expected ← s1MakeResponse s1Body
    let called ← IO.mkRef (0 : Nat)
    let handler := s1CountingHandler called expected
    match ← s1StartRoute .group handler with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => do
          Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown sock)
          s1ReadToEndBytes sock
        let (routeSummary, _failures) ← s1FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok ()" routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: a peer close before any request ends the connection with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← s1CheckControlCalledZero label called) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s300ErrorHandler (called : IO.Ref Nat) : HttpServerLeanin.PinnedStreamingHandler Unit :=
  fun () _request => do
    let _ ← LeanIn.Runtime.PinnedConn.liftIO (called.modify fun count => count + 1)
    throw (.userError s300HandlerErrorMessage)

def s300RunFallbackErrorControl : IO Bool := do
  let label := "s300-eager-receive-fallback-controls handler-error-containment"
  try
    let called ← IO.mkRef (0 : Nat)
    let handler := s300ErrorHandler called
    match ← s1StartRoute .single handler with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => do
          s1SendBytes sock (s1KeepAliveRequest s300ErrorTarget)
          s1ReadToEndBytes sock
        let (routeSummary, failures) ← s1FinishRoute started
        ok := (← s1CheckRouteOk s!"{label}: public route returns .ok () after containment"
          routeSummary) && ok
        ok := (← checkEqBytes
          s!"{label}: the failing connection closes with zero response bytes"
          ByteArray.empty wire) && ok
        let count ← called.get
        ok := (← checkEqNat s!"{label}: the scripted handler was invoked once" 1 count) && ok
        ok := (← s1CheckExactFailure
          s!"{label}: onBodyFailure receives the exact handler error once"
          s300HandlerErrorMessage failures) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s300RunFallbackControls : IO Bool := do
  let mut ok := true
  ok := (← s300RunFallbackSequentialControl) && ok
  ok := (← s300RunFallbackDeadlineControl) && ok
  ok := (← s300RunFallbackStopControl) && ok
  ok := (← s300RunFallbackCloseControl) && ok
  ok := (← s300RunFallbackErrorControl) && ok
  pure ok

/-! ## S4 dispatch inline owner-lane fast-path observations -/

open HttpServerLeanin.Dispatch

def s4DescribeStep : TeardownStep → String
  | .stopAccepting => "stopAccepting"
  | .drainHandlers => "drainHandlers"
  | .closeMailboxes => "closeMailboxes"
  | .closeBlockingPool => "closeBlockingPool"
  | .waitConnections => "waitConnections"

def s4DescribeStatus : StepStatus → String
  | .clean => "clean"
  | .notNeeded => "notNeeded"
  | .failed error => s!"failed({errorText error})"

def s4DescribeSteps (steps : List StepRecord) : String :=
  String.intercalate "; " (steps.map fun record =>
    s!"{s4DescribeStep record.step}={s4DescribeStatus record.status}")

def s4DescribeOutcome : CloseOutcome → String
  | .closed => "closed"
  | .handlerFailed error => s!"handlerFailed({errorText error})"
  | .timedOut => "timedOut"
  | .aborted => "aborted"
  | .stepFailed step error => s!"stepFailed({s4DescribeStep step}, {errorText error})"

def s4DescribeCounts (counts : HandlerCounts) : String :=
  s!"completed={counts.completed}, failed={counts.failed}, \
    cancelledBeforeStart={counts.cancelledBeforeStart}, \
    cancelledRunning={counts.cancelledRunning}, refused={counts.refused}"

def s4DescribeMailboxReport (report? : Option DispatchReport) : String :=
  match report? with
  | none => "none"
  | some report =>
      match report.mailbox? with
      | none => "none"
      | some mailbox =>
          s!"some loopsStopped={mailbox.loopsStopped}, withheldDrained={mailbox.withheldDrained}"

def s4DescribeServed : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => s!"error {errorText error}"

inductive S4StepKind where
  | clean
  | notNeeded

def s4StepIs : TeardownStep → TeardownStep → Bool
  | .stopAccepting, .stopAccepting => true
  | .drainHandlers, .drainHandlers => true
  | .closeMailboxes, .closeMailboxes => true
  | .closeBlockingPool, .closeBlockingPool => true
  | .waitConnections, .waitConnections => true
  | _, _ => false

def s4StatusMatches (status : StepStatus) : S4StepKind → Bool
  | .clean =>
      match status with
      | .clean => true
      | _ => false
  | .notNeeded =>
      match status with
      | .notNeeded => true
      | _ => false

def s4StepsHaveShape (steps : List StepRecord) (mailboxStep : S4StepKind) : Bool :=
  match steps with
  | [stop, drain, mailboxes, pool, wait] =>
      s4StepIs stop.step .stopAccepting && s4StatusMatches stop.status .clean
        && s4StepIs drain.step .drainHandlers && s4StatusMatches drain.status .clean
        && s4StepIs mailboxes.step .closeMailboxes
        && s4StatusMatches mailboxes.status mailboxStep
        && s4StepIs pool.step .closeBlockingPool && s4StatusMatches pool.status .clean
        && s4StepIs wait.step .waitConnections && s4StatusMatches wait.status .clean
  | _ => false

def s4OutcomeIsClosed : CloseOutcome → Bool
  | .closed => true
  | _ => false

def s4OutcomeIsAborted : CloseOutcome → Bool
  | .aborted => true
  | _ => false

def s4OutcomeIsHandlerFailedMessage (expected : String) : CloseOutcome → Bool
  | .handlerFailed (.userError message) => message == expected
  | _ => false

def s4ServedOk : Except IO.Error Unit → Bool
  | .ok () => true
  | .error _ => false

def s4ServedErrorIs (expected : String) : Except IO.Error Unit → Bool
  | .error (.userError message) => message == expected
  | _ => false

def s4DrainReportMatches (report : LeanIn.Runtime.Drain.Report)
    (kind : LeanIn.Runtime.Drain.CloseKind) (accepted settled cancelRequested cancelFailures : Nat) :
    Bool :=
  report.kind == kind && report.accepted == accepted && report.settled == settled
    && report.cancelRequested == cancelRequested && report.cancelFailures == cancelFailures

def s4HandlerCountsMatch (counts : HandlerCounts) (completed failed cancelledBeforeStart
    cancelledRunning refused : Nat) : Bool :=
  counts.completed == completed && counts.failed == failed
    && counts.cancelledBeforeStart == cancelledBeforeStart
    && counts.cancelledRunning == cancelledRunning && counts.refused == refused

def s4MailboxAbsent (report : DispatchReport) : Bool :=
  match report.mailbox? with
  | none => true
  | some _ => false

/-! ### S4 check-owned synchronization and handler trackers -/

structure S4TrackState where
  started : List String := []
  completed : List String := []
  cancelObserved : Bool := false
  tokenSetObserved : Option Bool := none
  failureCount : Nat := 0
  failureMessages : List String := []
  deriving Repr

structure S4Sync where
  state : Std.Mutex S4TrackState
  cv : Std.Condvar

def S4Sync.new : IO S4Sync := do
  let state ← Std.Mutex.new ({} : S4TrackState)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def S4Sync.modify (sync : S4Sync) (f : S4TrackState → S4TrackState) : IO Unit :=
  sync.state.atomically do
    let current ← (get : Std.AtomicT S4TrackState IO S4TrackState)
    set (f current)
    sync.cv.notifyAll

def S4Sync.recordStart (sync : S4Sync) (target : String) : IO Unit :=
  sync.modify fun state => { state with started := state.started ++ [target] }

def S4Sync.recordCompleted (sync : S4Sync) (target : String) : IO Unit :=
  sync.modify fun state => { state with completed := state.completed ++ [target] }

def S4Sync.recordCancelObserved (sync : S4Sync) : IO Unit :=
  sync.modify fun state => { state with cancelObserved := true }

def S4Sync.recordTokenSet (sync : S4Sync) (value : Bool) : IO Unit :=
  sync.modify fun state => { state with tokenSetObserved := some value }

def S4Sync.recordFailure (sync : S4Sync) (error : IO.Error) : IO Unit :=
  sync.modify fun state =>
    { state with
        failureCount := state.failureCount + 1,
        failureMessages := state.failureMessages ++ [errorText error] }

def S4Sync.waitUntil (sync : S4Sync) (predicate : S4TrackState → Bool) : IO Unit :=
  sync.state.atomicallyOnce sync.cv
    (pred := do pure (predicate (← get)))
    (k := pure ())

def S4Sync.snapshot (sync : S4Sync) : IO S4TrackState :=
  sync.state.atomically do pure (← get)

def S4Sync.waitStarted (sync : S4Sync) (target : String) : IO Unit :=
  sync.waitUntil fun state => state.started.contains target

def s4TrackCount (target : String) (values : List String) : Nat :=
  values.foldl (fun total value => if value == target then total + 1 else total) 0

def s4DescribeTrack (state : S4TrackState) : String :=
  s!"started={reprStr state.started}, completed={reprStr state.completed}, \
    cancelObserved={state.cancelObserved}, tokenSetObserved={reprStr state.tokenSetObserved}, \
    failureCount={state.failureCount}, failureMessages={reprStr state.failureMessages}"

/-! ### S4 route startup and finish -/

structure S4StartedRoute where
  executor : LeanIn.Runtime.Executor 256
  address : Std.Net.SocketAddress
  port : Nat
  serverTask : _root_.Task (Except IO.Error Unit)
  outcomeRef : IO.Ref (Option (Except IO.Error Unit))
  reportRef : IO.Ref (Option DispatchReport)
  outerErrorRef : IO.Ref (Option String)
  carriersRef : IO.Ref (Option (LeanIn.Runtime.Carriers 256))

def s4StartRoute (withReport : Bool) (connections : Nat)
    (selection : DispatchSelection Unit)
    (options : DispatchOptions := {})
    (readControls : HttpServerLeanin.ReadControls := {})
    (executor? : Option (LeanIn.Runtime.Executor 256) := none)
    (p : Nat := 1) :
    IO (Except String S4StartedRoute) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    match executor? with
    | some existing => pure existing
    | none => LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let outcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let reportRef ← IO.mkRef (none : Option DispatchReport)
  let outerErrorRef ← IO.mkRef (none : Option String)
  let carriersRef ← IO.mkRef (none : Option (LeanIn.Runtime.Carriers 256))
  let serverTask ← IO.asTask (do
      try
        if withReport then do
          let (carriers, outcome, report) ←
            HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport executor () p
              (LeanIn.Runtime.loopback 0) selection (options := options)
              (count? := some connections)
              (announce := fun address _ => Announce.publish announce address)
              (readControls := readControls)
          carriersRef.set (some carriers)
          outcomeRef.set (some outcome)
          reportRef.set (some report)
        else do
          let (carriers, outcome) ←
            HttpServerLeanin.serveH1CarrierGroupPinnedDispatch executor () p
              (LeanIn.Runtime.loopback 0) selection (options := options)
              (count? := some connections)
              (announce := fun address _ => Announce.publish announce address)
              (readControls := readControls)
          carriersRef.set (some carriers)
          outcomeRef.set (some outcome)
      catch error =>
        outerErrorRef.set (some (toString error))
        Announce.fail announce error) _root_.Task.Priority.dedicated
  let _watch ← IO.asTask (do
      match ← IO.wait serverTask with
      | .ok () =>
          Announce.fail announce
            (IO.userError "the pinned dispatch route ended before announcing its address")
      | .error error => Announce.fail announce error) _root_.Task.Priority.dedicated
  match ← Announce.wait announce with
  | .error error =>
      try executor.stop catch _error => pure ()
      let _ ← IO.wait serverTask
      LeanIn.Runtime.Io.stop
      pure (.error (errorText error))
  | .ok address =>
      pure (.ok
        { executor := executor
          address := address
          port := portOf address
          serverTask := serverTask
          outcomeRef := outcomeRef
          reportRef := reportRef
          outerErrorRef := outerErrorRef
          carriersRef := carriersRef })

def s4FinishRoute (started : S4StartedRoute) :
    IO (Except IO.Error Unit × Option DispatchReport × Option String) := do
  let served : Except IO.Error Unit ← match ← IO.wait started.serverTask with
    | .ok () => pure (.ok ())
    | .error error => pure (.error error)
  let outcome? ← started.outcomeRef.get
  let report? ← started.reportRef.get
  let outer? ← started.outerErrorRef.get
  try started.executor.stop catch _error => pure ()
  match ← started.carriersRef.get with
  | some carriers =>
      try finishCarriers carriers catch _error => pure ()
  | none => pure ()
  LeanIn.Runtime.Io.stop
  let merged : Except IO.Error Unit :=
    match served with
    | .error error => .error error
    | .ok () =>
        match outcome? with
        | some outcome => outcome
        | none =>
            match outer? with
            | some text => .error (.userError text)
            | none => .error (.userError "no dispatched route outcome was recorded")
  pure (merged, report?, outer?)

/-! ### S4 fast-path handler, client and reference response helpers -/

def s4Body : ByteArray := "s4-dispatch-response-body-exact".toUTF8
def s4WarmupTarget : String := "/s4/warmup"
def s4FirstSteadyTarget : String := "/s4/first-steady"
def s4SteadyTarget : String := "/s4/steady"
def s4BarrierTarget : String := "/s4/barrier"
def s4SteadyRequests : Nat := 8
def s4InlineTakenBound : Nat := 2 * s4SteadyRequests

def s4MakeResponse (body : ByteArray) : IO S3ResponseRef :=
  s3MakeResponse body

def s4CheckResponse (label : String) (response : S1ClientResponse)
    (expected : S3ResponseRef) : IO Bool :=
  s3CheckResponse label response expected

def s4KeepAliveRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

def s4WindowClient (port requests : Nat) : IO S1WindowOutcome := do
  let mut outcome : S1WindowOutcome := {}
  try
    let sock ← s1Connect port
    try
      s1SendBytes sock (s4KeepAliveRequest s4WarmupTarget)
      let warmup ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
        ByteArray.empty ByteArray.empty 0
      outcome := { outcome with warmup := some warmup }
      let mut steady : Array S1ClientResponse := #[]
      s1SendBytes sock (s4KeepAliveRequest s4FirstSteadyTarget)
      let firstResponse ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
        ByteArray.empty ByteArray.empty 0
      steady := steady.push firstResponse
      for _ in List.range (requests - 1) do
        s1SendBytes sock (s4KeepAliveRequest s4SteadyTarget)
        let response ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
          ByteArray.empty ByteArray.empty 0
        steady := steady.push response
      outcome := { outcome with steady := steady }
      s1SendBytes sock (s4KeepAliveRequest s4BarrierTarget)
      let barrier ← s1ReadResponse sock (Http.Wire.DecoderState.initialFor .get)
        ByteArray.empty ByteArray.empty 0
      outcome := { outcome with barrier := some barrier }
    finally
      s1CloseSocket sock
  catch error =>
    outcome := { outcome with error := some (toString error) }
  pure outcome

def s4CheckSteadyResponses (label : String) (responses : Array S1ClientResponse)
    (expected : S3ResponseRef) : IO Bool := do
  let mut ok := true
  let mut index := 0
  for response in responses.toList do
    index := index + 1
    ok := (← s4CheckResponse s!"{label} {index}" response expected) && ok
  ok := (← checkEqNat s!"{label}: steady-state response count" s4SteadyRequests responses.size) && ok
  pure ok

structure S4HandlerObservation where
  handlerLane? : Option (LeanIn.Sched.Executor.OwnerToken × Nat) := none
  handlerWorker? : Option Nat := none
  handlerTid? : Option Nat := none
  laneIds : List (Option Nat) := []
  warmupRuns : Nat := 0
  steadyEntries : Nat := 0
  barrierEntries : Nat := 0

def s4UpdateObservation (observation : Std.Mutex S4HandlerObservation)
    (f : S4HandlerObservation → S4HandlerObservation) : IO Unit :=
  observation.atomically do
    let current ← (get : Std.AtomicT S4HandlerObservation IO S4HandlerObservation)
    set (f current)

def s4ReadObservation (observation : Std.Mutex S4HandlerObservation) :
    IO S4HandlerObservation :=
  observation.atomically do
    pure (← (get : Std.AtomicT S4HandlerObservation IO S4HandlerObservation))

def s4AwaitUnitChannelPinned (channel : LeanIn.Task.Sync.Channel Unit) :
    LeanIn.Runtime.Pinned (LeanIn.Task.Sync.RecvResult Unit) :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv channel)))

def s4ReleaseUnitChannel (channel : LeanIn.Task.Sync.Channel Unit)
    (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  match ← LeanIn.Task.Sync.Channel.trySend channel () push with
  | .sent => pure ()
  | .full => throw (IO.userError "the check's release channel was already full")
  | .closed => throw (IO.userError "the check's release channel was closed")

def s4InlineWindowHandler (observation : Std.Mutex S4HandlerObservation)
    (gates : S1WindowGates) (expected : S3ResponseRef) :
    DispatchHandler Unit :=
  fun () request => do
    let target := request.head.target
    let laneId := request.lane?
    if target == s4WarmupTarget then do
      let lane? ← pinnedLane?
      let worker? ← pinnedWorker?
      let tid ← pinnedIO tidNow
      let _ ← LeanIn.Runtime.PinnedConn.liftIO
        (s4UpdateObservation observation fun current =>
          { current with
              handlerLane? := lane?,
              handlerWorker? := worker?,
              handlerTid? := some tid,
              laneIds := current.laneIds ++ [laneId],
              warmupRuns := current.warmupRuns + 1 })
      pure expected.response
    else if target == s4FirstSteadyTarget then do
      let _ ← LeanIn.Runtime.PinnedConn.liftIO do
        s4UpdateObservation observation fun current =>
          { current with
              laneIds := current.laneIds ++ [laneId],
              steadyEntries := current.steadyEntries + 1 }
        Event.signal gates.s0Reached
        Event.wait gates.s0Release
      pure expected.response
    else if target == s4BarrierTarget then do
      let _ ← LeanIn.Runtime.PinnedConn.liftIO do
        s4UpdateObservation observation fun current =>
          { current with
              laneIds := current.laneIds ++ [laneId],
              barrierEntries := current.barrierEntries + 1 }
        Event.signal gates.s1Reached
        Event.wait gates.s1Release
      pure expected.response
    else do
      let _ ← LeanIn.Runtime.PinnedConn.liftIO
        (s4UpdateObservation observation fun current =>
          { current with laneIds := current.laneIds ++ [laneId] })
      pure expected.response

def s4RunWindowScenario : IO Bool := do
  let label := "s4-dispatch-inline-owner-lane-fast-path sequential-empty-buffer"
  try
    let expected ← s4MakeResponse s4Body
    let observation ← Std.Mutex.new ({} : S4HandlerObservation)
    let executor ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
    let onFailureCount ← IO.mkRef (0 : Nat)
    let onFailureMessages ← IO.mkRef ([] : List String)
    let onFailure : IO.Error → IO Unit := fun error => do
      onFailureCount.modify fun count => count + 1
      onFailureMessages.modify fun messages => messages ++ [errorText error]
    let s0Reached ← Event.new
    let s0Release ← Event.new
    let s1Reached ← Event.new
    let s1Release ← Event.new
    let inlineGates : S1WindowGates :=
      { s0Reached := s0Reached, s0Release := s0Release,
        s1Reached := s1Reached, s1Release := s1Release }
    let selection : DispatchSelection Unit :=
      .inline (s4InlineWindowHandler observation inlineGates expected)
    match ← s4StartRoute true 1 selection (executor? := some executor) with
    | .error detail =>
        reportFailure s!"{label}: the public dispatch route starts and announces its address"
          detail
        pure false
    | .ok started => do
        let mut ok := true
        ok := (← s1CheckLoopbackAddress
          s!"{label}: announced route address is IPv4 loopback with a nonzero port"
          started.address) && ok
        let clientTask ← IO.asTask (s4WindowClient started.port s4SteadyRequests)
          _root_.Task.Priority.dedicated
        Event.wait s0Reached
        let snapshot0 ← LeanIn.Sched.Executor.snapshot started.executor
        Event.signal s0Release
        Event.wait s1Reached
        let snapshot1 ← LeanIn.Sched.Executor.snapshot started.executor
        Event.signal s1Release
        let clientOutcome ←
          match ← IO.wait clientTask with
          | .ok outcome => pure outcome
          | .error error =>
              pure { ({} : S1WindowOutcome) with error := some (toString error) }
        let (routeOutcome, report?, _outer?) ← s4FinishRoute started
        ok := (← checkThat s!"{label}: the public dispatch route returns .ok ()"
          s!"outcome {s4DescribeServed routeOutcome}" (s4ServedOk routeOutcome)) && ok
        let failedCount ← onFailureCount.get
        let failedMessages ← onFailureMessages.get
        ok := (← checkThat s!"{label}: onHandlerFailure received no handler failure"
          s!"{failedCount} failure(s) reported: {reprStr failedMessages}"
          (failedCount == 0)) && ok
        match report? with
        | none =>
            ok := (← checkThat
              s!"{label}: the public dispatch route returns its observational report"
              "no report was returned" false) && ok
        | some report =>
            ok := (← checkThat s!"{label}: the route report outcome is closed"
              s!"outcome {s4DescribeOutcome report.outcome}"
              (s4OutcomeIsClosed report.outcome)) && ok
            ok := (← checkThat
              s!"{label}: the report lists the fixed teardown steps in order"
              s!"steps [{s4DescribeSteps report.steps}]"
              (s4StepsHaveShape report.steps .notNeeded)) && ok
            ok := (← checkThat
              s!"{label}: the group drain accepted and settled the keep-alive connection"
              s!"group accepted {report.group.accepted}, settled {report.group.settled}"
              (report.group.accepted == 1 && report.group.settled == 1)) && ok
            ok := (← checkThat
              s!"{label}: the handler drain accepted and settled every dispatched request"
              s!"handlers {reprStr report.handlers}"
              (s4DrainReportMatches report.handlers .closed
                (s4SteadyRequests + 2) (s4SteadyRequests + 2) 0 0)) && ok
            ok := (← checkThat
              s!"{label}: handler outcomes are all completed with no failure, cancellation or refusal"
              s!"counts {s4DescribeCounts report.handlerOutcomes}"
              (s4HandlerCountsMatch report.handlerOutcomes
                (s4SteadyRequests + 2) 0 0 0 0)) && ok
            ok := (← checkThat s!"{label}: the route refused no connection after stop"
              s!"refusedConnections {report.refusedConnections}"
              (report.refusedConnections == 0)) && ok
            ok := (← checkThat
              s!"{label}: the inline selection reports no mailbox close report"
              s!"mailbox {s4DescribeMailboxReport (some report)}"
              (s4MailboxAbsent report)) && ok
        let observed ← s4ReadObservation observation
        ok := (← checkEqNat s!"{label}: warm-up handler invocation count"
          1 observed.warmupRuns) && ok
        ok := (← checkEqNat s!"{label}: first steady handler-entry count"
          1 observed.steadyEntries) && ok
        ok := (← checkEqNat s!"{label}: barrier handler-entry count"
          1 observed.barrierEntries) && ok
        let laneIds := observed.laneIds
        let laneCountOk := laneIds.length == s4SteadyRequests + 2
        let laneIdsOk :=
          match laneIds with
          | first :: rest => first.isSome && rest.all (fun id => id == first)
          | [] => false
        ok := (← checkThat
          s!"{label}: handler lane? observations are non-none and equal across the keep-alive session"
          s!"observed laneIds {reprStr laneIds}" (laneCountOk && laneIdsOk)) && ok
        let token := LeanIn.Sched.Executor.ownerToken started.executor
        ok := (← checkThat
          s!"{label}: inline handler observed the route's owner lane at worker 0"
          s!"observed lane {optText (fun pair => s!"worker-{pair.2}") observed.handlerLane?}"
          (laneMatches token observed.handlerLane? 0)) && ok
        ok := (← checkThat s!"{label}: inline handler observed worker 0"
          s!"observed worker? {optNatText observed.handlerWorker?}"
          (observed.handlerWorker? == some 0)) && ok
        match observed.handlerTid? with
        | none =>
            ok := (← checkThat s!"{label}: inline handler observed its thread identity"
              "no handler thread identity was recorded" false) && ok
        | some tid =>
            let tids ← metricTids started.executor
            match metricTidAt tids 0 with
            | some carrierTid =>
                ok := (← checkThat
                  s!"{label}: inline handler thread identity equals the worker-0 carrier thread"
                  s!"handler TID {tid}, worker-0 carrier TID {carrierTid}"
                  (tid == carrierTid)) && ok
            | none =>
                ok := (← checkThat
                  s!"{label}: inline handler thread identity equals the worker-0 carrier thread"
                  s!"no worker-0 carrier TID was reported (handler TID {tid})" false) && ok
        match clientOutcome.error with
        | some detail =>
            ok := (← checkThat s!"{label}: the loopback client completed the keep-alive exchange"
              detail false) && ok
        | none => do
            match clientOutcome.warmup with
            | some warmup =>
                ok := (← s4CheckResponse s!"{label}: warm-up response" warmup expected) && ok
            | none =>
                ok := (← checkThat s!"{label}: warm-up response"
                  "no warm-up response was recorded" false) && ok
            ok := (← s4CheckSteadyResponses s!"{label}: steady-state response"
              clientOutcome.steady expected) && ok
            match clientOutcome.barrier with
            | some barrier =>
                ok := (← s4CheckResponse s!"{label}: barrier response" barrier expected) && ok
            | none =>
                ok := (← checkThat s!"{label}: barrier response"
                  "no barrier response was recorded" false) && ok
        let takenBefore := s1SumNat snapshot0.pinnedTaken
        let takenAfter := s1SumNat snapshot1.pinnedTaken
        let takenDelta := takenAfter - takenBefore
        let broadcastDelta := snapshot1.pinnedBroadcasts - snapshot0.pinnedBroadcasts
        let bound := s4InlineTakenBound
        ok := (← checkThat
          s!"{label}: pinnedBroadcasts delta across the steady-state window is zero (observed delta {broadcastDelta})"
          s!"pinnedBroadcasts before {snapshot0.pinnedBroadcasts}, after {snapshot1.pinnedBroadcasts}, delta {broadcastDelta}"
          (snapshot1.pinnedBroadcasts == snapshot0.pinnedBroadcasts)) && ok
        ok := (← checkThat
          s!"{label}: pinnedTaken delta across {s4SteadyRequests} steady-state requests is bounded (observed delta {takenDelta}, bound {bound})"
          s!"pinnedTaken before {snapshot0.pinnedTaken}, after {snapshot1.pinnedTaken}, delta {takenDelta}, bound {bound}"
          (takenDelta <= bound)) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the scenario completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s4BumpRef (called : IO.Ref Nat) : IO Unit :=
  called.modify fun count => count + 1

def s4InlineCountingHandler (called : IO.Ref Nat) (expected : S3ResponseRef) :
    DispatchHandler Unit :=
  fun () _request => do
    let _ ← LeanIn.Runtime.PinnedConn.liftIO (s4BumpRef called)
    pure expected.response

def s4MakeInlineCountingSelection (called : IO.Ref Nat)
    (expected : S3ResponseRef) : DispatchSelection Unit :=
  .inline (s4InlineCountingHandler called expected)

def s4RunReadDeadlineControl : IO Bool := do
  let label := "s4-dispatch-fast-path-controls inline readControls-deadline"
  try
    let expected ← s4MakeResponse s4Body
    let called ← IO.mkRef (0 : Nat)
    let harnessClock ← LeanIn.Runtime.HarnessClock.new
    let executor ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
    let baseClock := LeanIn.Runtime.HarnessClock.clockWithWake harnessClock
      (LeanIn.Runtime.sharedPush executor)
    let arms ← S1ArmCounter.new
    let clock := s1RecordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset :=
      Std.Time.Millisecond.Offset.ofNat s1ReadDeadlineMs
    let readControls : HttpServerLeanin.ReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    let selection := s4MakeInlineCountingSelection called expected
    match ← s4StartRoute false 1 selection (readControls := readControls)
        (executor? := some executor) with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => do
          arms.waitAbove 0
          let _ ← LeanIn.Runtime.HarnessClock.advance harnessClock
          s1ReadToEndBytes sock
        let (routeOutcome, _report?, _outer?) ← s4FinishRoute started
        ok := (← checkThat
          s!"{label}: the expired head-read deadline returns the exact read error"
          s!"outcome {s4DescribeServed routeOutcome}"
          (s4ServedErrorIs "the request head read expired" routeOutcome)) && ok
        ok := (← checkEqBytes
          s!"{label}: the expired head-read deadline closes with zero response bytes"
          ByteArray.empty wire) && ok
        let count ← called.get
        ok := (← checkEqNat s!"{label}: the expired head read invokes no handler"
          0 count) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s4RunReadStopControl : IO Bool := do
  let label := "s4-dispatch-fast-path-controls inline readControls-pre-fired-stop"
  try
    let expected ← s4MakeResponse s4Body
    let called ← IO.mkRef (0 : Nat)
    let executor ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
    let stop ← s1NewStop
    s1FireStop stop
    let readControls : HttpServerLeanin.ReadControls := { stop? := some stop }
    let selection := s4MakeInlineCountingSelection called expected
    match ← s4StartRoute false 1 selection (readControls := readControls)
        (executor? := some executor) with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let wire ← s1WithSocket started.port fun sock => s1ReadToEndBytes sock
        let (routeOutcome, _report?, _outer?) ← s4FinishRoute started
        ok := (← checkThat
          s!"{label}: the pre-fired head-read stop returns the exact read error"
          s!"outcome {s4DescribeServed routeOutcome}"
          (s4ServedErrorIs "the request head read was stopped" routeOutcome)) && ok
        ok := (← checkEqBytes
          s!"{label}: the pre-fired head-read stop closes with zero response bytes"
          ByteArray.empty wire) && ok
        let count ← called.get
        ok := (← checkEqNat s!"{label}: the pre-fired stop invokes no handler"
          0 count) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s4InlineCancelTarget : String := "/s4/cancel/inline"
def s4HandlerErrorTarget : String := "/s4/handler-error"
def s4HandlerErrorMessage : String := "s4-dispatch-handler-failure"

def s4CancelInlineHandler (sync : S4Sync) (watchedTarget : String)
    (release : LeanIn.Task.Sync.Channel Unit)
    (push : LeanIn.Task.Item → BaseIO Unit) (expected : S3ResponseRef) :
    DispatchHandler Unit :=
  fun () request => do
    let target := request.head.target
    if target == watchedTarget then do
      match request.cancel? with
      | none =>
          throw (.userError s!"{watchedTarget}: the request carried no cancellation token")
      | some cancel =>
          let watchAction : IO Unit := do
            sync.recordCancelObserved
            s4ReleaseUnitChannel release push
          let _ ← pinnedIO (LeanIn.Task.Cancel.watch cancel watchAction)
          pinnedIO (sync.recordStart target)
          match ← s4AwaitUnitChannelPinned release with
          | .value _ => pure ()
          | .closed => throw (.userError "the check's release channel was closed")
          | .empty => throw (.userError "the check's release channel reported empty")
          let isSet ← pinnedIO (LeanIn.Task.Cancel.isSet cancel)
          pinnedIO (sync.recordTokenSet isSet)
          pinnedIO (sync.recordCompleted target)
          pure expected.response
    else do
      pinnedIO (sync.recordStart target)
      pinnedIO (sync.recordCompleted target)
      pure expected.response

def s4InlineFailureHandler (sync : S4Sync) (message : String) : DispatchHandler Unit :=
  fun () request => do
    pinnedIO (sync.recordStart request.head.target)
    throw (.userError message)

def s4RunInlineCancelControl : IO Bool := do
  let label := "s4-dispatch-fast-path-controls inline cancellation-running"
  try
    let expected ← s4MakeResponse s4Body
    let sync ← S4Sync.new
    let release ← LeanIn.Task.Sync.Channel.new Unit 1
    let stopToken ← LeanIn.Task.Cancel.new
    let executor ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
    let push := LeanIn.Runtime.sharedPush executor
    let handler := s4CancelInlineHandler sync s4InlineCancelTarget release push expected
    let selection := DispatchSelection.inline handler
    let options : DispatchOptions := { teardown := .abort, stop? := some stopToken }
    match ← s4StartRoute true 1 selection options (executor? := some executor) with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let sock ← s1Connect started.port
        try
          s1SendBytes sock (s4KeepAliveRequest s4InlineCancelTarget)
          sync.waitStarted s4InlineCancelTarget
          LeanIn.Task.Cancel.cancel stopToken
          let wire ← s1ReadToEndBytes sock
          s1CloseSocket sock
          let (routeOutcome, report?, _outer?) ← s4FinishRoute started
          let afterSync ← sync.snapshot
          ok := (← checkEqBytes
            s!"{label}: the cancelled inline connection reads zero response bytes"
            ByteArray.empty wire) && ok
          ok := (← checkThat
            s!"{label}: the inline handler observed its cancellation token set and completed without a response"
            s!"after cancellation {s4DescribeTrack afterSync}"
            (afterSync.cancelObserved && afterSync.tokenSetObserved == some true
              && s4TrackCount s4InlineCancelTarget afterSync.started == 1
              && s4TrackCount s4InlineCancelTarget afterSync.completed == 1)) && ok
          ok := (← checkThat s!"{label}: the public dispatch route returns .ok ()"
            s!"outcome {s4DescribeServed routeOutcome}" (s4ServedOk routeOutcome)) && ok
          match report? with
          | none =>
              ok := (← checkThat
                s!"{label}: the public dispatch route returns its observational report"
                "no report was returned" false) && ok
          | some report =>
              ok := (← checkThat s!"{label}: the route report outcome is aborted"
                s!"outcome {s4DescribeOutcome report.outcome}"
                (s4OutcomeIsAborted report.outcome)) && ok
              ok := (← checkThat
                s!"{label}: the report lists the fixed teardown steps in order"
                s!"steps [{s4DescribeSteps report.steps}]"
                (s4StepsHaveShape report.steps .notNeeded)) && ok
              ok := (← checkThat
                s!"{label}: handler outcomes count one cancelled running handler with no failure or completion"
                s!"counts {s4DescribeCounts report.handlerOutcomes}"
                (s4HandlerCountsMatch report.handlerOutcomes 0 0 0 1 0)) && ok
              ok := (← checkThat
                s!"{label}: the handler drain recorded one cancel request and one settlement under abort"
                s!"handlers {reprStr report.handlers}"
                (s4DrainReportMatches report.handlers .aborted 1 1 1 0)) && ok
              ok := (← checkThat
                s!"{label}: the group drained the accepted connection"
                s!"group accepted {report.group.accepted}, settled {report.group.settled}"
                (report.group.accepted == 1 && report.group.settled == 1)) && ok
              ok := (← checkThat
                s!"{label}: the inline selection reports no mailbox close report"
                s!"mailbox {s4DescribeMailboxReport (some report)}"
                (s4MailboxAbsent report)) && ok
              ok := (← checkThat s!"{label}: the route refused no connection after stop"
                s!"refusedConnections {report.refusedConnections}"
                (report.refusedConnections == 0)) && ok
          pure ok
        finally
          s1CloseSocket sock
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

def s4RunInlineFailureControl : IO Bool := do
  let label := "s4-dispatch-fast-path-controls inline handler-failure-teardown"
  try
    let sync ← S4Sync.new
    let executor ← LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
    let handler := s4InlineFailureHandler sync s4HandlerErrorMessage
    let selection := DispatchSelection.inline handler
    match ← s4StartRoute true 1 selection (executor? := some executor) with
    | .error detail =>
        reportFailure s!"{label}: the route starts and announces its address" detail
        pure false
    | .ok started => do
        let mut ok := true
        let sock ← s1Connect started.port
        let wire ← try
            s1SendBytes sock (s4KeepAliveRequest s4HandlerErrorTarget)
            s1ReadToEndBytes sock
          finally
            s1CloseSocket sock
        let (routeOutcome, report?, _outer?) ← s4FinishRoute started
        let afterSync ← sync.snapshot
        ok := (← checkEqBytes
          s!"{label}: the failing inline connection closes with zero response bytes"
          ByteArray.empty wire) && ok
        ok := (← checkThat
          s!"{label}: the failing inline handler started once and did not complete"
          s!"state {s4DescribeTrack afterSync}"
          (s4TrackCount s4HandlerErrorTarget afterSync.started == 1
            && s4TrackCount s4HandlerErrorTarget afterSync.completed == 0)) && ok
        ok := (← checkThat
          s!"{label}: the route returns the exact inline handler error"
          s!"outcome {s4DescribeServed routeOutcome}"
          (s4ServedErrorIs s4HandlerErrorMessage routeOutcome)) && ok
        match report? with
        | none =>
            ok := (← checkThat
              s!"{label}: the public dispatch route returns its observational report"
              "no report was returned" false) && ok
        | some report =>
            ok := (← checkThat
              s!"{label}: the route report outcome is the exact inline handler failure"
              s!"outcome {s4DescribeOutcome report.outcome}"
              (s4OutcomeIsHandlerFailedMessage s4HandlerErrorMessage report.outcome)) && ok
            ok := (← checkThat
              s!"{label}: the report lists the fixed teardown steps in order"
              s!"steps [{s4DescribeSteps report.steps}]"
              (s4StepsHaveShape report.steps .notNeeded)) && ok
            ok := (← checkThat
              s!"{label}: handler outcomes count one failed inline handler"
              s!"counts {s4DescribeCounts report.handlerOutcomes}"
              (s4HandlerCountsMatch report.handlerOutcomes 0 1 0 0 0)) && ok
            ok := (← checkThat
              s!"{label}: the handler drain accepted and settled the failed request under close"
              s!"handlers {reprStr report.handlers}"
              (s4DrainReportMatches report.handlers .closed 1 1 0 0)) && ok
            ok := (← checkThat
              s!"{label}: the group drained the accepted connection"
              s!"group accepted {report.group.accepted}, settled {report.group.settled}"
              (report.group.accepted == 1 && report.group.settled == 1)) && ok
            ok := (← checkThat
              s!"{label}: the inline selection reports no mailbox close report"
              s!"mailbox {s4DescribeMailboxReport (some report)}"
              (s4MailboxAbsent report)) && ok
            ok := (← checkThat s!"{label}: the route refused no connection after stop"
              s!"refusedConnections {report.refusedConnections}"
              (report.refusedConnections == 0)) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the control completed without a setup or client failure"
      (errorText (error : IO.Error))
    pure false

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
  ok := (← H1FastPathAdoptionContract.s1RunWindowScenario .single) && ok
  ok := (← H1FastPathAdoptionContract.s1RunWindowScenario .group) && ok
  ok := (← H1FastPathAdoptionContract.s1RunControls .single) && ok
  ok := (← H1FastPathAdoptionContract.s1RunControls .group) && ok
  ok := (← H1FastPathAdoptionContract.s3RunWindowScenario) && ok
  ok := (← H1FastPathAdoptionContract.s3RunControls) && ok
  ok := (← H1FastPathAdoptionContract.s300RunPipelinedScenario) && ok
  ok := (← H1FastPathAdoptionContract.s300RunEofControl) && ok
  ok := (← H1FastPathAdoptionContract.s300RunFallbackControls) && ok
  ok := (← H1FastPathAdoptionContract.s4RunWindowScenario) && ok
  ok := (← H1FastPathAdoptionContract.s4RunReadDeadlineControl) && ok
  ok := (← H1FastPathAdoptionContract.s4RunReadStopControl) && ok
  ok := (← H1FastPathAdoptionContract.s4RunInlineCancelControl) && ok
  ok := (← H1FastPathAdoptionContract.s4RunInlineFailureControl) && ok
  pure (if ok then 0 else 1)

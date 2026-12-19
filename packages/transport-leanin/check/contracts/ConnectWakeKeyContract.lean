/-
  Behavior contract for the outbound HTTP/2 dispatcher wake path keyed to the connection's lane.

  ### wake-key

  Actor: a Lean caller of `TransportLeanin.H2.Outbound` running as a task on driven lane 1 of a
  3-carrier `LeanIn.Runtime.Executor` under `Runtime.runCarriers`, reached through
  `Pinned.placeOn 1 .strict` inside a bootstrap `Runtime.connectPinned` body placed on lane 0 from
  the `runCarriers` root, while the main thread owns a separate `Runtime.withCarrierLoop` loop.
  The lane-1 task is not the carrier loop's owning thread and owns no loop; it executes on its
  carrier's registered lane.

  Boundary: the public `Outbound.connect`, `Session.openStream`, `StreamHandle.await` and
  `Session.close` only; the peer is an external loopback process (`fixtures/h2/h2-peer.c`, mode
  `two-stream-interleaved`) and the bootstrap dial targets a check-owned dummy loopback acceptor
  that accepts and holds the connection.

  Given: one 3-carrier executor and its lane-0 bootstrap `connectPinned` body live against the
  dummy acceptor; the tracked h2 peer running in mode `two-stream-interleaved` on loopback with its
  `PORT <n>` readiness line read; lane 0's carrier thread held continuously by the bootstrap body
  from its B-open cell wait through `Session.close` (the B-open wait and the foreign thread's
  `IO.wait` both execute inline on carrier 0's thread); lane 2 held by the lane-2 task's park on a
  release gate from after it publishes handle B until the foreign thread has recorded both stream
  outcomes, with the gate released before `Session.close`; so only lane 1 can drive the session
  while both streams open and await their responses, and lane 0 stays held through the close.

  When: the lane-0 bootstrap body places the issue task on lane 1 through `Pinned.placeOn 1
  .strict`. The lane-1 task calls `Outbound.connect` with `config := { clientKind := .pinned }`,
  the executor, the main thread's loop, fresh controls and the h2 peer's loopback address; it
  records the connect outcome in a check-owned cell and, on `.ok session`, opens stream A with
  `Session.openStream` for a bodyless GET `/a` and records that open outcome. The bootstrap body
  pushes a lane-2 task that calls `Session.openStream` for a bodyless GET `/b`, publishes handle B
  with its open outcome into a check-owned cell, and blocks on the release gate. The bootstrap
  body waits for B's published open cell, starts a foreign OS thread that awaits handle A then
  handle B through the public `StreamHandle.await`, records each handle's own outcome in its own
  check-owned cell, and releases the lane-2 gate only after both stream outcomes are stored, and
  blocks on that thread's completion through `Pinned.awaitShared` of `Task.Async.ofIO (IO.wait
  thread)`. After the foreign thread completes, the bootstrap body calls public `Session.close`
  and records its returned `Option Error` note. After `runCarriers` returns, the main thread
  releases the acceptor gate, joins the acceptor thread, stops the peer, and reports each
  assertion individually.

  Then:
    1. The recorded outcome of `Outbound.connect` from the lane-1 task is `.ok session` (it returns
       a session handle and does not return `.error`).
    2. Handle A's own awaited `Response` has status code 200, body byte-equal to `"first-body"`
       and version major 2.
    3. Handle B's own awaited `Response` has status code 201, body byte-equal to `"second"` and
       version major 2.
    4. `Session.close` returns `none`.

  Relation: handles A and B are distinct public handles bound to distinct requests `/a` and `/b`;
  each handle's await produces its own parsed response, so a swapped handle, body, status or a
  single shared outcome cannot satisfy both stream rows. Gate 2 opens only after both outcomes are
  stored, so lane 2 is held across both stream awaits, and lane 0's carrier thread stays held by
  the bootstrap body from the B-open wait through the close.

  Why: pins that the command wake and stream-completion latch key is the connection's actual lane
  `k = 1`, not a fixed worker 0: the command wake that releases the parked lane loop and the latch
  settlements that resume both foreign waiters must arrive on lane 1 while lane 0 (the bootstrap
  connection's lane) is held continuously by the bootstrap body from the B-open wait through the
  close and lane 2 (the sibling stream's issuing lane) is held from after it publishes handle B
  until both stream outcomes are recorded, with its gate released before the close; the
  two-stream interleaved peer requires both requests before answering and gives each stream its
  own response, so both the wake and completion paths are exercised.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root:

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build TransportLeanin &&
      artifacts=$(mktemp -d /tmp/transport-leanin-connect-wake-key.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
      timeout --kill-after=1s 20s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_common.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_mpsc.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so --run check/contracts/ConnectWakeKeyContract.lean "$artifacts/h2-peer"'
-/
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.H2.Outbound

open Http
open TransportLeanin

namespace TransportLeaninConnectWakeKeyContract

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- Report one boolean assertion with a caller-supplied failure detail. -/
def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance, so
byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-- Compare the bytes by content, so a body assertion binds the exact octets rather than a
rendering or a length. -/
def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- Assert one stream outcome is a parsed response with the expected status, body octets, and
version major 2 on the handle that produced it. -/
def checkResponseOutcome (label : String) (expectedStatus : Nat) (expectedBody : ByteArray)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) : IO Bool :=
  match outcome with
  | .error failure => do
      reportFailure label
        s!"expected a parsed response, got typed failure {reprStr failure}"
      pure false
  | .ok response => do
      let statusOk ← checkEq s!"{label}: the response status is {expectedStatus}"
        expectedStatus response.status.code
      let bodyOk ← checkEqBytes
        s!"{label}: the response body is exactly {describeBytes expectedBody}"
        expectedBody response.body
      let versionOk ← checkEq s!"{label}: the response version major is 2"
        2 response.version.major
      pure (statusOk && bodyOk && versionOk)

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  /-- Release the peer: kill it and reap the process; idempotent. -/
  stop : IO Unit

/-- Read one line from a pipe one byte at a time. The runtime's `read` may fill its requested count
before returning, so a one-byte request is what makes an unflushed-looking pipe safe. -/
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

/-- Start the tracked peer in `mode` and read the `PORT <n>` line it prints after binding an
ephemeral port on `127.0.0.1`. Any other readiness line, or a port outside 1..65535, is a named
setup failure. The peer is reaped on failure. -/
def startPeer (executable mode : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let reap : IO Unit := do
    try child.kill catch _ => pure ()
    try
      let _ ← child.wait
      pure ()
    catch _ => pure ()
  try
    let line ← readLineFrom child.stdout 128
    let text := line.trimAscii.toString
    let port? : Option Nat :=
      if text.startsWith "PORT " then
        (text.drop 5).toString.toNat?
      else
        none
    match port? with
    | some port =>
        if port == 0 || port > 65535 then
          reap
          throw (IO.userError
            s!"the loopback h2 peer reported port {port}, not a nonzero port in 1..65535")
        else do
          let stopped ← Std.Mutex.new false
          let stop : IO Unit := do
            let first ← stopped.atomically do
              let already ← get
              if already then
                return false
              else do
                set true
                return true
            if first then reap
          pure { port := port, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback h2 peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback h2 peer in mode {mode} failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        if error.toString.startsWith "setup: " then
          IO.println s!"FAIL setup: {error}"
        else
          reportFailure label s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-! ## The dummy acceptor -/

/-- One-shot readiness carrying the acceptor's bound port or the setup failure. -/
structure Ready where
  state : Std.Mutex (Option (Except String Nat))
  cv : Std.Condvar

def Ready.new : IO Ready := do
  pure { state := ← Std.Mutex.new none, cv := ← Std.Condvar.new }

def Ready.publish (ready : Ready) (r : Except String Nat) : IO Unit :=
  ready.state.atomically do
    if (← get).isNone then
      set (some r)
      ready.cv.notifyAll

def Ready.wait (ready : Ready) : IO (Except String Nat) :=
  ready.state.atomicallyOnce ready.cv
    (pred := do return (← get).isSome)
    (k := do
      match (← get) with
      | some r => return r
      | none => return .error "the dummy acceptor resolved no port")

/-- A one-shot release gate; a later wait observes it open without blocking again. -/
structure Gate where
  decided : Std.Mutex Bool
  cv : Std.Condvar

def Gate.new : IO Gate := do
  pure { decided := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

def Gate.release (gate : Gate) : IO Unit :=
  gate.decided.atomically do
    set true
    gate.cv.notifyAll

def Gate.wait (gate : Gate) : IO Unit :=
  gate.decided.atomicallyOnce gate.cv
    (pred := do pure (← get))
    (k := do pure ())

/-- Lift one IO action into a `Task.EAsync IO.Error` step, executed inline on the firing thread. -/
def ioAsync {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-- Run one IO action from a pinned body, resuming the pinned computation on the owner lane. -/
def pinnedIO {α : Type} (act : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)))

/-- The dummy acceptor's loop program: bind `127.0.0.1` ephemeral, publish the port, accept one
connection and hold it open until the release gate opens, then close the accepted connection. -/
def acceptorProgram (ready : Ready) (gate : Gate) : LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  let port :=
    match address with
    | .v4 a => a.port.toNat
    | .v6 a => a.port.toNat
  ioAsync (ready.publish (.ok port))
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let conn ← LeanIn.Runtime.Listener.accept listener hooks
  ioAsync (gate.wait)
  ioAsync do
    try LeanIn.Runtime.Io.close conn catch _ => pure ()
    try LeanIn.Runtime.Listener.close listener catch _ => pure ()

/-- The dedicated acceptor OS thread's body; its own carrier loop and executor are independent of
the scenario executor so the acceptor never occupies any of the scenario's lanes. -/
def acceptorMain (ready : Ready) (gate : Gate) : IO (Except String Unit) := do
  try
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let acceptorExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome ← LeanIn.Runtime.runOn lp acceptorExecutor (acceptorProgram ready gate)
      match outcome with
      | .ok () => pure (.ok ())
      | .error error =>
          ready.publish (.error (toString error))
          pure (.error (toString error))
  catch error =>
    ready.publish (.error (toString error))
    pure (.error (toString error))

/-! ## Scenario state -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def streamRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def addressOfPort (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def freshControls (executor : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  Controls.withoutStop hooks clock

/-- Check-owned cells recording each public outcome so the main thread can assert every row
after `runCarriers` joins. -/
structure Cells where
  connect : Std.Mutex (Option (Except TransportLeanin.Error Unit))
  openA : Std.Mutex (Option (Except TransportLeanin.H2.Outbound.StreamFailure Unit))
  openB : Std.Mutex (Option (Except TransportLeanin.H2.Outbound.StreamFailure
    TransportLeanin.H2.Outbound.StreamHandle))
  openBCv : Std.Condvar
  streamA : Std.Mutex (Option (Except TransportLeanin.H2.Outbound.StreamFailure Response))
  streamB : Std.Mutex (Option (Except TransportLeanin.H2.Outbound.StreamFailure Response))
  closeNote : Std.Mutex (Option (Option TransportLeanin.Error))
  notes : Std.Mutex (List String)

def Cells.new : IO Cells := do
  pure { connect := ← Std.Mutex.new none
         openA := ← Std.Mutex.new none
         openB := ← Std.Mutex.new none
         openBCv := ← Std.Condvar.new
         streamA := ← Std.Mutex.new none
         streamB := ← Std.Mutex.new none
         closeNote := ← Std.Mutex.new none
         notes := ← Std.Mutex.new [] }

def putCell {α : Type} (cell : Std.Mutex (Option α)) (value : α) : IO Unit :=
  cell.atomically do set (some value)

def peekCell {α : Type} (cell : Std.Mutex (Option α)) : IO (Option α) :=
  cell.atomically get

def recordNote (cells : Cells) (message : String) : IO Unit :=
  cells.notes.atomically do modify (fun notes => message :: notes)

/-- Publish stream B's open outcome (and handle) to the check-owned cell and wake any waiter. -/
def publishOpenB (cells : Cells)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure
      TransportLeanin.H2.Outbound.StreamHandle) : IO Unit := do
  cells.openB.atomically do
    set (some outcome)
    cells.openBCv.notifyAll

/-- Wait until the lane-2 task has recorded stream B's open outcome and handle. -/
def awaitOpenB (cells : Cells) :
    IO (Option (Except TransportLeanin.H2.Outbound.StreamFailure
      TransportLeanin.H2.Outbound.StreamHandle)) :=
  cells.openB.atomicallyOnce cells.openBCv
    (pred := do return (← get).isSome)
    (k := do return (← get))

/-- The result of the lane-1 issue task: the session when the connect returned `.ok`, and stream
A's handle when `openStream` returned one. -/
structure IssueResult where
  session? : Option TransportLeanin.H2.Outbound.Session
  handleA? : Option TransportLeanin.H2.Outbound.StreamHandle

/-- The lane-1 issue task: call `Outbound.connect` from driven lane 1 with the main thread's
carrier loop, then open stream A through `Session.openStream`. -/
def issueTask (cells : Cells) (peerPort : Nat) (executor : CheckExecutor)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : Controls) :
    LeanIn.Task.EAsync IO.Error IssueResult := do
  let config : Config := { clientKind := .pinned }
  let connectOutcome ← ioAsync
    (TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
      (addressOfPort peerPort))
  match connectOutcome with
  | .error error => do
      ioAsync (putCell cells.connect (.error error))
      pure { session? := none, handleA? := none }
  | .ok session => do
      ioAsync (putCell cells.connect (.ok ()))
      let openOutcome ← ioAsync
        (TransportLeanin.H2.Outbound.Session.openStream session
          (streamRequest peerPort "/a"))
      match openOutcome with
      | .error failure => do
          ioAsync (putCell cells.openA (.error failure))
          pure { session? := some session, handleA? := none }
      | .ok handle => do
          ioAsync (putCell cells.openA (.ok ()))
          pure { session? := some session, handleA? := some handle }

/-- The lane-2 task: open stream B, record its open outcome and handle in the check-owned cell,
then park on the second release gate, holding carrier 2's thread while the foreign thread awaits
both handles, until both stream outcomes are recorded (the gate is released before the close). -/
def openBTask (cells : Cells) (peerPort : Nat)
    (session : TransportLeanin.H2.Outbound.Session) (gate2 : Gate) :
    LeanIn.Task.EAsync IO.Error
      (Except TransportLeanin.H2.Outbound.StreamFailure
        TransportLeanin.H2.Outbound.StreamHandle) := do
  let outcome ← ioAsync
    (TransportLeanin.H2.Outbound.Session.openStream session
      (streamRequest peerPort "/b"))
  ioAsync (publishOpenB cells outcome)
  ioAsync (Gate.wait gate2)
  pure outcome

/-- The foreign OS thread's body: await whichever handles were opened and record each handle's
own terminal outcome in its cell, then release the lane-2 gate. It is an OS thread off every
lane, so the release cannot race a lane. -/
def foreignAwait (cells : Cells) (gate2 : Gate)
    (handleA? handleB? : Option TransportLeanin.H2.Outbound.StreamHandle) : IO Unit := do
  match handleA? with
  | some handle => do
      let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
      putCell cells.streamA outcome
  | none => pure ()
  match handleB? with
  | some handle => do
      let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
      putCell cells.streamB outcome
  | none => pure ()
  gate2.release

abbrev BootstrapOutcome :=
  Except LeanIn.Runtime.Io.ConnectFailure (LeanIn.Runtime.PinnedBodyExit Unit)

/-- Push one computation as a root item onto `worker`'s pinned lane, so only that worker's carrier
takes it and its context names that lane. -/
def pushPinned {α : Type} (e : CheckExecutor) (worker : Nat)
    (a : LeanIn.Task.Async α) : IO (LeanIn.Task.Task α) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join α))
  let cancel ← LeanIn.Task.Cancel.new
  let handle : LeanIn.Task.Task α := ⟨cell, cancel⟩
  let done : α → LeanIn.Task.Ctx → IO Unit := fun value ctx =>
    LeanIn.Task.settleCompleted handle ctx.resume value
  let item := LeanIn.Task.Item.ofIndexed (some cancel)
    (fun i => LeanIn.Runtime.fired cancel e a done i)
  let admission ← BaseIO.toIO
    (LeanIn.Sched.Executor.tryPushPinnedRaw e worker
      (LeanIn.Task.Item.sendable item).val)
  match admission with
  | .accepted => pure handle
  | .refused =>
      throw (IO.userError
        s!"setup: the executor refused the pinned placement on worker {worker}'s lane")

/-- The bootstrap `Runtime.connectPinned` body on lane 0: place the issue task on lane 1, start
the lane-2 stream-B task (parking carrier 2 on a release gate), start and block on the foreign
await thread, then close the session. Lane 0's carrier thread is occupied by this body from the
B-open wait through the close. -/
def bootstrapBody (cells : Cells) (peerPort : Nat) (executor : CheckExecutor)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : Controls) :
    LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned (Except IO.Error Unit) := fun _pc => do
  let issued ← LeanIn.Runtime.Pinned.placeOn 1 .strict
    (issueTask cells peerPort executor lp controls)
  match issued with
  | .error ioError => do
      pinnedIO (recordNote cells s!"the lane-1 issue task reported an error: {ioError}")
      pure (.ok ())
  | .ok issueResult =>
      match issueResult.session? with
      | none => pure (.ok ())
      | some session => do
          let gate2 ← pinnedIO Gate.new
          let _lane2Task ← pinnedIO
            (pushPinned executor 2 (openBTask cells peerPort session gate2))
          let handleB? ←
            match ← pinnedIO (awaitOpenB cells) with
            | some (.ok handle) => pure (some handle : Option TransportLeanin.H2.Outbound.StreamHandle)
            | some (.error _) => pure none
            | none => pure none
          let thread ← pinnedIO (IO.asTask
            (foreignAwait cells gate2 issueResult.handleA? handleB?)
            _root_.Task.Priority.dedicated)
          -- Hold lane 0 from the B-open wait through the close: this body and `IO.wait` execute
          -- inline on lane 0's carrier thread, so a session homed on lane 0 cannot progress until
          -- the foreign thread completes (which it cannot until both handles complete), and the
          -- close also executes inline on lane 0's carrier thread.
          let joined ← LeanIn.Runtime.Pinned.awaitShared
            (LeanIn.Runtime.Shared.ofEAsync
              (LeanIn.Task.EAsync.ofAsync
                (LeanIn.Task.Async.ofIO (IO.wait thread))))
          match joined with
          | .error ioError => pinnedIO (recordNote cells s!"the foreign await thread threw: {ioError}")
          | .ok () => pure ()
          let note ← pinnedIO (TransportLeanin.H2.Outbound.Session.close session)
          pinnedIO (putCell cells.closeNote note)
          pure (.ok ())

/-- The `runCarriers` root: place the bootstrap `connectPinned` task on lane 0 and await it. -/
def rootProgram (e : CheckExecutor) (bootstrap : LeanIn.Task.Async BootstrapOutcome) :
    LeanIn.Task.Async BootstrapOutcome := do
  let handle ← LeanIn.Task.Async.ofIO (pushPinned e 0 bootstrap)
  LeanIn.Task.Async.await handle

/-! ## Main -/

def describeConnectFailure : LeanIn.Runtime.Io.ConnectFailure → String
  | .timedOut => "timedOut"
  | .failed message => s!"failed({message})"
  | .local message => s!"local({message})"

def describeBootstrapOutcome (outcome : BootstrapOutcome) : String :=
  match outcome with
  | .ok (.done ()) => "the bootstrap episode completed"
  | .ok (.lost cause) => s!"the bootstrap episode was lost: {cause}"
  | .error failure => s!"the bootstrap connect failed: {describeConnectFailure failure}"

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback h2-peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback h2-peer executable is missing at {executable}"
        pure 1
      else do
        let ok ← withPeer executable "two-stream-interleaved" "wake-key"
            fun peer => do
          let label := "wake-key"
          let ready ← Ready.new
          let gate ← Gate.new
          let acceptorThread ← IO.asTask (acceptorMain ready gate)
            _root_.Task.Priority.dedicated
          match ← ready.wait with
          | .error detail => do
              gate.release
              let _ ← IO.wait acceptorThread
              IO.println s!"FAIL setup: starting the dummy acceptor failed: {detail}"
              pure false
          | .ok acceptorPort => do
              let cells ← Cells.new
              let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 3
              let controls ← freshControls executor
              let dummyAddress := addressOfPort acceptorPort
              let episode? ←
                try
                  let result ← LeanIn.Runtime.withCarrierLoop fun lp => do
                    let bootstrap : LeanIn.Task.Async BootstrapOutcome :=
                      LeanIn.Runtime.connectPinned (α := Unit) executor dummyAddress 5000
                        (fun pc => bootstrapBody cells peer.port executor lp controls pc)
                    LeanIn.Runtime.runCarriers executor 3 (rootProgram executor bootstrap)
                  pure (some result)
                catch error => do
                  reportFailure label s!"the scenario threw: {error}"
                  pure none
              gate.release
              let acceptorJoin ← IO.wait acceptorThread
              let acceptorOk ←
                match acceptorJoin with
                | .error ioError => do
                    reportFailure label s!"the acceptor thread threw: {ioError}"
                    pure false
                | .ok (.error detail) => do
                    reportFailure label s!"the acceptor reported: {detail}"
                    pure false
                | .ok (.ok ()) => pure true
              match episode? with
              | none => pure false
              | some (_carriers, bootstrapOutcome) => do
                  let connectCell ← peekCell cells.connect
                  let openA ← peekCell cells.openA
                  let openB ← peekCell cells.openB
                  let streamA ← peekCell cells.streamA
                  let streamB ← peekCell cells.streamB
                  let closeCell ← peekCell cells.closeNote
                  let notes ← cells.notes.atomically do return (← get).reverse
                  let bootstrapDescription := describeBootstrapOutcome bootstrapOutcome
                  let connectSummary :=
                    match connectCell with
                    | some (.ok ()) => "Outbound.connect returned .ok session"
                    | some (.error error) => s!"Outbound.connect returned {reprStr error}"
                    | none => bootstrapDescription

                  let connectOk ←
                    match connectCell with
                    | some (.ok ()) => do
                        IO.println
                          "PASS wake-key: connect from a driven lane returns .ok session"
                        pure true
                    | some (.error error) => do
                        reportFailure
                          "wake-key: connect from a driven lane returns .ok session"
                          s!"expected .ok session, got {reprStr error}"
                        pure false
                    | none => do
                        reportFailure
                          "wake-key: connect from a driven lane returns .ok session"
                          s!"no connect outcome was recorded ({bootstrapDescription})"
                        pure false

                  let streamAOk ←
                    match openA with
                    | some (.error failure) => do
                        reportFailure "wake-key: stream A handle"
                          s!"Session.openStream returned a typed failure: {reprStr failure}"
                        pure false
                    | _ =>
                        match streamA with
                        | some outcome =>
                            checkResponseOutcome "wake-key: stream A handle"
                              200 "first-body".toUTF8 outcome
                        | none => do
                            reportFailure "wake-key: stream A handle"
                              s!"no stream A outcome was recorded ({connectSummary})"
                            pure false

                  let streamBOk ←
                    match openB with
                    | some (.error failure) => do
                        reportFailure "wake-key: stream B handle"
                          s!"Session.openStream returned a typed failure: {reprStr failure}"
                        pure false
                    | _ =>
                        match streamB with
                        | some outcome =>
                            checkResponseOutcome "wake-key: stream B handle"
                              201 "second".toUTF8 outcome
                        | none => do
                            reportFailure "wake-key: stream B handle"
                              s!"no stream B outcome was recorded ({connectSummary})"
                            pure false

                  let closeOk ←
                    match closeCell with
                    | some note =>
                        checkThat "wake-key: Outbound.Session.close returns none"
                          (match note with
                           | none => "the condition was false"
                           | some error => s!"expected none, got some {reprStr error}")
                          note.isNone
                    | none => do
                        reportFailure "wake-key: Outbound.Session.close returns none"
                          s!"Session.close was not called ({connectSummary})"
                        pure false

                  let notesOk ←
                    match notes with
                    | [] => pure true
                    | _ => do
                        for note in notes do
                          reportFailure label s!"scenario note: {note}"
                        pure false

                  pure (connectOk && streamAOk && streamBOk && closeOk && notesOk && acceptorOk)
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-connect-wake-key-contract: all cases passed"
        else
          "FAIL transport-leanin-connect-wake-key-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninConnectWakeKeyContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninConnectWakeKeyContract.run args

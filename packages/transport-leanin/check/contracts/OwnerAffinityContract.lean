/-
  Behavior contract for the owner-affinity pooled HTTP/1.1 client under a competing carrier.

  ### owner-affinity-pool

  Actor: a Lean caller on the thread owning `lp` inside `LeanIn.Runtime.withCarrierLoop`,
  issuing public `TransportLeanin.pooledPool` and `Http.Session.Pool.send`/`sweep`. One live
  competing carrier runs on worker index 1 through `LeanIn.Runtime.startCarriersFrom e 1 1`,
  and worker 0's ordinary LIFO slot is occupied by a public pump (`LeanIn.Runtime.Spawn.spawn e
  .high` + `lp.driveOnce true` + `Executor.tickFor 0`).

  Boundary: public `TransportLeanin.pooledPool`, `Http.Session.Pool.send`,
  `Http.Session.Pool.sweep`, `LeanIn.Runtime.withCarrierLoop`, `Runtime.startCarriersFrom`,
  `Runtime.Spawn.spawn`, `Runtime.runOn`, `Io.CarrierLoop.driveOnce`, `Executor.tickFor`,
  `Executor.tryPushPinnedRaw`, `Carriers.tids`, `Carriers.loopObservations`,
  `Task.Join.value?`, and the loopback peer's process report only.

  Given: the tracked loopback HTTP/1.1 peer runs in mode `reuse-distinct-response` on loopback
  with its `PORT <n>` readiness line read; executor `e` has two workers; the main thread owns `lp`
  inside `withCarrierLoop` and is the only thread that drives worker 0 or `pooledPool`; the pump
  task is enqueued on worker 0's LIFO slot before carrier 1 starts; carrier 1's recorded thread id
  and loop observation name worker 1 with an owner and no carrier finished; carrier 1's
  shared-list reach is validated by Control A before any pool call.

  When: Control A calls public `Runtime.runOn lp e controlTid` while the pump is enabled and
  carrier 1 is live, recording the returned thread id. The first `Http.Session.Pool.send pool`
  issues a bodyless GET `/caller-a` through a `pooledPool` whose adapter is `.pinned`, whose idle
  limit is one per origin, whose idle lifetime is 1000 ms on an injected clock starting at 0, and
  whose `onCloseFailure` records into a check-owned list; it records the send outcome. A gate task
  is pushed onto worker 1's pinned lane, resolves its `entered` promise, and blocks inline on a
  one-shot gate; the main thread waits for `entered` and records that the gate task has not
  exited. The pump is disabled; Control B calls public `Runtime.runOn lp e controlTid` again,
  which drains the queued pump step, resolves the pump's stop join cell, and runs the shared root
  on the calling thread's worker-0 lane; the main thread records the returned thread id, the stop
  cell's value, and the gate task's still-false exited flag. The second `Http.Session.Pool.send
  pool` issues a bodyless GET `/caller-b` on the same pool and records its outcome. The idle clock
  is advanced to 2000 and public `Http.Session.Pool.sweep pool` is called, recording whether it
  completes and the close-failure list. The gate is then released and the gate task awaited on
  its `finished` promise, the carriers stop and join, and the peer is reaped (killed first when
  either exchange did not succeed, read to EOF and reaped normally when both did and the sweep
  completed). Each assertion reports individually; the process exits 0 only when every row passes.

  Then:
    1. Control A: the thread id returned by public `Runtime.runOn lp e controlTid` while the pump
       is enabled and carrier 1 is live equals the single carrier's own `Carriers.tids` entry and
       differs from the calling thread's `IO.getTID`.
    2. First response: the recorded `/caller-a` send outcome is `.ok response` with status code
       200 and body byte-equal to `"first"`.
    3. Carrier-1 hold: the gate task's `entered` promise resolved before the second send, and its
       exited flag is false when the second request is issued.
    4. Control B and pump stop: after the pump is disabled, `Runtime.runOn lp e controlTid` returns
       the calling thread's `IO.getTID`, different from carrier 1's thread id; the pump's stop
       join cell holds a value; and the gate task's exited flag is still false when the second
       request starts.
    5. Second response: the recorded `/caller-b` send outcome is `.ok response` with status code
       200 and body byte-equal to `"other"`.
    6. Close diagnostics: the sweep completes without an exception and the `onCloseFailure`
       recorder holds no entries.
    7. Peer report: the peer exited 0 with no malformed rows and a `DONE` row; it accepted exactly
       carrier 1; it reported exactly two request rows bound to accept 1 at ordinals 1 and 2 with
       request lines `GET /caller-a HTTP/1.1` and `GET /caller-b HTTP/1.1`; and each send's
       response body equals the path-selected body of that request row.

  Relation: the two public responses are bound to distinct request paths and to the peer's own
  request rows on the single accepted carrier: `first` answers `/caller-a` at accept 1, ordinal 1,
  and `other` answers `/caller-b` at accept 1, ordinal 2. Control A binds the shared-root runner
  to carrier 1's `Carriers.tids` under the pump, and Control B binds the shared-root runner to
  the calling thread's worker-0 lane while carrier 1 is held in its gate task and the pump is
  stopped. Each value is read from the public operation or process row that produced it.

  Why: pins that public `pooledPool`'s owner route keeps a pooled owner-affine connection and
  every carrier operation on worker 0's lane while a competing carrier is live and worker 0's
  ordinary LIFO slot is occupied by the pump, and that with carrier 1 held and the pump stopped
  the next pooled exchange still succeeds and reuses the same connection on its owner lane.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root:

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build TransportLeanin &&
      artifacts=$(mktemp -d /tmp/transport-leanin-owner-affinity-pool.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -o "$artifacts/peer" peer/peer.c -lssl -lcrypto &&
      timeout --kill-after=1s 30s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so --run check/contracts/OwnerAffinityContract.lean "$artifacts/peer"'
-/
import TransportLeanin
import TransportLeanin.Pool
import TransportLeanin.Config
import TransportLeanin.Error
import Http.Value
import Http.Session.Pool
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex

open Http
open TransportLeanin

namespace TransportLeaninOwnerAffinityContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

abbrev SendOutcome := Except IO.Error (Except Error Response)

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

def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

/-- A readable rendering of bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-- Report one assertion row: PASS with no detail, or FAIL with the joined problems. -/
def reportRow (label : String) (problems : List String) : IO Bool :=
  match problems with
  | [] => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label (String.intercalate "; " problems)
      pure false

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  child : IO.Process.Child { stdin := .null, stdout := .piped, stderr := .inherit }
  consumed : Std.Mutex Bool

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

def reapChild (child : IO.Process.Child
    { stdin := .null, stdout := .piped, stderr := .inherit }) : IO Unit := do
  try child.kill catch _ => pure ()
  try
    let _ ← child.wait
    pure ()
  catch _ => pure ()

/-- Start the tracked peer in `mode` and read the `PORT <n>` line it prints after binding an
ephemeral port on `127.0.0.1`. Any other readiness line, or a port outside 1..65535, is a named
setup failure. The peer is reaped on failure. -/
def startPeer (executable mode : String) : IO Peer := do
  let child : IO.Process.Child { stdin := .null, stdout := .piped, stderr := .inherit } ←
    IO.Process.spawn {
      cmd := executable
      args := #[mode]
      stdin := .null
      stdout := .piped
      stderr := .inherit }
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
        if port == 0 || port > 65535 then do
          reapChild child
          throw (IO.userError
            s!"the loopback peer reported port {port}, not a nonzero port in 1..65535")
        else do
          let consumed ← Std.Mutex.new false
          pure { port := port, child := child, consumed := consumed }
    | none => do
        reapChild child
        throw (IO.userError
          s!"the loopback peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error => do
    reapChild child
    throw error

/-- Claim the peer's output and exit status at most once. -/
def Peer.claim (peer : Peer) : IO Bool :=
  peer.consumed.atomically do
    if ← get then
      pure false
    else do
      set true
      pure true

/-- Read the peer's remaining stdout and reap its exit status. `killFirst` is used when the
second request never reached the peer, so the read cannot wait for a request that is not sent. -/
def Peer.finish (peer : Peer) (killFirst : Bool) : IO (Option (String × UInt32)) := do
  if !(← peer.claim) then
    pure none
  else do
    if killFirst then
      try peer.child.kill catch _ => pure ()
    let text ← peer.child.stdout.readToEnd
    let code ← peer.child.wait
    pure (some (text, code))

/-- Kill and reap a peer whose report was not read by the scenario. Idempotent. -/
def Peer.abandon (peer : Peer) : IO Unit := do
  if ← peer.claim then do
    try peer.child.kill catch _ => pure ()
    try
      let _ ← peer.child.stdout.readToEnd
      pure ()
    catch _ => pure ()
    try
      let _ ← peer.child.wait
      pure ()
    catch _ => pure ()

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback peer in mode {mode} failed: {error}"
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
      peer.abandon
      pure result

/-! ## The peer report -/

structure PeerRequest where
  accept : Nat
  ordinal : Nat
  head : ByteArray

structure PeerReport where
  accepts : Array Nat
  requests : Array PeerRequest
  bytes : Array (Nat × Nat)
  settled : Bool

def hexNibble? (character : Char) : Option Nat :=
  if '0' ≤ character && character ≤ '9' then
    some (character.toNat - '0'.toNat)
  else if 'a' ≤ character && character ≤ 'f' then
    some (10 + character.toNat - 'a'.toNat)
  else if 'A' ≤ character && character ≤ 'F' then
    some (10 + character.toNat - 'A'.toNat)
  else
    none

def parseHex (text : String) : Option ByteArray :=
  let rec go : List Char → Array UInt8 → Option (Array UInt8)
    | [], bytes => some bytes
    | high :: low :: rest, bytes =>
        match hexNibble? high, hexNibble? low with
        | some high, some low => go rest (bytes.push (UInt8.ofNat (high * 16 + low)))
        | _, _ => none
    | _, _ => none
  (go text.toList #[]).map ByteArray.mk

inductive PeerRow where
  | accept (id : Nat)
  | request (request : PeerRequest)
  | bytes (accept : Nat) (count : Nat)
  | settled
  | malformed (row : String)

def parsePeerRow (row : String) : PeerRow :=
  match row.splitOn " " with
  | ["ACCEPT", id] =>
      match id.toNat? with
      | some id => .accept id
      | none => .malformed row
  | ["REQUEST", accept, ordinal, byteCount, hex] =>
      match accept.toNat?, ordinal.toNat?, byteCount.toNat?, parseHex hex with
      | some accept, some ordinal, some byteCount, some head =>
          if head.size == byteCount && !head.isEmpty then
            .request { accept, ordinal, head }
          else
            .malformed row
      | _, _, _, _ => .malformed row
  | ["BYTES", accept, count] =>
      match accept.toNat?, count.toNat? with
      | some accept, some count => .bytes accept count
      | _, _ => .malformed row
  | ["DONE"] => .settled
  | _ => .malformed row

def parseReport (rows : Array String) : PeerReport × Array String :=
  let accepts := rows.filterMap fun row =>
    match parsePeerRow row with
    | .accept id => some id
    | _ => none
  let requests := rows.filterMap fun row =>
    match parsePeerRow row with
    | .request request => some request
    | _ => none
  let bytes := rows.filterMap fun row =>
    match parsePeerRow row with
    | .bytes accept count => some (accept, count)
    | _ => none
  let settled := rows.any fun row =>
    match parsePeerRow row with
    | .settled => true
    | _ => false
  let malformed := rows.filter fun row =>
    match parsePeerRow row with
    | .malformed _ => true
    | _ => false
  ({ accepts, requests, bytes, settled }, malformed)

def reportedHeadText (request : PeerRequest) : String :=
  (String.fromUTF8? request.head).getD ""

def reportedRequestLine (request : PeerRequest) : String :=
  match (reportedHeadText request).splitOn "\r\n" with
  | line :: _ => line
  | [] => ""

def reportedTarget? (request : PeerRequest) : Option String :=
  match (reportedRequestLine request).splitOn " " with
  | ["GET", target, "HTTP/1.1"] => some target
  | _ => none

/-- The peer's path-selected five-byte body for one request target. -/
def pathSelectedBody? : String → Option ByteArray
  | "/caller-a" => some "first".toUTF8
  | "/caller-b" => some "other".toUTF8
  | _ => none

/-! ## Gates, flags, and the pump -/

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

def readFlag (flag : Std.Mutex Bool) : IO Bool :=
  flag.atomically do pure (← get)

def writeFlag (flag : Std.Mutex Bool) (value : Bool) : IO Unit :=
  flag.atomically do set value

/-- The thread the current step runs on. -/
def controlTid : LeanIn.Task.Async Nat := do
  let tid ← monadLift (show BaseIO UInt64 from IO.getTID)
  return tid.toNat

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

/-- One pump step. It runs on worker 0's thread, so `lp.driveOnce` passes the owner check. The
order is fixed: drive the caller-owned loop, refresh worker 0's ordinary allowance, then either
enqueue the next step on worker 0's LIFO slot or resolve the stop cell and enqueue nothing. -/
partial def pumpStep {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (enabled : Std.Mutex Bool)
    (stopped : LeanIn.Task.Join Unit) : LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    if ← readFlag enabled then do
      let _ ← lp.driveOnce true
      e.tickFor 0
      if ← readFlag enabled then do
        let _ ← LeanIn.Runtime.Spawn.spawn e .high (pumpStep e lp enabled stopped)
        k () ctx
      else do
        LeanIn.Task.Join.resolve stopped ctx.resume ()
        k () ctx
    else do
      LeanIn.Task.Join.resolve stopped ctx.resume ()
      k () ctx⟩

/-- The carrier-1 gate task: resolve `entered` on carrier 1's thread, block inline on the gate,
then record completion and resolve `finished`. -/
def gateTask (entered finished : IO.Promise Unit) (gate : Gate)
    (exited : Std.Mutex Bool) : LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    let _ ← (BaseIO.toIO (IO.Promise.resolve () entered) : IO Unit)
    Gate.wait gate
    exited.atomically do set true
    let _ ← (BaseIO.toIO (IO.Promise.resolve () finished) : IO Unit)
    k () ctx⟩

/-! ## Scenario state -/

def freshControls (e : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  Controls.withoutStop hooks clock

def sendOutcome (pool : Http.Session.Pool Connection Error) (request : Request) :
    IO SendOutcome := do
  try pure (.ok (← Http.Session.Pool.send pool request))
  catch error => pure (.error error)

structure Observations where
  carrier1Tid : Nat
  callerTid : Nat
  controlATid : Nat
  controlBTid : Nat
  firstOutcome : SendOutcome
  secondOutcome : SendOutcome
  enteredResolved : Bool
  exitedBeforeSecond : Bool
  stoppedResolved : Bool
  sweepOutcome : Except IO.Error Unit
  closeFailures : List (Http.Session.Pool.Origin × Error)

def responseProblems (expectedBody : ByteArray) (outcome : SendOutcome) : List String :=
  match outcome with
  | .error error =>
      [s!"expected .ok response with status 200 and body {describeBytes expectedBody}, got the raised error {toString error}"]
  | .ok (.error error) =>
      [s!"expected .ok response with status 200 and body {describeBytes expectedBody}, got the pool's typed failure {reprStr error}"]
  | .ok (.ok response) =>
      (if response.status.code != 200 then
        [s!"the response status is {response.status.code}, not 200"]
       else [])
      ++ (if response.body != expectedBody then
        [s!"the response body is {describeBytes response.body}, not {describeBytes expectedBody}"]
       else [])

def closeProblems (sweepOutcome : Except IO.Error Unit)
    (failures : List (Http.Session.Pool.Origin × Error)) : List String :=
  let sweepPart :=
    match sweepOutcome with
    | .ok () => []
    | .error error => [s!"the sweep raised {toString error}"]
  let failurePart :=
    if failures.isEmpty then []
    else
      [s!"the close-failure hook recorded {failures.length} entries: "
        ++ String.intercalate ", "
          (failures.map fun (origin, error) =>
            s!"{reprStr origin}: {reprStr error}")]
  sweepPart ++ failurePart

def peerProblems (report? : Option PeerReport) (malformed : Array String)
    (exitCode : UInt32) (firstOutcome secondOutcome : SendOutcome) : List String :=
  Id.run do
    let mut problems : List String := []
    if exitCode != 0 then
      problems := problems ++ [s!"the peer exited with status {exitCode}, not 0"]
    if !malformed.isEmpty then
      problems := problems ++ [s!"malformed peer rows: {repr malformed}"]
    match report? with
    | none => return problems ++ ["the peer report was not read"]
    | some report =>
        if !report.settled then
          problems := problems ++ ["the peer reported no DONE row"]
        if report.accepts != #[1] then
          problems := problems ++
            [s!"the peer accepted carriers {repr report.accepts}, not exactly carrier 1"]
        if report.requests.size != 2 then
          problems := problems ++
            [s!"the peer reported {report.requests.size} request rows, not two"]
        let bindings := report.requests.map fun request => (request.accept, request.ordinal)
        if bindings != #[(1, 1), (1, 2)] then
          problems := problems ++
            [s!"the request bindings were {repr bindings}, not accept 1 at ordinals 1 and 2"]
        let expectations : List (String × ByteArray × Nat × SendOutcome) :=
          [("/caller-a", "first".toUTF8, 1, firstOutcome),
           ("/caller-b", "other".toUTF8, 2, secondOutcome)]
        for (path, expectedBody, ordinal, outcome) in expectations do
          match report.requests.find? fun request =>
              request.accept == 1 && request.ordinal == ordinal with
          | none =>
              problems := problems ++
                [s!"the peer reported no request row for {path} at accept 1, ordinal {ordinal}"]
          | some row =>
              let line := reportedRequestLine row
              if line != s!"GET {path} HTTP/1.1" then
                problems := problems ++
                  [s!"the accept 1, ordinal {ordinal} request line was {reprStr line}, not {reprStr s!"GET {path} HTTP/1.1"}"]
              let rowBody? := (reportedTarget? row).bind pathSelectedBody?
              match rowBody?, outcome with
              | some rowBody, .ok (.ok response) =>
                  if rowBody != expectedBody then
                    problems := problems ++
                      [s!"the {path} request row selects {describeBytes rowBody}, not {describeBytes expectedBody}"]
                  if response.body != rowBody then
                    problems := problems ++
                      [s!"the {path} response body is {describeBytes response.body}, not the row-selected {describeBytes rowBody}"]
              | _, _ =>
                  problems := problems ++
                    [s!"the {path} request row's path-selected body could not be bound to its response"]
        return problems

def scenario (executable : String) : IO Bool := do
  withPeer executable "reuse-distinct-response" "owner-affinity-pool" fun peer => do
    let label := "owner-affinity-pool"
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let observations? : Except IO.Error (Observations × List String) ←
      try
        let result ← LeanIn.Runtime.withCarrierLoop fun lp => do
          let callerTid : Nat := (← (show BaseIO UInt64 from IO.getTID)).toNat
          let enabled : Std.Mutex Bool ← Std.Mutex.new true
          let stopped : LeanIn.Task.Join Unit ← LeanIn.Task.Join.new
          let gate ← Gate.new
          let exited : Std.Mutex Bool ← Std.Mutex.new false
          let entered ← (IO.Promise.new : IO (IO.Promise Unit))
          let finished ← (IO.Promise.new : IO (IO.Promise Unit))
          let gatePushed ← IO.mkRef false
          let gateEntered ← IO.mkRef false
          let carsRef ← IO.mkRef (none : Option (LeanIn.Runtime.Carriers 256))
          let cleanupProblems ← IO.mkRef ([] : List String)
          let addCleanupProblem (message : String) : IO Unit :=
            cleanupProblems.modify fun problems => problems ++ [message]
          -- The pump's first step is enqueued before carrier 1 starts, so worker 0's LIFO slot is
          -- occupied while carrier 1 is live.
          let _pump ← LeanIn.Runtime.Spawn.spawn e .high (pumpStep e lp enabled stopped)
          let steps? : Except IO.Error Observations ←
            try
              let cars ← LeanIn.Runtime.startCarriersFrom e 1 1
              carsRef.set (some cars)
              -- Confirm carrier 1 is running by pushing a no-op item on its pinned lane and waiting
              -- for its own thread to resolve the promise.
              let started ← (IO.Promise.new : IO (IO.Promise Unit))
              BaseIO.toIO (LeanIn.Sched.Executor.pushPinnedRaw e 1
                (LeanIn.Task.Item.sendable
                  (LeanIn.Task.Item.ofAction
                    (BaseIO.toIO (IO.Promise.resolve () started)))).val)
              let _ ← IO.wait (IO.Promise.result? started)
              let tids ← LeanIn.Runtime.Carriers.tids cars
              let carrier1Tid ←
                match tids with
                | [tid] => pure tid.toNat
                | _ =>
                    throw (IO.userError
                      s!"setup: carrier 1 recorded thread ids {repr tids}, not one carrier")
              let observations ← LeanIn.Runtime.Carriers.loopObservations cars
              let named := observations.any fun observation =>
                observation.workerIndex == 1 && observation.ownerTid.isSome
              unless named do
                throw (IO.userError
                  "setup: carrier 1's loop observation does not name worker 1 with an owner thread")
              let running := !(← LeanIn.Runtime.Carriers.anyFinished cars)
              unless running do
                throw (IO.userError "setup: a carrier had already finished before the scenario ran")
              -- Control A: the pump holds worker 0's ordinary LIFO slot, so a shared-list runOn root
              -- is taken by carrier 1's thread.
              let controlATid ← LeanIn.Runtime.runOn lp e controlTid
              let idleSince ← IO.mkRef (0 : Nat)
              let closeFailures ←
                Std.Mutex.new ([] : List (Http.Session.Pool.Origin × Error))
              let pool ← pooledPool
                { maxIdlePerOrigin := 1
                  idleTtlMs := 1000
                  now := idleSince.get
                  onCloseFailure := fun origin error =>
                    closeFailures.atomically do
                      modify fun entries => entries ++ [(origin, error)] }
                { clientKind := .pinned
                  connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000 }
                e lp (freshControls e)
              let requestFor (path : String) : Request :=
                { method := .get
                  url := { scheme := "http", host := "127.0.0.1", port := some peer.port, path := path } }
              let firstOutcome ← sendOutcome pool (requestFor "/caller-a")
              -- Hold carrier 1 in a gate task on its pinned lane between the two requests.
              let _gateHandle ← pushPinned e 1 (gateTask entered finished gate exited)
              gatePushed.set true
              let _ ← IO.wait (IO.Promise.result? entered)
              gateEntered.set true
              -- Stop the pump and let the queued pump step resolve the stop cell; the runOn root then
              -- runs on the calling thread's worker-0 lane.
              writeFlag enabled false
              let controlBTid ← LeanIn.Runtime.runOn lp e controlTid
              let stoppedResolved ←
                match ← LeanIn.Task.Join.value? stopped with
                | some () => pure true
                | none => pure false
              let exitedBeforeSecond ← exited.atomically do pure (← get)
              let secondOutcome ← sendOutcome pool (requestFor "/caller-b")
              idleSince.set 2000
              let sweepOutcome : Except IO.Error Unit ←
                try pure (.ok (← Http.Session.Pool.sweep pool))
                catch error => pure (.error error)
              let closeList ← closeFailures.atomically do pure (← get)
              pure (.ok {
                carrier1Tid := carrier1Tid
                callerTid := callerTid
                controlATid := controlATid
                controlBTid := controlBTid
                firstOutcome := firstOutcome
                secondOutcome := secondOutcome
                enteredResolved := true
                exitedBeforeSecond := exitedBeforeSecond
                stoppedResolved := stoppedResolved
                sweepOutcome := sweepOutcome
                closeFailures := closeList })
            catch error => pure (.error error)
          -- Disable the pump, release the gate task, stop the carriers, and join them on every path.
          writeFlag enabled false
          if (← LeanIn.Task.Join.value? stopped).isNone && (← gateEntered.get) then
            -- Carrier 1 is held in the gate task, so worker 0's driver serves the queued pump step.
            try
              let _ ← LeanIn.Runtime.runOn lp e (pure () : LeanIn.Task.Async Unit)
              pure ()
            catch error => addCleanupProblem s!"draining the pump reported {error}"
          if ← gatePushed.get then
            gate.release
            try
              let _ ← IO.wait (IO.Promise.result? finished)
              pure ()
            catch error => addCleanupProblem s!"waiting for the gate task reported {error}"
          else
            gate.release
          if (← LeanIn.Task.Join.value? stopped).isNone then
            try
              let _ ← LeanIn.Runtime.runOn lp e (pure () : LeanIn.Task.Async Unit)
              pure ()
            catch error => addCleanupProblem s!"draining the pump after the gate release reported {error}"
          match ← carsRef.get with
          | some cars => do
              try
                LeanIn.Runtime.Carriers.stop cars
              catch error => addCleanupProblem s!"stopping the carriers reported {error}"
              try
                LeanIn.Runtime.Carriers.join cars
              catch error => addCleanupProblem s!"joining the carriers reported {error}"
          | none => pure ()
          let problems ← cleanupProblems.get
          match steps? with
          | .error error => throw error
          | .ok observations => pure (observations, problems)
        pure (.ok result)
      catch error => pure (.error error)
    match observations? with
    | .error error => do
        if error.toString.startsWith "setup: " then
          IO.println s!"FAIL setup: {error}"
        else
          reportFailure label s!"the scenario threw: {error}"
        pure false
    | .ok (obs, cleanupProblems) => do
        let secondSucceeded :=
          match obs.secondOutcome with
          | .ok (.ok _) => true
          | _ => false
        let sweepSucceeded :=
          match obs.sweepOutcome with
          | .ok () => true
          | _ => false
        let (report?, malformed, exitCode) : (Option PeerReport × Array String × UInt32) ←
          match ← peer.finish !(secondSucceeded && sweepSucceeded) with
          | some (text, code) =>
              let rows := ((text.splitOn "\n").filter fun row => !row.isEmpty).toArray
              let (report, malformed) := parseReport rows
              pure (some report, malformed, code)
          | none => pure (none, #["the peer report was not read"], 0)

        let controlAProblems : List String :=
          (if obs.controlATid == obs.carrier1Tid then []
           else [s!"the runOn root returned thread id {obs.controlATid}, not carrier 1's thread id {obs.carrier1Tid}"])
          ++ (if obs.controlATid != obs.callerTid then []
              else [s!"the runOn root returned the calling thread's thread id {obs.callerTid}"])
        let firstProblems := responseProblems "first".toUTF8 obs.firstOutcome
        let holdProblems : List String :=
          (if obs.enteredResolved then []
           else ["the carrier-1 gate task did not resolve its entered promise"])
          ++ (if !obs.exitedBeforeSecond then []
              else ["the gate task had already exited when the second request was issued"])
        let controlBProblems : List String :=
          (if obs.controlBTid == obs.callerTid then []
           else [s!"the runOn root returned thread id {obs.controlBTid}, not the calling thread's thread id {obs.callerTid}"])
          ++ (if obs.controlBTid != obs.carrier1Tid then []
              else [s!"the runOn root returned carrier 1's thread id {obs.carrier1Tid}"])
          ++ (if obs.stoppedResolved then []
              else ["the pump's stop join cell held no value"])
          ++ (if !obs.exitedBeforeSecond then []
              else ["the gate task had already exited when the second request was issued"])
        let secondProblems := responseProblems "other".toUTF8 obs.secondOutcome
        let closeRowProblems := closeProblems obs.sweepOutcome obs.closeFailures
        let peerRowProblems := peerProblems report? malformed exitCode obs.firstOutcome obs.secondOutcome

        let row1 ← reportRow
          "owner-affinity-pool: control — a shared-list runOn root runs on carrier 1's thread under the pump"
          controlAProblems
        let row2 ← reportRow
          "owner-affinity-pool: first request through pooledPool returns the peer's /caller-a response"
          firstProblems
        let row3 ← reportRow
          "owner-affinity-pool: carrier 1 is held in its gate task while the second request runs"
          holdProblems
        let row4 ← reportRow
          "owner-affinity-pool: control — after the pump stops a shared-list runOn root runs on the calling thread's worker-0 lane"
          controlBProblems
        let row5 ← reportRow
          "owner-affinity-pool: second request through pooledPool reuses the carrier and returns the peer's /caller-b response"
          secondProblems
        let row6 ← reportRow
          "owner-affinity-pool: the sweep closes the reused carrier with no close-failure diagnostics"
          closeRowProblems
        let row7 ← reportRow
          "owner-affinity-pool: the peer report binds one accepted carrier to both request paths"
          peerRowProblems
        let cleanupOk ←
          match cleanupProblems with
          | [] => pure true
          | _ => do
              reportFailure label
                s!"cleanup: {String.intercalate "; " cleanupProblems}"
              pure false
        pure (row1 && row2 && row3 && row4 && row5 && row6 && row7 && cleanupOk)

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println s!"FAIL setup: the loopback peer executable is missing at {executable}"
        pure 1
      else do
        let ok ← scenario executable
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-owner-affinity-pool-contract: all assertions passed"
        else
          "FAIL transport-leanin-owner-affinity-pool-contract: one or more assertions failed")
        pure (if ok then 0 else 1)

end TransportLeaninOwnerAffinityContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninOwnerAffinityContract.run args

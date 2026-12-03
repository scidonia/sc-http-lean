/-
  The suite-owned loopback peer and its structured record stream.

  `fixtures/pool-peer.c` is compiled into a temporary directory and started on `127.0.0.1` with
  an ephemeral port. It keeps reading request heads on each accepted connection, so a persistent
  response can carry a second exchange, and it prints one structured line per event:

    ACCEPT <accept-id>
    REQUEST <accept-id> <ordinal> <target>
    CLOSE <accept-id>          the client ended the connection
    ERROR <detail>             the peer aborted an operation (for example a barrier timeout)

  A reader task parses those lines into `Event`s behind one mutex that also guards whether the
  stream has finished and the first reader `IO.Error`, and `waitFor` blocks on the peer's
  condition variable until the accumulated records satisfy a caller's predicate, a peer failure
  record arrives, or the stream ends. A waiter registers as waiting under that mutex before it
  rechecks completeness and sleeps, so a terminal write and its notification cannot slip between
  a false check and the sleep. The peer waits on condition variables rather than elapsed time;
  the harness does the same, and the peer's two-accept barrier is bounded by a ten-second
  monotonic deadline that reports an `ERROR` record instead of waiting forever.

  A clean end of the record stream is not a failure. A reader `IO.Error` is kept separately from
  that clean EOF, stored before the stream is marked finished, and published with context by
  `Shared.await`, `Peer.waitFor`, and peer cleanup.

  The child's stderr is piped and drained by its own task for the peer's whole lifetime, so a
  diagnostic written mid-run cannot fill the pipe and stall the peer. Cleanup joins that drain
  after the child is reaped and reports any captured text as a failing cleanup carrying the
  child's bytes; a peer that never reaches readiness reports the stderr it wrote before exiting
  the same way.

  The peer is a test fixture: `withPeer` always stops it and removes the temporary build
  directory, including when the case body reports a failure or throws.
-/
import Peer
import SuiteReport
import Std.Sync.Mutex

namespace PoolPeer

open SuitePeer

/-- One structured record from the peer. -/
inductive Event where
  /-- A connection was accepted; `acceptId` is the peer's one-based accept number. -/
  | accept (acceptId : Nat)
  /-- A request head arrived on `acceptId`; `ordinal` is one-based within that connection. -/
  | request (acceptId : Nat) (ordinal : Nat) (target : String)
  /-- The peer observed the client end the connection. -/
  | close (acceptId : Nat)
  /-- The peer aborted an operation, for example when its two-accept barrier timed out. -/
  | failure (detail : String)
deriving Repr, BEq

/-- Parse one line of the peer's record stream. An unparsable line is ignored. -/
def parseLine (line : String) : Option Event :=
  match line.splitOn " " with
  | ["ACCEPT", id] => id.toNat?.map Event.accept
  | ["REQUEST", id, ordinal, target] => do
      let acceptId ← id.toNat?
      let ordinal ← ordinal.toNat?
      pure (Event.request acceptId ordinal target)
  | ["CLOSE", id] => id.toNat?.map Event.close
  | ["ERROR", detail] => some (Event.failure detail)
  | _ => none

/-- The first peer-failure record in `events`, if any. -/
def peerFailure? (events : Array Event) : Option String :=
  events.findSome? fun event =>
    match event with
    | .failure detail => some detail
    | _ => none

/-- The reader state guarded by one mutex: the accumulated records, whether reading has ended,
the first reader `IO.Error` seen (distinct from a clean end of stream), and the number of waiters
registered as waiting before they recheck completeness. -/
structure SharedState where
  events : Array Event
  finished : Bool
  readerError : Option IO.Error
  waiting : Nat

/-- The reader's guarded state and its wake signal. -/
structure Shared where
  state : Std.Mutex SharedState
  cv : Std.Condvar

def Shared.new : IO Shared := do
  let state : Std.Mutex SharedState ← Std.Mutex.new {
    events := (#[] : Array Event)
    finished := false
    readerError := (none : Option IO.Error)
    waiting := 0 }
  let cv ← Std.Condvar.new
  pure { state, cv }

def Shared.record (shared : Shared) (event : Event) : IO Unit :=
  shared.state.atomically do
    modify fun state => { state with events := state.events.push event }
    shared.cv.notifyAll

def Shared.finish (shared : Shared) : IO Unit :=
  shared.state.atomically do
    modify fun state => { state with finished := true }
    shared.cv.notifyAll

/-- Record the first reader `IO.Error`, then mark the stream finished and wake every waiter. A
later read error never replaces the first one. -/
def Shared.fail (shared : Shared) (error : IO.Error) : IO Unit :=
  shared.state.atomically do
    let state ← get
    let state :=
      if state.readerError.isNone then { state with readerError := some error } else state
    set { state with finished := true }
    shared.cv.notifyAll

/-- Publish a stored reader failure with the phase that observed it. A clean stream has no
stored error and passes unchanged. -/
def Shared.checkReader (shared : Shared) (phase : String) : IO Unit := do
  let error? ← shared.state.atomically do return (← get).readerError
  match error? with
  | some error =>
      throw (IO.userError s!"pool peer reader failed during {phase}: {error}")
  | none => pure ()

/-- Read the peer's record stream one line at a time. An empty line is a clean end of stream; a
thrown `IO.Error` is stored as the reader failure before the stream finishes, and the two stay
distinct. -/
partial def readEventsFrom (shared : Shared) (nextLine : IO String) : IO Unit := do
  let line? ←
    try do
      let line ← nextLine
      pure (some line)
    catch error => do
      shared.fail error
      pure none
  match line? with
  | none => pure ()
  | some line =>
      let text := line.trimAscii.toString
      if text.isEmpty then
        shared.finish
      else do
        match parseLine text with
        | some event => shared.record event
        | none => pure ()
        readEventsFrom shared nextLine

/-- Read the peer's record stream from a live pipe handle. -/
def readEvents (shared : Shared) (handle : IO.FS.Handle) : IO Unit :=
  readEventsFrom shared (readLineFrom handle 4096)

/-- Block until `wanted` holds over the accumulated records, a peer-failure record arrives, the
stream ends, or a reader error was stored; a stored reader error is then published with context.
The waiter registers as waiting under the state mutex before it rechecks that predicate and
sleeps, so a terminal write and its notification cannot slip between a false check and the
sleep. -/
def Shared.await (shared : Shared) (wanted : Array Event → Bool) : IO (Array Event) := do
  let events ← shared.state.atomically do
    modify fun state => { state with waiting := state.waiting + 1 }
    shared.cv.notifyAll
    shared.cv.waitUntil shared.state.mutex (pred := do
      let state ← get
      return wanted state.events || (peerFailure? state.events).isSome ||
        state.finished || state.readerError.isSome)
    modify fun state => { state with waiting := state.waiting - 1 }
    return (← get).events
  shared.checkReader "waiting"
  pure events

/-- Block, without an elapsed-time delay, until at least one `await` call is parked on the shared
condition variable. The observer must acquire the same lock, so it returns only after the waiter
has released the lock into its sleep. -/
def Shared.whenParked (shared : Shared) : IO Unit :=
  shared.state.atomicallyOnce shared.cv
    (pred := do return (← get).waiting > 0)
    (k := do return ())

/-- One running peer. -/
structure Peer where
  port : Nat
  shared : Shared
  stop : IO Unit

/-- The records observed so far. -/
def Peer.events (peer : Peer) : IO (Array Event) :=
  peer.shared.state.atomically do return (← get).events

/-- Block until the records satisfy `wanted`, a peer-failure record arrives, or the stream ends;
a stored reader error is thrown with its phase and cause. -/
def Peer.waitFor (peer : Peer) (wanted : Array Event → Bool) : IO (Array Event) :=
  peer.shared.await wanted

/-- The tracked `tests/suite/fixtures` directory. The documented command runs from
`tests/suite`; the second candidate supports a run from the repository root. -/
def locateFixtures : IO System.FilePath := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd / "fixtures",
    cwd / ".." / ".." / "tests" / "suite" / "fixtures"]
  let mut found : Option System.FilePath := none
  for candidate in candidates do
    if (← System.FilePath.pathExists (candidate / "pool-peer.c")) then
      if found.isNone then
        found := some candidate
  match found with
  | some directory => pure directory
  | none =>
    throw (IO.userError
      s!"the pool peer source was not found from {cwd}; run the suite from tests/suite")

/-- Append the peer's stderr to `sink` in bounded chunks until the pipe closes. The drain runs as
its own task while the peer is live, so a child that writes a diagnostic cannot block on a full
pipe. -/
partial def readStderr (sink : Std.Mutex ByteArray) (handle : IO.FS.Handle) : IO Unit := do
  let chunk ← handle.read 4096
  if chunk.size == 0 then
    pure ()
  else do
    sink.atomically do modify fun bytes => bytes ++ chunk
    readStderr sink handle

/-- Join the stderr drain after the child is reaped and report what it captured. A failed drain is
reported with the bytes read so far, and any captured text is a failing cleanup: the peer's
diagnostics are not swallowed. -/
def checkStderr (sink : Std.Mutex ByteArray)
    (reader : Task (Except IO.Error Unit)) : IO Unit := do
  let outcome ← IO.wait reader
  let captured ← sink.atomically do return (← get)
  let text := (String.fromUTF8? captured |>.getD "").trimAscii.toString
  match outcome with
  | .error error =>
      throw (IO.userError s!"pool peer stderr reader failed: {error}: {text}")
  | .ok () =>
      if !text.isEmpty then
        throw (IO.userError s!"pool peer wrote to stderr: {text}")

/-- Compile the peer source into a temporary directory and start it, then attach the record
reader and start draining its stderr. The peer prints only its `PORT <n>` line before this
returns. -/
def start (fixturesDir : System.FilePath) : IO Peer := do
  let tempDir ← IO.FS.createTempDir
  let executable := tempDir / "pool-peer"
  let source := fixturesDir / "pool-peer.c"
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
          "-o", executable.toString, source.toString] }
    catch error => do
      throwAfterCleanup
        s!"cc could not be started for the pool peer: {error}"
        (removeTemp tempDir)
  if compiled.exitCode != 0 then do
    throwAfterCleanup
      s!"cc failed to build the pool peer: {compiled.stderr.trimAscii.toString}"
      (removeTemp tempDir)
  let child ←
    try
      IO.Process.spawn {
        cmd := executable.toString
        args := #[fixturesDir.toString]
        stdin := .null
        stdout := .piped
        stderr := .piped }
    catch error => do
      throwAfterCleanup
        s!"the pool peer could not be started: {error}"
        (removeTemp tempDir)
  let stderrSink ← Std.Mutex.new ByteArray.empty
  let stderrReader ←
    IO.asTask (readStderr stderrSink child.stderr) _root_.Task.Priority.dedicated
  -- Stop the child, then join its stderr drain, so a failed startup also reports what the peer
  -- wrote before exiting.
  let stopChildAndReport : IO Unit := do
    stopAndRemove child tempDir
    checkStderr stderrSink stderrReader
  let line ←
    try
      readLineFrom child.stdout 128
    catch error => do
      throwAfterCleanup
        s!"reading the pool peer readiness line failed: {error}"
        stopChildAndReport
  let text := line.trimAscii.toString
  let port? : Option Nat :=
    if text.startsWith "PORT " then
      (text.drop 5).toString.toNat?
    else
      none
  match port? with
  | some port => do
      let shared ← Shared.new
      let reader ← IO.asTask (readEvents shared child.stdout) _root_.Task.Priority.dedicated
      let stopped ← IO.mkRef false
      pure {
        port
        shared
        stop := do
          if !(← stopped.get) then do
            stopAndRemove child tempDir
            stopped.set true
          -- Join both readers after the child is reaped: the record reader has seen the pipe
          -- close and stored any `IO.Error`, and the stderr drain has received every diagnostic
          -- the child wrote.
          let _ ← IO.wait reader
          -- Both readers are joined and the child is reaped, so each cleanup check can run to
          -- completion without the other. Attempt both independently; a failure in one must not
          -- hide the other. The reader failure stays primary, with the stderr outcome appended
          -- when both checks fail.
          let readerOutcome ← attempt (shared.checkReader "cleanup")
          let stderrOutcome ← attempt (checkStderr stderrSink stderrReader)
          match readerOutcome, stderrOutcome with
          | .ok (), .ok () => pure ()
          | .error error, .ok () => throw error
          | .ok (), .error error => throw error
          | .error readerError, .error stderrError =>
              throw (IO.userError s!"{readerError}; pool peer cleanup failed: {stderrError}") }
  | none =>
    throwAfterCleanup
      s!"the pool peer printed {reprStr text} instead of a port line"
      stopChildAndReport

/-- Start one peer, run `body`, and always stop the peer afterwards. A body failure is preserved
while a cleanup failure is reported beside it. -/
def withPeer {α : Type} (body : Peer → IO α) : IO α := do
  let fixturesDir ← locateFixtures
  let peer ← start fixturesDir
  let result ← attempt (body peer)
  let stopped ← attempt peer.stop
  match result with
  | .error error =>
      match stopped with
      | .ok () => throw error
      | .error stopError =>
          throw (IO.userError s!"{error}; pool peer cleanup failed: {stopError}")
  | .ok value =>
      match stopped with
      | .ok () => pure value
      | .error stopError =>
          throw (IO.userError s!"pool peer cleanup failed: {stopError}")

/-- The reader seam contract: waiters park while their predicate is false and are woken by a
terminal write; an injected `IO.userError` from `nextLine` is stored as a reader failure and
published with context by the parked waiter and by cleanup, while an empty line is a clean EOF
that finishes the stream without a reader failure and wakes its parked waiter. -/
def runReaderContract : IO Bool :=
  SuiteReport.runCase "POOL-peer-reader" fun failures => do
    let failed ← Shared.new
    let failedPeer : Peer := {
      port := 0,
      shared := failed,
      stop := failed.checkReader "cleanup" }
    let failedWaiter ← IO.asTask
      (failedPeer.waitFor fun _ => false) _root_.Task.Priority.dedicated
    failed.whenParked
    readEventsFrom failed (throw (IO.userError "injected reader failure"))
    let waiterFailure : Option String :=
      match ← IO.wait failedWaiter with
      | .error (.userError message) => some message
      | _ => none
    let a ←
      match waiterFailure with
      | some message =>
          failures.true "POOL-peer-reader: the waiter publishes the injected read error" <|
            (message.splitOn "pool peer reader failed").length > 1 &&
              (message.splitOn "injected reader failure").length > 1
      | none => do
          failures.add "POOL-peer-reader: the waiter publishes the injected read error"
            "the waiter did not throw an IO.userError"
          pure false
    let cleanupFailure ←
      try
        failedPeer.stop
        pure (none : Option String)
      catch error =>
        match error with
        | .userError message => pure (some message)
        | _ => pure none
    let b ←
      match cleanupFailure with
      | some message =>
          failures.true "POOL-peer-reader: cleanup publishes the injected read error" <|
            (message.splitOn "pool peer reader failed during cleanup").length > 1 &&
              (message.splitOn "injected reader failure").length > 1
      | none => do
          failures.add "POOL-peer-reader: cleanup publishes the injected read error"
            "cleanup did not throw an IO.userError"
          pure false
    let clean ← Shared.new
    let cleanWaiter ← IO.asTask
      (clean.await fun _ => false) _root_.Task.Priority.dedicated
    clean.whenParked
    readEventsFrom clean (pure "")
    let cleanEvents ←
      match ← IO.wait cleanWaiter with
      | .ok events => pure events
      | .error error => throw error
    let cleanError ← clean.state.atomically do return (← get).readerError
    let c ← failures.true "POOL-peer-reader: empty input is a clean EOF without a read error"
      (cleanEvents.isEmpty && cleanError.isNone)
    pure (a && b && c)

end PoolPeer

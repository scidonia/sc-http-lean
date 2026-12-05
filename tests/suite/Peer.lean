/-
  The tracked fixture peer and the suite's fixture directory.

  The peer source and the static response files live in `fixtures/suite/`. `start` compiles the
  C source into a temporary directory outside the repository and starts it; the peer binds only
  `127.0.0.1`, prints the ephemeral port it chose, and serves one connection per accept on a
  detached thread, so a stalled connection cannot block later cases. The process is killed and
  reaped by `stop`, which also removes the temporary directory.

  Every response is read from a tracked file; nothing is generated and no public network is
  reached. The `/stall` target reads the request and sends no response, which is the only peer
  behavior the two real-clock deadline cases use. The `/early-head` target sends a complete
  `Content-Length: 0` status-200 response before it consumes any request body byte, then waits
  for the explicit `/early-head-reset` control; that control abortively closes the request
  connection and acknowledges only after the close, so a later request-body write observes the
  reset. `resetEarlyHead` sends that control and waits for the acknowledgement.

  `FirstEventGate` and `earlyHeadBodySource` are the synchronized pieces the early-head case
  builds on: a one-shot body source whose first pull records whether the route had already
  returned, and the route-return/first-pull race the case waits on. No clock, timeout, or
  polling decides either.
-/
import Http.Value
import Std.Sync.Mutex
import Std.Async.Basic
import Std.Async.TCP

namespace SuitePeer

structure FixturePeer where
  /-- The loopback port the peer bound. -/
  port : Nat
  /-- Kill and reap the peer and remove its temporary build directory. -/
  stop : IO Unit

/-- Send the explicit reset control to the peer. The peer abortively closes every armed
`/early-head` connection and writes its acknowledgement only after that close, so this action
returns once a later request-body write can observe the reset. The control is the peer's
`/early-head-reset` target over its loopback listener. -/
def resetEarlyHead (port : Nat) : IO Unit := do
  let client ← Std.Async.TCP.Socket.Client.mk
  let address : Std.Net.SocketAddress :=
    .v4 { addr := .ofParts 127 0 0 1, port := UInt16.ofNat port }
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client
    "GET /early-head-reset HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8)
  let mut reading := true
  while reading do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 4096) with
    | none => reading := false
    | some _ => pure ()

def attempt {α : Type} (action : IO α) : IO (Except IO.Error α) := do
  try
    pure (.ok (← action))
  catch error =>
    pure (.error error)

/-- Preserve a primary failure while reporting cleanup failures; cleanup always runs. -/
def withCleanup {α : Type} (action : IO α) (cleanups : Array (String × IO Unit)) :
    IO α := do
  let result ← attempt action
  let mut failures : Array String := #[]
  for (label, cleanup) in cleanups do
    match ← attempt cleanup with
    | .ok _ => pure ()
    | .error error => failures := failures.push s!"{label}: {error}"
  let detail := String.intercalate "; " failures.toList
  match result with
  | .ok value =>
      if failures.isEmpty then
        pure value
      else
        throw (IO.userError s!"cleanup failed: {detail}")
  | .error primary =>
      if failures.isEmpty then
        throw primary
      else
        throw (IO.userError s!"{primary}; cleanup failed: {detail}")

def throwAfterCleanup {α : Type} (message : String) (cleanup : IO Unit) : IO α :=
  withCleanup (throw (IO.userError message)) #[("temporary directory", cleanup)]

def removeTemp (tempDir : System.FilePath) : IO Unit :=
  IO.FS.removeDirAll tempDir

def stopChild {stdio : IO.Process.StdioConfig} (child : IO.Process.Child stdio) : IO Unit := do
  match ← attempt child.kill with
  | .ok _ =>
      match ← attempt child.wait with
      | .ok _ => pure ()
      | .error error => throw (IO.userError s!"fixture peer wait failed: {error}")
  | .error killError =>
      match ← attempt child.tryWait with
      | .ok (some _) => pure ()
      | .ok none => throw (IO.userError s!"fixture peer kill failed: {killError}")
      | .error statusError =>
          throw (IO.userError
            s!"fixture peer kill failed: {killError}; status check failed: {statusError}")

def stopAndRemove {stdio : IO.Process.StdioConfig}
    (child : IO.Process.Child stdio) (tempDir : System.FilePath) : IO Unit :=
  withCleanup (pure ()) #[
    ("fixture peer", stopChild child),
    ("temporary directory", removeTemp tempDir)]

/-- Read one line from a pipe one byte at a time. A one-byte request makes an unflushed-looking
pipe safe, because the read cannot over-read past the newline. -/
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

/-- The tracked `fixtures/suite` directory. The documented command runs from `tests/suite`, and
a run from the repository root finds it through the first candidate. -/
def locateFixtures : IO System.FilePath := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd / "fixtures" / "suite",
    cwd / ".." / ".." / "fixtures" / "suite"]
  let mut found : Option System.FilePath := none
  for candidate in candidates do
    if (← System.FilePath.pathExists (candidate / "peer.c")) then
      if found.isNone then
        found := some candidate
  match found with
  | some directory => pure directory
  | none =>
    throw (IO.userError
      s!"the fixture peer source was not found from {cwd}; run the suite from tests/suite")

/-- Read one tracked response fixture by file name from `fixtures/suite/responses/`. -/
def readResponse (fixturesDir : System.FilePath) (name : String) : IO ByteArray :=
  IO.FS.readBinFile (fixturesDir / "responses" / name)

/-- The first of two events, with no clock deciding the winner. `true` means the route returned
before the request body source's first pull; `false` means the first pull happened first. -/
structure FirstEventGate where
  private state : Std.Mutex (Option Bool)
  private cv : Std.Condvar

namespace FirstEventGate

def new : IO FirstEventGate := do
  pure { state := ← Std.Mutex.new none, cv := ← Std.Condvar.new }

/-- Mark an event, keeping the first mark. -/
def mark (gate : FirstEventGate) (route : Bool) : IO Unit :=
  gate.state.atomically do
    if (← get).isNone then
      set (some route)
      gate.cv.notifyAll

/-- Wait for the first event; `true` means the route returned first. -/
def wait (gate : FirstEventGate) : IO Bool :=
  gate.state.atomicallyOnce gate.cv
    (pred := do return (← get).isSome)
    (k := do return (← get).getD false)

end FirstEventGate

/-- A request body source whose first pull records whether the route had already returned,
resolves `sourcePulled`, marks `gate` for the first-pull event, and then blocks on
`sourceRelease`. The next pull ends the source. A synchronous route that writes the whole body
before returning can therefore settle once the case releases the gate, and the recorded
ordering is the promise relation the case asserts. -/
def earlyHeadBodySource (gate : FirstEventGate) (sourcePulled : IO.Promise Unit)
    (sourceRelease : IO.Promise Unit) (routeReturned : IO.Promise Unit) (order : IO.Ref Bool) :
    Http.BodySource :=
  { length := none
    openReader := do
      let pulls ← IO.mkRef 0
      let piece := ByteArray.mk (Array.replicate 1024 (0x61 : UInt8))
      pure {
        next := do
          let count ← pulls.get
          pulls.set (count + 1)
          if count == 0 then do
            order.set (← routeReturned.isResolved)
            sourcePulled.resolve ()
            gate.mark false
            let _ ← IO.wait sourceRelease.result?
            pure (.piece piece)
          else
            pure .end } }

/-- Compile the tracked C peer into a temporary directory and start it. The peer's own stdout
carries only the `PORT <n>` line, which this reads before returning. A failure at any step kills
the process and removes the temporary directory. -/
def start (fixturesDir : System.FilePath) : IO FixturePeer := do
  let tempDir ← IO.FS.createTempDir
  let executable := tempDir / "http-suite-peer"
  let source := fixturesDir / "peer.c"
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
          "-o", executable.toString, source.toString] }
    catch error => do
      throwAfterCleanup
        s!"cc could not be started for the fixture peer: {error}"
        (removeTemp tempDir)
  if compiled.exitCode != 0 then do
    throwAfterCleanup
      s!"cc failed to build the fixture peer: {compiled.stderr.trimAscii.toString}"
      (removeTemp tempDir)
  let child ←
    try
      IO.Process.spawn {
        cmd := executable.toString
        args := #[fixturesDir.toString]
        stdin := .null
        stdout := .piped
        stderr := .null }
    catch error => do
      throwAfterCleanup
        s!"the fixture peer could not be started: {error}"
        (removeTemp tempDir)
  let line ←
    try
      readLineFrom child.stdout 128
    catch error => do
      throwAfterCleanup
        s!"reading the fixture peer readiness line failed: {error}"
        (stopAndRemove child tempDir)
  let text := line.trimAscii.toString
  let port? : Option Nat :=
    if text.startsWith "PORT " then
      (text.drop 5).toString.toNat?
    else
      none
  match port? with
  | some port =>
    let stopped ← IO.mkRef false
    pure {
      port
      stop := do
        if !(← stopped.get) then do
          stopAndRemove child tempDir
          stopped.set true }
  | none =>
    throwAfterCleanup
      s!"the fixture peer printed {reprStr text} instead of a port line"
      (stopAndRemove child tempDir)

/-- A request body source that resolves one promise when its reader is opened and another when the
first piece is pulled. The source declares the one byte it supplies, so a peer observing the wire
body sees exactly that byte and no chunk framing. The positive control in a close or stop case
pulls it once, proving both source effects are observable; the target case asserts they stay
unresolved across its own action. -/
def sourceEffectBodySource (readerOpened : IO.Promise Unit) (firstPulled : IO.Promise Unit) :
    Http.BodySource :=
  { length := some 1
    openReader := do
      readerOpened.resolve ()
      let pulls ← IO.mkRef 0
      pure {
        next := do
          let count ← pulls.get
          pulls.set (count + 1)
          if count == 0 then do
            firstPulled.resolve ()
            pure (.piece (ByteArray.mk #[0x61]))
          else
            pure .end } }

/-- Open a loopback control connection to the fixture peer. -/
private def connectControl (port : Nat) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  let address : Std.Net.SocketAddress :=
    .v4 { addr := .ofParts 127 0 0 1, port := UInt16.ofNat port }
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  pure client

/-- Send one control request over a loopback control connection. -/
private def sendControl (client : Std.Async.TCP.Socket.Client) (target : String) : IO Unit := do
  let request := s!"GET {target} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client request.toUTF8)

/-- Read a control response until the peer closes the connection. -/
private partial def receiveAll (client : Std.Async.TCP.Socket.Client)
    (accumulated : ByteArray) : IO ByteArray := do
  match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 4096) with
  | none => pure accumulated
  | some bytes => receiveAll client (accumulated ++ bytes)

/-- Wait until the peer observes the watched `/early-head-close` connection end. The peer answers
only after that observation, so a returned call is the closure witness and no clock decides it. -/
def waitEarlyClose (port : Nat) : IO Unit := do
  let client ← connectControl port
  sendControl client "/early-head-close-wait"
  let _ ← receiveAll client .empty
  pure ()

/-- Ask the peer for the request-body byte count it observed on the watched `target` connection,
the path that report was bound to, and whether that connection ended with the carrier close. Each
report path carries its own count, so a byte count is never read from another request's total. The
peer settles the watched connection before it answers, so a returned count covers every byte the
client wrote before it asked. -/
def reportBody (port : Nat) (target : String) : IO (String × Nat × Bool) := do
  let client ← connectControl port
  sendControl client s!"{target}-report"
  let response ← receiveAll client .empty
  let text := (String.fromUTF8? response).getD ""
  let reported :=
    match (text.splitOn "\r\n").findSome? (fun line =>
        if line.startsWith "X-Peer-Target: " then
          some ((line.drop "X-Peer-Target: ".length).toString.trimAscii.toString)
        else
          none) with
    | some value => value
    | none => ""
  let parts := text.splitOn "\r\n\r\n"
  let body :=
    match parts with
    | _ :: rest => String.intercalate "\r\n\r\n" rest
    | [] => ""
  let count := ((body.trimAscii.toString).toNat?).getD 0
  let sawClose := (text.splitOn "X-Peer-Saw-Close: yes").length > 1
  pure (reported, count, sawClose)

/-- A request body source that supplies exactly `prefix` on its first pull, then announces the
second pull and blocks on `release` before supplying `remainder`. A third pull reports the end.
`pulls` counts every `next` call, so a caller can observe that no further pull starts after the
response arrived; `ended` resolves only when a pull reached the end, which a client that never
adopts the released remainder never does. -/
structure BoundedGatedSource where
  source : Http.BodySource
  pulls : IO.Ref Nat
  opened : IO.Promise Unit
  secondEntered : IO.Promise Unit
  secondReturned : IO.Promise Unit
  ended : IO.Promise Unit
  release : IO.Promise Unit
  firstSize : Nat
  restSize : Nat

/-- Build a `BoundedGatedSource` over the two pieces. The declared length is their exact total, so
the first piece is written as raw request bytes rather than as chunk framing. -/
def boundedGatedSource (firstPiece restPiece : ByteArray) : IO BoundedGatedSource := do
  let pulls ← IO.mkRef 0
  let opened ← (IO.Promise.new : IO (IO.Promise Unit))
  let secondEntered ← (IO.Promise.new : IO (IO.Promise Unit))
  let secondReturned ← (IO.Promise.new : IO (IO.Promise Unit))
  let ended ← (IO.Promise.new : IO (IO.Promise Unit))
  let release ← (IO.Promise.new : IO (IO.Promise Unit))
  let source : Http.BodySource :=
    { length := some (firstPiece.size + restPiece.size)
      openReader := do
        opened.resolve ()
        let cursor ← IO.mkRef 0
        pure {
          next := do
            let index ← cursor.get
            cursor.set (index + 1)
            pulls.modify (· + 1)
            if index == 0 then
              pure (.piece firstPiece)
            else if index == 1 then do
              secondEntered.resolve ()
              let _ ← IO.wait release.result?
              secondReturned.resolve ()
              pure (.piece restPiece)
            else do
              ended.resolve ()
              pure .end } }
  pure {
    source
    pulls
    opened
    secondEntered
    secondReturned
    ended
    release
    firstSize := firstPiece.size
    restSize := restPiece.size }

/-- Ask the peer for the watched `/prefix-response` target's report. The peer answers only after
that target read its bounded prefix and after it wrote the whole response the report releases, so
the returned count covers exactly the body bytes the target read before responding. The reported
target path binds the count to the route that produced it. -/
def reportPrefix (port : Nat) (target : String) : IO (String × Nat) := do
  let client ← connectControl port
  sendControl client s!"{target}-report"
  let response ← receiveAll client .empty
  let text := (String.fromUTF8? response).getD ""
  let header (name : String) : Option String :=
    (text.splitOn "\r\n").findSome? fun line =>
      if line.startsWith (name ++ ": ") then
        some ((line.drop (name.length + 2)).toString.trimAscii.toString)
      else
        none
  let reported := (header "X-Peer-Target").getD ""
  let count := ((header "X-Peer-Prefix").getD "0").toNat?.getD 0
  pure (reported, count)

/-- Ask the peer for the watched `/prefix-response` target's half-close snapshot. The peer answers
only after that target released its response and then observed the client's write half close, so
the returned prefix and queued counts cover exactly the body bytes the target read before
responding and the body bytes still unread beyond them. The reported target path binds the counts
to the route that produced them, and the target never reads a byte beyond the prefix. -/
def reportPrefixQueue (port : Nat) (target : String) : IO (String × Nat × Nat) := do
  let client ← connectControl port
  sendControl client s!"{target}-queue-report"
  let response ← receiveAll client .empty
  let text := (String.fromUTF8? response).getD ""
  let header (name : String) : Option String :=
    (text.splitOn "\r\n").findSome? fun line =>
      if line.startsWith (name ++ ": ") then
        some ((line.drop (name.length + 2)).toString.trimAscii.toString)
      else
        none
  let reported := (header "X-Peer-Target").getD ""
  let prefixBytes := ((header "X-Peer-Prefix").getD "0").toNat?.getD 0
  let queued := ((header "X-Peer-Queued").getD "0").toNat?.getD 0
  pure (reported, prefixBytes, queued)

end SuitePeer

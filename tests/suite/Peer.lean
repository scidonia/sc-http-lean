/-
  The tracked fixture peer and the suite's fixture directory.

  The peer source and the static response files live in `fixtures/suite/`. `start` compiles the
  C source into a temporary directory outside the repository and starts it; the peer binds only
  `127.0.0.1`, prints the ephemeral port it chose, and serves one connection per accept on a
  detached thread, so a stalled connection cannot block later cases. The process is killed and
  reaped by `stop`, which also removes the temporary directory.

  Every response is read from a tracked file; nothing is generated and no public network is
  reached. The `/stall` target reads the request and sends no response, which is the only peer
  behavior the two real-clock deadline cases use.
-/
namespace SuitePeer

structure FixturePeer where
  /-- The loopback port the peer bound. -/
  port : Nat
  /-- Kill and reap the peer and remove its temporary build directory. -/
  stop : IO Unit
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

end SuitePeer

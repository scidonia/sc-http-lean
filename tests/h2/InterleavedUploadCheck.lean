/-
  Check: a large and a small request body on separate multiplexed streams both complete under
  the connection's shared send window.

  Actor: an HTTP/2 client caller using the public `Http.H2.Multiplexer.new` and
  `Multiplexer.submit` over a loopback connection to the tracked `fixtures/h2/h2-peer.c` peer in
  its `mux-interleaved-upload` mode.

  Given: a 70,000-octet `BodySource` for stream 1 whose octet `i` is `i % 251`, and a distinct
  4,096-octet `BodySource` for stream 3 whose octet `i` is `(i + 128) % 251`. Each source's first
  `next` waits on one shared one-shot gate.

  When: submit the large-body request and then the small-body request, and release the gate only
  after both public `submit` calls have returned their handles, so both request HEADERS are on the
  wire before either source can yield a body octet.

  Then: both public handles succeed with status 200 and response body `ok`. The peer sends those
  responses only after validating every DATA frame: its stream and payload bytes against that
  stream's expected body, its length against the then-available connection and stream send credit
  and the 16,384-octet frame limit, and END_STREAM exactly where a body ends. The 74,096 uploaded
  octets exceed the protocol-default 65,535-octet connection window, and the large body exceeds
  stream 1's initial window, so a successful run spends and refills both connection credit and
  stream 1 credit. After that public evidence is collected, the check kills and reaps the peer
  deterministically rather than waiting unboundedly for child exit.

  This check promises no DATA segmentation, stream arrival order, fairness, or response completion
  order, uses no clock or sleep, and makes no timing assertion. The peer's own validation and the
  required public handle outcomes are the evidence; no timing inference stands in for them.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/InterleavedUploadCheck.lean
-/
import Http.H2.Multiplexer
import Http.H2Driver
import Std.Sync.Mutex
import Std.Async.Basic
import Std.Async.TCP

open Http
open Http.H2

namespace H2InterleavedUploadCheck

/-! ## A one-shot gate shared by both body sources -/

/-- One decision shared by both upload sources: released or still waiting. -/
structure Gate where
  decided : Std.Mutex Bool
  cv : Std.Condvar

def Gate.new : IO Gate := do
  pure { decided := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

/-- Open the gate and wake every source waiting on it. The decision is one-shot, so a later first
`next` observes it without waiting again. -/
def Gate.release (gate : Gate) : IO Unit :=
  gate.decided.atomically do
    set true
    gate.cv.notifyAll

/-- Block until the gate is released. No clock decides the wait. -/
def Gate.wait (gate : Gate) : IO Unit :=
  gate.decided.atomicallyOnce gate.cv
    (pred := do pure (← get))
    (k := do pure ())

/-- A body source that yields `body` as one piece from its first `next`, after that `next` has
waited on `gate`; the following `next` reports the end. The source declares its exact length. -/
def gatedBodySource (gate : Gate) (body : ByteArray) : Http.BodySource :=
  { length := some body.size
    openReader := do
      let finished ← IO.mkRef false
      pure {
        next := do
          if ← finished.get then
            pure .end
          else do
            finished.set true
            gate.wait
            pure (.piece body) } }

/-- The deterministic indexed body: octet `i` is `(i + shift) % 251`. -/
def indexedBody (size shift : Nat) : ByteArray :=
  ByteArray.mk ((Array.range size).map fun index => UInt8.ofNat ((index + shift) % 251))

/-! ## The tracked loopback peer -/

/-- The compiled peer and the temporary directory that holds it. -/
structure PeerBuild where
  executable : System.FilePath
  tempDir : System.FilePath

/-- The tracked `fixtures/h2` directory: the documented command runs from the repository root. -/
def locatePeerFixtures : IO System.FilePath := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd / "fixtures" / "h2",
    cwd / ".." / ".." / "fixtures" / "h2"]
  let mut found : Option System.FilePath := none
  for candidate in candidates do
    if (← System.FilePath.pathExists (candidate / "h2-peer.c")) then
      if found.isNone then
        found := some candidate
  match found with
  | some directory => pure directory
  | none =>
    throw (IO.userError
      s!"the H2 fixture peer source was not found from {cwd}; run this check from the repository root")

/-- Compile the tracked peer into a fresh temporary directory with the established H2 peer flags.
The peer links OpenSSL for its TLS modes and binds only loopback. -/
def buildPeer (fixturesDir : System.FilePath) : IO PeerBuild := do
  let tempDir ← IO.FS.createTempDir
  let executable := tempDir / "h2-peer"
  let source := fixturesDir / "h2-peer.c"
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
          "-o", executable.toString, source.toString, "-lssl", "-lcrypto"] }
    catch error => do
      IO.FS.removeDirAll tempDir
      throw (IO.userError s!"cc could not be started for the H2 fixture peer: {error}")
  if compiled.exitCode != 0 then do
    IO.FS.removeDirAll tempDir
    throw (IO.userError
      s!"cc failed to build the H2 fixture peer: {compiled.stderr.trimAscii.toString}")
  pure { executable, tempDir }

/-- Read one line from a pipe one byte at a time, so the read cannot pass the newline. -/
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

/-- Kill and reap one child. The kill precedes the wait, so an already-exited child is ignored and
the reap does not wait for a running peer to finish on its own. -/
def stopChild {stdio : IO.Process.StdioConfig} (child : IO.Process.Child stdio) : IO Unit := do
  try child.kill catch _ => pure ()
  try
    let _ ← child.wait
    pure ()
  catch _ => pure ()

/-- Open one loopback connection to the peer. -/
def connectTo (port : Nat) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  let address : Std.Net.SocketAddress :=
    .v4 { addr := .ofParts 127 0 0 1, port := UInt16.ofNat port }
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  pure client

/-- The caller's `Carrier` over the loopback socket. -/
def socketCarrier (client : Std.Async.TCP.Socket.Client) : Carrier :=
  { write := fun bytes => do
      try
        Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client bytes)
        pure (.ok ())
      catch error =>
        pure (.error (.writeFailed (toString error)))
    read := fun count => do
      try
        match ← Std.Async.Async.block
            (Std.Async.TCP.Socket.Client.recv? client count.toUInt64) with
        | none => pure (.ok ByteArray.empty)
        | some chunk => pure (.ok chunk)
      catch error =>
        pure (.error (.readFailed (toString error))) }

/-! ## Public handle assertions -/

/-- A request carrying one body source on the loopback target. -/
def uploadRequest (bodySource : Http.BodySource) : Http.Request :=
  { method := .post
    url := { scheme := "http", host := "h2.test", path := "/upload" }
    bodySource := some bodySource }

/-- Require the submission to return a public handle. -/
def submitOrFail (mux : Multiplexer) (request : Http.Request)
    (label : String) : IO StreamHandle := do
  match ← Multiplexer.submit mux request with
  | .error error => throw (IO.userError s!"{label}: submit was refused: {repr error}")
  | .ok handle => pure handle

/-- Require one public handle to succeed with status 200 and the body `ok`. -/
def expectOk (label : String) (outcome : Except StreamError Result) : IO Unit :=
  match outcome with
  | .error error =>
    throw (IO.userError s!"{label}: the stream handle failed with {repr error}")
  | .ok result => do
    if result.status.code != 200 then
      throw (IO.userError s!"{label}: the status is {result.status.code}, not 200")
    if result.body != "ok".toUTF8 then
      throw (IO.userError
        s!"{label}: the response body has {result.body.size} octets, not the expected 2")
    IO.println s!"PASS {label}: status 200, body ok"

/-! ## The check -/

/-- Run one peer instance, submit both gated uploads, assert both successful responses, and reap
the peer with kill-then-wait rather than an unbounded child wait. -/
def runCheck (build : PeerBuild) : IO Unit := do
  let child ← IO.Process.spawn {
    cmd := build.executable.toString
    args := #["mux-interleaved-upload"]
    stdin := .null
    stdout := .piped
    stderr := .piped }
  let port ←
    try
      let line ← readLineFrom child.stdout 128
      let text := line.trimAscii.toString
      match (if text.startsWith "PORT " then
              (text.drop 5).toString.toNat?
             else none) with
      | some port =>
        if port == 0 then
          throw (IO.userError s!"the H2 fixture peer reported port zero: {reprStr text}")
        else pure port
      | none =>
        throw (IO.userError
          s!"the H2 fixture peer printed {reprStr text} instead of a port line")
    catch error => do
      stopChild child
      throw error
  let reaped ← IO.mkRef false
  let gate ← Gate.new
  try
    let client ← connectTo port
    let largeSource := gatedBodySource gate (indexedBody 70000 0)
    let smallSource := gatedBodySource gate (indexedBody 4096 128)
    let mux ←
      match ← Multiplexer.new (socketCarrier client) with
      | .error error => throw (IO.userError s!"the multiplexer handshake failed: {repr error}")
      | .ok mux => pure mux
    let largeHandle ← submitOrFail mux (uploadRequest largeSource) "large upload"
    let smallHandle ← submitOrFail mux (uploadRequest smallSource) "small upload"
    -- Both public submissions have returned; neither source has yielded a body octet yet.
    gate.release
    expectOk "large upload" (← largeHandle.await)
    expectOk "small upload" (← smallHandle.await)
    -- Both 200/`ok` responses are the peer's validation evidence; reap without an unbounded wait.
    stopChild child
    reaped.set true
    IO.println "PASS the peer validated both upload bodies, both windows, frame sizes and END_STREAM positions before responding; child reaped with kill-before-wait cleanup"
  catch error => do
    gate.release
    if !(← reaped.get) then stopChild child
    throw error

end H2InterleavedUploadCheck

open H2InterleavedUploadCheck

def main : IO UInt32 := do
  let tempRef ← IO.mkRef (none : Option System.FilePath)
  let outcome : Except IO.Error Unit ←
    try
      let fixtures ← locatePeerFixtures
      let build ← buildPeer fixtures
      tempRef.set (some build.tempDir)
      runCheck build
      pure (.ok ())
    catch error =>
      pure (.error error)
  match ← tempRef.get with
  | some directory => do
      try IO.FS.removeDirAll directory catch _ => pure ()
  | none => pure ()
  match outcome with
  | .ok () =>
      IO.println "http/2 interleaved upload check: all assertions passed"
      pure 0
  | .error error => do
      IO.println s!"FAIL http/2 interleaved upload check: {error}"
      pure 1

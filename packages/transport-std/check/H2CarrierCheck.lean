/-
  Check: the connection-scoped std H2 carrier carries independent streams over one verified TLS
  connection and reports typed terminal outcomes when that connection ends.

  Actor: a consumer of the `TransportStd` package calling the public
  `TransportStd.H2Carrier.connect`, `TransportStd.H2Carrier.carrier` and
  `TransportStd.H2Carrier.close`, and driving the returned carrier through the public
  `Http.H2.Multiplexer.new`, `Multiplexer.submit` and `StreamHandle.await`.

  Boundary: those public calls over one verified TLS loopback connection to the tracked
  `fixtures/h2/h2-peer.c` peer, together with the peer's own stdout report from the one connection
  it accepts.

  Given: the tracked CA, server certificate and key, and one fresh peer instance per mode.
  When: connect with an `https` request naming `localhost` and the peer's ephemeral port, build one
  multiplexer over the returned carrier, submit two requests, await both public handles, and close
  the carrier explicitly.
  Then:
    - `tls-h2-two-stream`: the peer reports `ALPN h2` and one ordered `STREAMS <id> <id>` pair; the
      pair binds to the two handles' distinct stream identifiers; the first handle completes with
      status 200 and body `first`, the second with status 201 and body `second`; the explicit close
      succeeds and the peer reports `CLOSE close-notify`.
    - `tls-h2-peer-close`: the peer reports the two request identifiers, sends its `close_notify`
      and exits; both handles settle with `StreamError.transport .closed`.
    - `tls-h2-truncated`: the peer reports the two request identifiers, announces a DATA frame
      longer than it sends and ends TCP without a `close_notify`; both handles settle with
      `StreamError.transport (.readFailed _)`.
    - `tls-no-alpn`: the public `H2Carrier.connect` route refuses the connection as exactly
      `H2Carrier.ConnectError.alpnMismatch "none"`, whose `toString` is
      `the peer selected ALPN protocol none, but this route offers only h2`, and the peer's report
      confirms it selected no protocol.
  Also asserted: the shared one-shot `TransportStd.Error.alpnMismatch` still renders
  `the peer selected ALPN protocol h2, but this adapter carries http/1.1`.

  Every peer binds `127.0.0.1` on an ephemeral port. The check compiles the peer into a fresh
  directory under the checkout's `.lake/build`, starts one fresh peer instance per mode, and kills
  and reaps it. It then removes the build directory; a failed kill, reap or removal is reported and
  the check exits nonzero. The peer binary and its build directory stay inside the checkout. It uses
  no clock, no sleep and no network beyond loopback.

  Run from this package's directory:
    lake build transport-std-h2-carrier-check && lake exe transport-std-h2-carrier-check
-/
import TransportStd
import Http.H2.Multiplexer
import Http.H2Driver

open Http
open Http.H2
open TransportStd

namespace H2CarrierCheck

/-! ## Reporting -/

/-- The failed checks recorded in the mode in progress, in the order they were observed. -/
abbrev Failures := IO.Ref (Array String)

/-- Record one failed check. -/
def fail (failures : Failures) (label detail : String) : IO Unit :=
  failures.modify fun recorded => recorded.push s!"{label}: {detail}"

/-- Require a condition. -/
def checkTrue (failures : Failures) (label : String) (condition : Bool) : IO Unit :=
  if !condition then fail failures label "the condition was false" else pure ()

/-- Require two renderable values to be equal. -/
def checkEq {α : Type} (failures : Failures) (label : String)
    (expected actual : α) [BEq α] [Repr α] : IO Unit :=
  if expected != actual then
    fail failures label s!"expected {repr expected}, got {repr actual}"
  else pure ()

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none => s!"<{bytes.size} octets>"

/-- Require two byte arrays to be equal. -/
def checkEqBytes (failures : Failures) (label : String)
    (expected actual : ByteArray) : IO Unit :=
  if expected != actual then
    fail failures label s!"expected {describeBytes expected}, got {describeBytes actual}"
  else pure ()

/-- How a handle settled, for a failure message. `Result` has no `Repr`, so a success is described
by its status and a failure by its typed value. -/
def describeOutcome : Except StreamError Result → String
  | .ok result => s!"a response with status {result.status.code}"
  | .error error => s!"the typed failure {reprStr error}"

/-- Require one handle to settle with the typed connection-closed transport failure. -/
def checkClosed (failures : Failures) (label : String)
    (outcome : Except StreamError Result) : IO Unit :=
  match outcome with
  | .error (.transport .closed) => pure ()
  | other => fail failures label s!"expected transport.closed, got {describeOutcome other}"

/-- Require one handle to settle with the typed read-failure transport failure. The detail is the
carrier's own text and is not asserted; the class is. -/
def checkReadFailed (failures : Failures) (label : String)
    (outcome : Except StreamError Result) : IO Unit :=
  match outcome with
  | .error (.transport (.readFailed _)) => pure ()
  | other => fail failures label s!"expected transport.readFailed, got {describeOutcome other}"

/-- Require one handle to complete with the expected status and body. -/
def checkResponse (failures : Failures) (label : String) (status : Nat) (body : String)
    (outcome : Except StreamError Result) : IO Unit :=
  match outcome with
  | .error error => fail failures label s!"the handle failed with {reprStr error}"
  | .ok result => do
      checkEq failures s!"{label}: status" status result.status.code
      checkEqBytes failures s!"{label}: body" body.toUTF8 result.body

/-! ## The tracked loopback peer -/

/-- Read one line from a pipe one byte at a time, so an unflushed-looking pipe is safe: the read
cannot over-read past the newline. -/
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

/-- One report line from the peer, without its newline. -/
def readReport (stdout : IO.FS.Handle) : IO String := do
  pure (← readLineFrom stdout 256).trimAscii.toString

/-- Remove the peer build directory, recording a failed removal instead of swallowing it. -/
def removeBuildDir (failures : Failures) (directory : System.FilePath) : IO Unit := do
  try
    IO.FS.removeDirAll directory
  catch error =>
    fail failures "the peer build directory cleanup"
      s!"{directory} could not be removed: {error}"

/-- Kill and reap one child. A child that `tryWait` reports as already exited needs no further
cleanup. Otherwise the kill precedes the wait, so the reap does not wait for a running peer to
finish on its own. A kill or reap error is tolerated only when `tryWait` confirms the child has
already exited; any other error is recorded as a failed check rather than swallowed. -/
def stopChild (failures : Failures) (label : String)
    {stdio : IO.Process.StdioConfig} (child : IO.Process.Child stdio) : IO Unit := do
  let tryWaitOnce : IO (Option UInt32) :=
    try child.tryWait catch _ => pure none
  match ← tryWaitOnce with
  | some _ => pure ()
  | none => do
      try
        child.kill
      catch error => do
        match ← tryWaitOnce with
        | some _ => return ()
        | none => do
            fail failures label s!"the kill failed with no confirmed exit: {error}"
            return ()
      try
        let _ ← child.wait
        pure ()
      catch error => do
        match ← tryWaitOnce with
        | some _ => pure ()
        | none => fail failures label s!"the reap failed with no confirmed exit: {error}"

/-- The tracked `fixtures/h2` directory at the checkout root. The documented command runs from the
package directory, where the fixture directory is two levels above the package; the bare candidate
makes an invocation from the checkout root work as well. -/
def locateFixtures : IO System.FilePath := do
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
      s!"the H2 fixture peer source was not found from {cwd}; run this check from the package directory")

/-- The compiled peer and the build directory that holds it. -/
structure PeerBuild where
  executable : System.FilePath
  buildDir : System.FilePath

/-- A fresh build directory inside the checkout, under the checkout's `.lake/build`. The tracked
fixture directory sits at the checkout root, so the root that owns `.lake` is two levels above it;
a process-identifier and counter suffix keeps concurrent runs apart without writing to the
operating system's temporary directory. -/
def createBuildDir (fixturesDir : System.FilePath) : IO System.FilePath := do
  let parent := fixturesDir / ".." / ".." / ".lake" / "build" / "h2-carrier-check"
  IO.FS.createDirAll parent
  let pid ← IO.Process.getPID
  let mut index : Nat := 0
  while index < 1000 do
    let candidate := parent / s!"peer-{pid}-{index}"
    if ← System.FilePath.pathExists candidate then
      index := index + 1
    else
      IO.FS.createDir candidate
      return candidate
  throw (IO.userError s!"could not create a peer build directory under {parent}")

/-- Compile the tracked peer into a fresh build directory inside the checkout. The TLS modes link
OpenSSL, and the peer binds only loopback. -/
def buildPeer (failures : Failures) (fixturesDir : System.FilePath) : IO PeerBuild := do
  let buildDir ← createBuildDir fixturesDir
  let executable := buildDir / "h2-peer"
  let source := fixturesDir / "h2-peer.c"
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
          "-o", executable.toString, source.toString, "-lssl", "-lcrypto"] }
    catch error => do
      removeBuildDir failures buildDir
      throw (IO.userError s!"cc could not be started for the H2 fixture peer: {error}")
  if compiled.exitCode != 0 then do
    removeBuildDir failures buildDir
    throw (IO.userError
      s!"cc failed to build the H2 fixture peer: {compiled.stderr.trimAscii.toString}")
  pure { executable, buildDir }

/-- Read the peer's readiness line, which is exactly `PORT <n>`. -/
def readPort (stdout : IO.FS.Handle) : IO Nat := do
  let text := (← readLineFrom stdout 128).trimAscii.toString
  match (if text.startsWith "PORT " then
          (text.drop 5).toString.toNat?
         else none) with
  | some port =>
      if port == 0 then
        throw (IO.userError s!"the H2 fixture peer reported port zero: {reprStr text}")
      else pure port
  | none =>
      throw (IO.userError s!"the H2 fixture peer printed {reprStr text} instead of a port line")

/-- Start one peer instance in a TLS mode, hand its loopback port and stdout pipe to `body`, and
always kill and reap the peer afterwards, recording any cleanup failure as a failed check. -/
def withPeer (failures : Failures) (build : PeerBuild) (fixturesDir : System.FilePath)
    (mode : String)
    (body : Nat → IO.FS.Handle → IO Unit) : IO Unit := do
  let child ← IO.Process.spawn {
    cmd := build.executable.toString
    args := #[mode, (fixturesDir / "server.crt").toString,
      (fixturesDir / "server.key").toString]
    stdin := .null
    stdout := .piped
    stderr := .null }
  let stdout := child.stdout
  let port ←
    try readPort stdout
    catch error => do
      stopChild failures "the peer cleanup" child
      throw error
  try
    body port stdout
    stopChild failures "the peer cleanup" child
  catch error => do
    stopChild failures "the peer cleanup" child
    throw error

/-- Parse the peer's ordered `STREAMS <id> <id>` report. -/
def parseStreams (text : String) : Option (Nat × Nat) :=
  if !text.startsWith "STREAMS " then
    none
  else
    match (text.drop 8).toString.splitOn " " with
    | [first, second] =>
        match first.toNat?, second.toNat? with
        | some a, some b => some (a, b)
        | _, _ => none
    | _ => none

/-! ## The public route -/

/-- The verified TLS configuration: the dedicated fixture CA added to the platform trust store.
The H2 carrier offers `h2` itself. -/
def tlsConfig (fixturesDir : System.FilePath) : Config :=
  { tlsCaFile := some (fixturesDir / "ca.crt").toString }

/-- A request naming the test certificate's `localhost` authority on the peer's loopback port.
`H2Carrier.connect` reads only its URL. -/
def originRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "https", host := "localhost", port := some port, path } }

/-- Establish the public carrier, recording a typed setup refusal. -/
def connectCarrier (failures : Failures) (fixturesDir : System.FilePath) (port : Nat) :
    IO (Option H2Carrier) := do
  match ← H2Carrier.connect (tlsConfig fixturesDir) (originRequest port "/h2") with
  | .error error => do
      fail failures "the h2 carrier setup" (toString error)
      pure none
  | .ok carrier => pure (some carrier)

/-- Build the public multiplexer over the carrier, recording a refused handshake. -/
def newMultiplexer (failures : Failures) (carrier : H2Carrier) :
    IO (Option Multiplexer) := do
  match ← Multiplexer.new (H2Carrier.carrier carrier) with
  | .error error => do
      fail failures "the multiplexer handshake" (reprStr error)
      pure none
  | .ok mux => pure (some mux)

/-- Submit one request, recording a refusal. -/
def submitOrFail (failures : Failures) (mux : Multiplexer) (request : Request)
    (label : String) : IO (Option StreamHandle) := do
  match ← Multiplexer.submit mux request with
  | .error error => do
      fail failures label s!"submit was refused: {reprStr error}"
      pure none
  | .ok handle => pure (some handle)

/-- Require the peer's two reported stream identifiers to be the two public handles' identifiers,
and the two identifiers to be distinct. The report comes from the one connection the peer accepted,
so binding both handles to it binds both responses to that connection. -/
def bindStreams (failures : Failures) (first second : StreamHandle) (report : String) :
    IO Unit := do
  match parseStreams report with
  | none => fail failures "the peer's stream report" s!"unreadable report {reprStr report}"
  | some (reportedFirst, reportedSecond) => do
      checkEq failures "the peer's first reported stream is the first handle's"
        first.streamId.toNat reportedFirst
      checkEq failures "the peer's second reported stream is the second handle's"
        second.streamId.toNat reportedSecond
      checkTrue failures "the two public handles carry distinct stream identifiers"
        (first.streamId != second.streamId)
      checkTrue failures "the peer reported two distinct request stream identifiers"
        (reportedFirst != reportedSecond)

/-- Two independent streams complete on one verified TLS connection, the explicit close
succeeds, and the peer observes the client's TLS close-notify. -/
def twoStreamCase (failures : Failures) (fixturesDir : System.FilePath)
    (port : Nat) (stdout : IO.FS.Handle) : IO Unit := do
  match ← connectCarrier failures fixturesDir port with
  | none => pure ()
  | some carrier => do
      checkEq failures "the peer's ALPN report for the connection" "ALPN h2"
        (← readReport stdout)
      match ← newMultiplexer failures carrier with
      | none => pure ()
      | some mux => do
          let first? ← submitOrFail failures mux (originRequest port "/first")
            "the first submission"
          let second? ← submitOrFail failures mux (originRequest port "/second")
            "the second submission"
          match first?, second? with
          | some first, some second => do
              bindStreams failures first second (← readReport stdout)
              checkResponse failures "the first stream" 200 "first" (← first.await)
              checkResponse failures "the second stream" 201 "second" (← second.await)
              let closeOutcome : Except IO.Error (Except Error Unit) ←
                try
                  pure (.ok (← H2Carrier.close carrier))
                catch error => pure (.error error)
              match closeOutcome with
              | .error error =>
                  fail failures "the explicit carrier close raised" (toString error)
              | .ok (.error error) =>
                  fail failures "the explicit carrier close" (toString error)
              | .ok (.ok ()) => do
                  checkEq failures "the peer observed the client's TLS close-notify"
                    "CLOSE close-notify" (← readReport stdout)
          | _, _ => pure ()

/-- A peer close while both streams are active settles both public handles with the typed
connection-closed transport failure. -/
def peerCloseCase (failures : Failures) (fixturesDir : System.FilePath)
    (port : Nat) (stdout : IO.FS.Handle) : IO Unit := do
  match ← connectCarrier failures fixturesDir port with
  | none => pure ()
  | some carrier => do
      let _ ← readReport stdout
      match ← newMultiplexer failures carrier with
      | none => pure ()
      | some mux => do
          let first? ← submitOrFail failures mux (originRequest port "/first")
            "the first submission"
          let second? ← submitOrFail failures mux (originRequest port "/second")
            "the second submission"
          match first?, second? with
          | some first, some second => do
              bindStreams failures first second (← readReport stdout)
              checkClosed failures "the first handle settles with transport.closed" (← first.await)
              checkClosed failures "the second handle settles with transport.closed"
                (← second.await)
              checkEq failures "the peer sent the TLS close_notify" "CLOSE sent"
                (← readReport stdout)
          | _, _ => pure ()

/-- A truncated DATA frame followed by a TCP end without TLS close-notify settles both public
handles with the typed read-failure transport failure. -/
def truncatedCase (failures : Failures) (fixturesDir : System.FilePath)
    (port : Nat) (stdout : IO.FS.Handle) : IO Unit := do
  match ← connectCarrier failures fixturesDir port with
  | none => pure ()
  | some carrier => do
      let _ ← readReport stdout
      match ← newMultiplexer failures carrier with
      | none => pure ()
      | some mux => do
          let first? ← submitOrFail failures mux (originRequest port "/first")
            "the first submission"
          let second? ← submitOrFail failures mux (originRequest port "/second")
            "the second submission"
          match first?, second? with
          | some first, some second => do
              bindStreams failures first second (← readReport stdout)
              checkReadFailed failures "the first handle settles with transport.readFailed"
                (← first.await)
              checkReadFailed failures "the second handle settles with transport.readFailed"
                (← second.await)
              checkEq failures "the peer sent the truncated DATA frame" "TRUNCATED sent"
                (← readReport stdout)
          | _, _ => pure ()

/-- The shared one-shot error rendering is unchanged. -/
def checkLegacyAlpnText (failures : Failures) : IO Unit := do
  let label := "the shared one-shot alpnMismatch rendering"
  let expected := "the peer selected ALPN protocol h2, but this adapter carries http/1.1"
  let actual := toString (TransportStd.Error.alpnMismatch "h2")
  if expected == actual then
    IO.println "PASS the shared one-shot alpnMismatch rendering is unchanged"
  else
    fail failures label s!"expected {repr expected}, got {repr actual}"

/-- The public H2 route's ALPN refusal keeps its `ConnectError.alpnMismatch` wrapper and exact
rendering when the peer selects no protocol: the `h2`-only offer cannot select under the peer's
no-selection answer, so the connection is refused rather than returned. -/
def noAlpnCase (failures : Failures) (fixturesDir : System.FilePath)
    (port : Nat) (stdout : IO.FS.Handle) : IO Unit := do
  match ← H2Carrier.connect (tlsConfig fixturesDir) (originRequest port "/h2") with
  | .error error => do
      checkEq failures "the h2 carrier's ALPN refusal wrapper"
        (H2Carrier.ConnectError.alpnMismatch "none") error
      checkEq failures "the h2 carrier's ALPN refusal rendering"
        "the peer selected ALPN protocol none, but this route offers only h2"
        (toString error)
  | .ok _ =>
      fail failures "the h2 carrier's ALPN refusal"
        "the carrier was returned instead of refused"
  checkEq failures "the peer's ALPN report for the connection" "ALPN none"
    (← readReport stdout)

/-- Run one peer mode, collecting its failed checks. A mode that throws contributes the thrown
error; a mode whose checks all pass contributes one `PASS` line. -/
def runMode (allFailures : Failures) (build : PeerBuild) (fixturesDir : System.FilePath)
    (mode : String) (body : Failures → System.FilePath → Nat → IO.FS.Handle → IO Unit)
    (summary : String) : IO Unit := do
  let failures ← IO.mkRef (#[] : Array String)
  let outcome : Except IO.Error Unit ←
    try
      withPeer failures build fixturesDir mode
        (fun port stdout => body failures fixturesDir port stdout)
      pure (.ok ())
    catch error => pure (.error error)
  let recorded ← failures.get
  match outcome with
  | .ok () =>
      if recorded.isEmpty then
        IO.println s!"PASS {mode}: {summary}"
      else
        for failure in recorded do
          allFailures.modify fun current => current.push s!"{mode}: {failure}"
  | .error error => do
      allFailures.modify fun current => current.push s!"{mode}: {error}"
      for failure in recorded do
        allFailures.modify fun current => current.push s!"{mode}: {failure}"

end H2CarrierCheck

open H2CarrierCheck

def main : IO UInt32 := do
  let failures ← IO.mkRef (#[] : Array String)
  checkLegacyAlpnText failures
  let buildRef ← IO.mkRef (none : Option System.FilePath)
  let setupFailure : Option String ←
    try
      let fixturesDir ← locateFixtures
      let build ← buildPeer failures fixturesDir
      buildRef.set (some build.buildDir)
      runMode failures build fixturesDir "tls-h2-two-stream" twoStreamCase
        "two streams completed on one verified TLS connection; explicit close; peer saw close-notify"
      runMode failures build fixturesDir "tls-h2-peer-close" peerCloseCase
        "both handles settled with transport.closed on the peer's close"
      runMode failures build fixturesDir "tls-h2-truncated" truncatedCase
        "both handles settled with transport.readFailed on the truncated stream"
      runMode failures build fixturesDir "tls-no-alpn" noAlpnCase
        "the h2-only route refused a peer that selected no protocol"
      pure none
    catch error => pure (some (toString error))
  match ← buildRef.get with
  | some directory => removeBuildDir failures directory
  | none => pure ()
  let recorded ← failures.get
  match setupFailure with
  | some detail => do
      for failure in recorded do
        IO.println s!"FAIL {failure}"
      IO.println s!"FAIL the h2 carrier check setup: {detail}"
      pure 1
  | none =>
      if recorded.isEmpty then
        IO.println "h2 carrier check: all assertions passed"
        pure 0
      else do
        for failure in recorded do
          IO.println s!"FAIL {failure}"
        pure 1

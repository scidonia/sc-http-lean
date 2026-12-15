/-
  Behavior contract for outbound lane release over one pinned connection.

  Actor: two callers of `TransportLeanin.H2.Outbound` over one session — the owner thread inside
  `Runtime.withCarrierLoop`, and a second OS thread that never enters the loop. Each row names
  which thread parks which stream's application work.

  Boundary: the dispatcher route end to end against a package-local loopback HTTP/2 peer process
  over `127.0.0.1`: `Outbound.connect` → `Outbound.Session.openStream` →
  `Outbound.StreamHandle.await` on each thread's own handle, plus `Outbound.Session.close`. The
  scenarios observe only the public API's returns and the peer's wire behavior; no lane state,
  latch, mailbox or completion list is reachable.

  Scenarios:

  * `h2-outbound-lane-release-owner-await`: against the peer in mode
    `lane-release-two-responses` (one contiguous send carrying stream A's complete 200/`first`
    response followed by stream B's complete 201/`second` response), the owner thread connects and
    opens streams A and B before a non-owner thread T_B is started; T_B awaits B and resolves a
    completion promise with its parsed outcome. The owner awaits A and asserts A's parsed response
    (status 200, body `first`, version major 2) on A's own handle, then waits on T_B's promise
    without any further lane-driving call and asserts B's parsed outcome (status 201, body
    `second`, version major 2) bound to B's own handle.
  * `h2-outbound-lane-release-gated-consumer`: against the peer in mode
    `lane-release-gated-consumer` (one contiguous send carrying stream A's complete 200/`parked`
    response followed by stream C's complete 201/`released` response), the owner opens streams A
    and C before a non-owner thread T_A is started; T_A is held by an in-process one-shot gate
    before calling `A.await`. The owner awaits C and asserts C's parsed response (status 201, body
    `released`, version major 2) on C's own handle while the gate still holds T_A, then releases
    the gate; T_A calls `A.await` and asserts A's parsed response (status 200, body `parked`,
    version major 2) on A's own handle.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit; the peer needs no TLS library, only `-pthread`):

    nix develop "path:$PWD" -c timeout --kill-after=1s 40s bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-outbound-lane-release-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-outbound-lane-release.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/lane-release-peer" check/H2OutboundLaneReleasePeer.c &&
      TRANSPORT_LEANIN_PEER="$artifacts/lane-release-peer" lake exe transport-leanin-h2-outbound-lane-release-contract'
-/
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.H2.Outbound

open Http
open TransportLeanin

namespace TransportLeaninH2OutboundLaneReleaseContract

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

/-- Start the package-local lane-release peer in `mode` and read the `PORT <n>` line it prints
after binding an ephemeral port on `127.0.0.1`. Any other readiness line, or a port outside
1..65535, is a named setup failure. The peer is reaped on failure. -/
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
            s!"the loopback lane-release peer reported port {port}, not a nonzero port in 1..65535")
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
          s!"the loopback lane-release peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback lane-release peer in mode {mode} failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        reportFailure label s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-! ## The scenarios -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def streamRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def peerAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def freshControls (executor : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  Controls.withoutStop hooks clock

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

/-- One in-process gate shared by the gated consumer: open or still closed, with a condvar waking
waiters when it opens. The decision is one-shot, so a later wait observes an open gate without
waiting again. -/
structure Gate where
  decided : Std.Mutex Bool
  cv : Std.Condvar

def Gate.new : IO Gate := do
  pure { decided := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

/-- Open the gate and wake every waiter. -/
def Gate.release (gate : Gate) : IO Unit :=
  gate.decided.atomically do
    set true
    gate.cv.notifyAll

/-- Block until the gate is released. No clock decides the wait. -/
def Gate.wait (gate : Gate) : IO Unit :=
  gate.decided.atomicallyOnce gate.cv
    (pred := do pure (← get))
    (k := do pure ())

/-- Row `h2-outbound-lane-release-gated-consumer`: a stream whose consumer is held by the gate
blocks only that consumer; the sibling C completes while the gate still holds T_A, and releasing
the gate lets T_A await A and assert A's parsed response on A's own handle. -/
def checkGatedConsumerRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "lane-release-gated-consumer" "h2-outbound-lane-release-gated-consumer"
      fun peer => do
    let label := "h2-outbound-lane-release-gated-consumer"
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        match ← TransportLeanin.H2.Outbound.Session.openStream session
            (streamRequest peer.port "/parked") with
        | .error failure => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            reportFailure label
              s!"Outbound.Session.openStream for stream A returned a typed failure: {reprStr failure}"
            pure false
        | .ok aHandle => do
            IO.println s!"PASS {label}: Outbound.Session.openStream returns a handle for stream A"
            match ← TransportLeanin.H2.Outbound.Session.openStream session
                (streamRequest peer.port "/released") with
            | .error failure => do
                let _ ← TransportLeanin.H2.Outbound.Session.close session
                reportFailure label
                  s!"Outbound.Session.openStream for stream C returned a typed failure: {reprStr failure}"
                pure false
            | .ok cHandle => do
                IO.println s!"PASS {label}: Outbound.Session.openStream returns a handle for stream C"
                let gate ← Gate.new
                let gatedAwait : IO Bool := do
                  Gate.wait gate
                  let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await aHandle
                  checkResponseOutcome s!"{label}: A handle" 200 "parked".toUTF8 outcome
                let thread ← IO.asTask gatedAwait _root_.Task.Priority.dedicated
                let cOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await cHandle
                let cOk ← checkResponseOutcome s!"{label}: C handle" 201 "released".toUTF8 cOutcome
                Gate.release gate
                let aJoin ← IO.wait thread
                let aOk ←
                  match aJoin with
                  | .error error => do
                      reportFailure s!"{label}: A handle"
                        s!"the gated consumer thread threw: {error}"
                      pure false
                  | .ok ok => pure ok
                let note ← TransportLeanin.H2.Outbound.Session.close session
                let closeOk ← checkThat s!"{label}: Outbound.Session.close returns none"
                  (match note with
                   | none => "the condition was false"
                   | some error => s!"expected none, got some {reprStr error}")
                  note.isNone
                pure (cOk && aOk && closeOk)

/-- The completion promise carries a stream's parsed outcome. `IO.Promise.new` requires a
`Nonempty` witness, which the failure constructor supplies without fabricating a response. -/
private instance : Nonempty
    (Except TransportLeanin.H2.Outbound.StreamFailure Response) :=
  ⟨.error .cancelled⟩

/-- The non-owner thread's side of `h2-outbound-lane-release-owner-await`: await B's own handle
and report its parsed outcome through the completion promise. -/
def awaitSiblingAndReport
    (handle : TransportLeanin.H2.Outbound.StreamHandle)
    (completion : IO.Promise
      (Except TransportLeanin.H2.Outbound.StreamFailure Response)) :
    IO (Except TransportLeanin.H2.Outbound.StreamFailure Response) := do
  let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
  completion.resolve outcome
  pure outcome

/-- Row `h2-outbound-lane-release-owner-await`: the owner awaits A and asserts A's parsed response,
then waits on T_B's promise for B's parsed outcome without any further lane-driving call. -/
def checkOwnerAwaitRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "lane-release-two-responses" "h2-outbound-lane-release-owner-await"
      fun peer => do
    let label := "h2-outbound-lane-release-owner-await"
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        match ← TransportLeanin.H2.Outbound.Session.openStream session
            (streamRequest peer.port "/first") with
        | .error failure => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            reportFailure label
              s!"Outbound.Session.openStream for stream A returned a typed failure: {reprStr failure}"
            pure false
        | .ok aHandle => do
            IO.println s!"PASS {label}: Outbound.Session.openStream returns a handle for stream A"
            match ← TransportLeanin.H2.Outbound.Session.openStream session
                (streamRequest peer.port "/second") with
            | .error failure => do
                let _ ← TransportLeanin.H2.Outbound.Session.close session
                reportFailure label
                  s!"Outbound.Session.openStream for stream B returned a typed failure: {reprStr failure}"
                pure false
            | .ok bHandle => do
                IO.println s!"PASS {label}: Outbound.Session.openStream returns a handle for stream B"
                let completion ← (IO.Promise.new : IO (IO.Promise
                  (Except TransportLeanin.H2.Outbound.StreamFailure Response)))
                let thread ← IO.asTask (awaitSiblingAndReport bHandle completion)
                  _root_.Task.Priority.dedicated
                let aOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await aHandle
                let aOk ← checkResponseOutcome s!"{label}: A handle" 200 "first".toUTF8 aOutcome
                let bOutcome? ← IO.wait completion.result?
                let bOk ←
                  match bOutcome? with
                  | none => do
                      reportFailure s!"{label}: B handle"
                        "T_B's completion promise was not resolved"
                      pure false
                  | some outcome =>
                      checkResponseOutcome s!"{label}: B handle" 201 "second".toUTF8 outcome
                let _ ← IO.wait thread
                let note ← TransportLeanin.H2.Outbound.Session.close session
                let closeOk ← checkThat s!"{label}: Outbound.Session.close returns none"
                  (match note with
                   | none => "the condition was false"
                   | some error => s!"expected none, got some {reprStr error}")
                  note.isNone
                pure (aOk && bOk && closeOk)

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback lane-release peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback lane-release peer executable is missing at {executable}"
        pure 1
      else do
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let gatedOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkGatedConsumerRow lp e executable
        let ownerOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkOwnerAwaitRow lp e executable
        let ok := gatedOk && ownerOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-h2-outbound-lane-release-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-outbound-lane-release-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninH2OutboundLaneReleaseContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundLaneReleaseContract.run args

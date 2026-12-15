/-
  Behavior contract for two concurrent streams over one pinned LeanIn HTTP/2 connection.

  Actor: a Lean caller of `Http.Session` that builds a pool from `TransportLeanin.H2.h2Pool`
  (a pinned `Config`, an executor, the carrier loop it owns from `Runtime.withCarrierLoop`, and
  `Controls`), derives the session transport with `Http.Session.Pool.toTransport`, constructs a
  `Http.Session.Session` literal over that transport, and issues two
  `Http.Session.Session.openStream` calls from the owner thread inside the `withCarrierLoop`
  continuation before awaiting either handle. Every pool operation runs on that owner thread, per
  the module's documented driver precondition.

  Boundary: the concurrent session stream route end to end — `TransportLeanin.H2.h2Pool` →
  `Http.Session.Pool.toTransport` → two `Http.Session.Session.openStream` calls on one pinned
  connection — against an external loopback HTTP/2 peer process over `127.0.0.1`.

  Scenario `h2-two-streams-pinned`: two bodyless GETs are opened before either handle is awaited,
  so both requests occupy streams on one pinned connection at the same time. Each handle reports
  its own stream identifier — one reports stream 1 and the other stream 3, in some assignment —
  and each handle's `await` returns its own bound response, asserted by that handle's reported
  stream identifier: the stream-1 handle yields status 200 with body byte-equal to `first`, and
  the stream-3 handle yields status 201 with body byte-equal to `second`. The peer behind
  `fixtures/h2/h2-nghttp2-peer.c` in mode `multi-stream` answers only stream 1 and stream 3 and
  treats any other stream identifier as a fixture error, accepts one connection only, and exits
  after both responses close, so the identifier-to-response pairing is the peer's own stream
  assertion and the shared connection's identifier sequence (1 and 3) shows one connection served
  both. The session's attempt budget is pinned (`maxAttempts := 1`, every error classified
  `.permanent`) so the route cannot replay behind the scenario. Teardown asserts an empty
  `onCloseFailure` sink (the underlying `Connection.close` reported `none`) and a completing
  `pool.sweep`.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. The peer
  compiles with the flags `pkg-config --cflags --libs libnghttp2` reports. From the repository
  root (the artifact directory and compiled peer live outside the repository and are removed on
  exit):

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-two-streams-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-two-streams.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-nghttp2-peer" ../../fixtures/h2/h2-nghttp2-peer.c $(pkg-config --cflags --libs libnghttp2) &&
      TRANSPORT_LEANIN_PEER="$artifacts/h2-nghttp2-peer" lake exe transport-leanin-h2-two-streams-contract'
-/
import Http.Session
import Http.Session.Pool
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex
import TransportLeanin.H2.Pool

open Http
open TransportLeanin

namespace TransportLeaninH2TwoStreamsContract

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

/-- Start the tracked nghttp2 peer in mode `multi-stream` and read the `PORT <n>` line it prints
after binding an ephemeral port on `127.0.0.1`. Any other readiness line, or a port outside
1..65535, is a named setup failure. The peer is reaped on failure. -/
def startPeer (executable : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #["multi-stream"]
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
            s!"the loopback nghttp2 peer reported port {port}, not a nonzero port in 1..65535")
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
          s!"the loopback nghttp2 peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run the scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback nghttp2 peer failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        reportFailure "h2-two-streams-pinned" s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-! ## The scenario -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def streamRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

/-- Bind the response a handle returned to the stream identifier that same handle reported: the
stream-1 handle must carry status 200 with body `first`, and the stream-3 handle status 201 with
body `second`. -/
def checkBoundResponse (label : String) (streamId : UInt32)
    (response : Response) : IO Bool := do
  if streamId == 1 then do
    let statusOk ← checkEq s!"{label}: the stream-1 handle reports status 200"
      200 response.status.code
    let bodyOk ← checkEqBytes
      s!"{label}: the stream-1 handle reports body `first`"
      "first".toUTF8 response.body
    pure (statusOk && bodyOk)
  else if streamId == 3 then do
    let statusOk ← checkEq s!"{label}: the stream-3 handle reports status 201"
      201 response.status.code
    let bodyOk ← checkEqBytes
      s!"{label}: the stream-3 handle reports body `second`"
      "second".toUTF8 response.body
    pure (statusOk && bodyOk)
  else do
    reportFailure s!"{label}: stream identifier binding"
      s!"the handle reported stream {streamId}, not 1 or 3"
    pure false

/-- Two bodyless GETs are opened through the session over the pinned leanin H2 pool before either
handle is awaited: the two handles report stream identifiers 1 and 3 in some assignment on the one
pinned connection, each handle's await returns the response bound to the identifier that same
handle reported (`200`/`first` for stream 1, `201`/`second` for stream 3), and teardown records no
close failure, completes `pool.sweep`, and leaves the peer's temporary state closed. -/
def checkTwoStreams (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable fun peer => do
    let label := "h2-two-streams-pinned"
    let closeFailures ← IO.mkRef ([] : List (Http.Session.Pool.Origin × TransportLeanin.Error))
    let recordCloseFailure (origin : Http.Session.Pool.Origin)
        (error : TransportLeanin.Error) : IO Unit :=
      closeFailures.modify fun entries => entries ++ [(origin, error)]
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0
        onCloseFailure := recordCloseFailure }
    let sessionConfig : Http.Session.Config TransportLeanin.Error :=
      { classify := fun _ => .permanent
        policy := { maxAttempts := 1 } }
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let controls ← Controls.withoutStop hooks clock
    let config : Config := { clientKind := .pinned }
    let pool? : Option
        (Http.Session.Pool TransportLeanin.H2.Connection TransportLeanin.Error) ←
      try pure (some (← TransportLeanin.H2.h2Pool poolConfig config executor lp (pure controls)))
      catch error => do
        reportFailure label s!"h2Pool did not complete: {error}"
        pure none
    match pool? with
    | none => pure false
    | some pool => do
        IO.println s!"PASS {label}: h2Pool completes without throwing"
        let session : Http.Session.Session TransportLeanin.Error :=
          { config := sessionConfig
            transport := Http.Session.Pool.toTransport pool }
        match ← Http.Session.Session.openStream session (streamRequest peer.port "/first") with
        | .error failure => do
            reportFailure label
              s!"opening the first stream returned a typed failure: {reprStr failure}"
            pure false
        | .ok firstHandle =>
          match ← Http.Session.Session.openStream session (streamRequest peer.port "/second") with
          | .error failure => do
              reportFailure label
                s!"opening the second stream before either await returned a typed failure: {reprStr failure}"
              pure false
          | .ok secondHandle => do
              IO.println
                s!"PASS {label}: both handles are open before either await"
              let firstId? ← firstHandle.streamId?
              let secondId? ← secondHandle.streamId?
              let assignmentsOk ← checkThat
                s!"{label}: the two handles report stream identifiers 1 and 3 in some assignment"
                s!"expected (some 1, some 3) or (some 3, some 1), got {reprStr firstId?} and {reprStr secondId?}"
                ((firstId? == some (1 : UInt32) && secondId? == some (3 : UInt32)) ||
                 (firstId? == some (3 : UInt32) && secondId? == some (1 : UInt32)))
              if !assignmentsOk then
                pure false
              else
                match ← firstHandle.await with
                | .error failure => do
                    reportFailure label
                      s!"the first handle's await returned a typed failure: {reprStr failure}"
                    pure false
                | .ok firstResponse =>
                  match ← secondHandle.await with
                  | .error failure => do
                      reportFailure label
                        s!"the second handle's await returned a typed failure: {reprStr failure}"
                      pure false
                  | .ok secondResponse => do
                      let firstId := firstId?.getD 0
                      let secondId := secondId?.getD 0
                      let firstOk ← checkBoundResponse s!"{label}: first handle"
                        firstId firstResponse
                      let secondOk ← checkBoundResponse s!"{label}: second handle"
                        secondId secondResponse
                      let recorded ← closeFailures.get
                      let sinkOk ← checkThat
                        s!"{label}: the onCloseFailure sink recorded nothing (the one connection closed with none)"
                        s!"the sink recorded {recorded.length} entries: {reprStr recorded}"
                        recorded.isEmpty
                      let sweepOk ←
                        try do
                          pool.sweep
                          IO.println s!"PASS {label}: pool.sweep completes without throwing"
                          pure true
                        catch error => do
                          reportFailure label s!"pool.sweep threw: {error}"
                          pure false
                      pure (firstOk && secondOk && sinkOk && sweepOk)

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback h2-nghttp2-peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback h2-nghttp2-peer executable is missing at {executable}"
        pure 1
      else do
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let ok ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkTwoStreams lp e executable
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-h2-two-streams-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-two-streams-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninH2TwoStreamsContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2TwoStreamsContract.run args

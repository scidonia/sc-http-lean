/-
  Behavior contract for failure scoping over the pinned LeanIn HTTP/2 session route.

  Actor: a Lean caller of `Http.Session` that builds a pool from `TransportLeanin.H2.h2Pool`
  (a pinned `Config`, an executor, the carrier loop it owns from `Runtime.withCarrierLoop`, and
  `Controls`), derives the session transport with `Http.Session.Pool.toTransport`, constructs a
  `Http.Session.Session` literal, and issues two `Http.Session.Session.openStream` calls from the
  owner thread inside the `withCarrierLoop` continuation before awaiting either handle. Every
  pool operation runs on that owner thread, per the module's documented driver precondition.

  Boundary: the concurrent session stream route end to end — `TransportLeanin.H2.h2Pool` →
  `Http.Session.Pool.toTransport` → two `Http.Session.Session.openStream` calls on one pinned
  connection → each handle's `await` — against an external loopback HTTP/2 peer process over
  `127.0.0.1`.

  Scenario `h2-failure-scoping-pinned-reset`: against the tracked `fixtures/h2/h2-peer.c` peer in
  mode `two-stream-reset` (RST_STREAM code 7 on the first request stream, then a complete 201
  response with body `sibling` on the second), two bodyless GETs are opened before either handle
  is awaited. The first handle reports stream 1 and the second stream 3 (submission order is wire
  order); the stream-1 handle's `await` returns `StreamFailure.transport` whose inner
  `TransportLeanin.Error` is `.receiveFailed` carrying the rendered refusal for code 7; the
  stream-3 handle's `await` returns status 201 with body byte-equal to `sibling`. The session's
  attempt budget is pinned (`maxAttempts := 1`, every error classified `.permanent`) so the route
  cannot replay behind the scenario.

  Scenario `h2-failure-scoping-pinned-goaway`: against the same peer in mode `two-stream-goaway`
  (GOAWAY error code 11 with last-stream identifier 1 while both streams are open), the same two
  bodyless GETs are opened before either handle is awaited. Both handles report identifiers 1 and
  3; both handles' `await` return `StreamFailure.transport` with inner `.receiveFailed` carrying
  the peer's own rendered GOAWAY refusal (code 11 and last-stream identifier 1). Completion of the
  executable and the teardown assertions evidence that neither await hung. Teardown for each row
  asserts an empty `onCloseFailure` sink (the one connection closed with `none`) and a completing
  `pool.sweep`, each against its own peer instance.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit):

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-failure-scoping-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-failure-scoping.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
      TRANSPORT_LEANIN_PEER="$artifacts/h2-peer" lake exe transport-leanin-h2-failure-scoping-contract'
-/
import Http.H2.Exchange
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

namespace TransportLeaninH2FailureScopingContract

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
        reportFailure label s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-! ## The scenario -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def streamRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

/-- The refusal detail the pinned route renders for the peer's own protocol refusal. Derived from
the route's rendering form (`HTTP/2 protocol refusal: {reprStr error}`) and the protocol value
itself rather than retyped, so the fixture cannot silently disagree with the mapping. -/
def resetRefusalDetail : String :=
  s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset 7)}"

def goAwayRefusalDetail : String :=
  s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.goAway 11 1)}"

/-- Assert a failure is the typed transport class carrying the peer's rendered refusal detail. The
class is matched by constructor, never by rendered text alone. -/
def checkTransportFailure (label : String) (expectedDetail : String)
    (failure : Http.Session.StreamFailure TransportLeanin.Error) : IO Bool :=
  match failure with
  | .transport (.receiveFailed detail) => do
      IO.println
        s!"PASS {label}: the failure is StreamFailure.transport carrying Error.receiveFailed"
      checkEq s!"{label}: the detail carries the peer's rendered refusal"
        expectedDetail detail
  | .transport error => do
      reportFailure s!"{label}: the failure class"
        s!"expected StreamFailure.transport (Error.receiveFailed detail), got StreamFailure.transport {reprStr error}"
      pure false
  | other => do
      reportFailure s!"{label}: the failure class"
        s!"expected StreamFailure.transport (Error.receiveFailed detail), got {reprStr other}"
      pure false

/-- Assert one await outcome is the typed transport failure with the expected detail. -/
def checkTypedFailureOutcome (label : String) (expectedDetail : String)
    (outcome : Except (Http.Session.StreamFailure TransportLeanin.Error) Response) : IO Bool :=
  match outcome with
  | .error failure => checkTransportFailure label expectedDetail failure
  | .ok response => do
      reportFailure s!"{label}: expected a typed transport failure"
        s!"await returned ok with status {response.status.code} and {response.body.size} body octets"
      pure false

/-- Assert one await outcome is a response with the expected status and byte-exact body. -/
def checkResponseOutcome (label : String) (expectedStatus : Nat) (expectedBody : ByteArray)
    (outcome : Except (Http.Session.StreamFailure TransportLeanin.Error) Response) : IO Bool :=
  match outcome with
  | .error failure => do
      reportFailure label s!"await returned a typed failure: {reprStr failure}"
      pure false
  | .ok response => do
      let statusOk ← checkEq s!"{label}: status is {expectedStatus}"
        expectedStatus response.status.code
      let bodyOk ← checkEqBytes
        s!"{label}: body is byte-equal to the expected response"
        expectedBody response.body
      pure (statusOk && bodyOk)

/-- Build the pinned session route over its own peer instance, run `body`, and assert the row's
clean teardown: an empty `onCloseFailure` sink and a completing `pool.sweep`. -/
def withSessionRoute (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable mode label : String)
    (body : Peer → Http.Session.Session TransportLeanin.Error →
      IO (List (Http.Session.Pool.Origin × TransportLeanin.Error)) → IO Bool) : IO Bool :=
  withPeer executable mode label fun peer => do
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
        let outcome ←
          try body peer session closeFailures.get
          catch error => do
            reportFailure label s!"the scenario threw: {error}"
            pure false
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
        pure (outcome && sinkOk && sweepOk)

/-- Open the two bodyless GETs in submission order before either handle is awaited and assert
that the first handle reports stream 1 and the second stream 3. -/
def openTwoStreams (label : String)
    (session : Http.Session.Session TransportLeanin.Error) (port : Nat) :
    IO (Option (Http.Session.StreamHandle TransportLeanin.Error) ×
        Option (Http.Session.StreamHandle TransportLeanin.Error)) := do
  match ← Http.Session.Session.openStream session (streamRequest port "/first") with
  | .error failure => do
      reportFailure s!"{label}: opening the first stream"
        s!"Session.openStream returned a typed failure: {reprStr failure}"
      pure (none, none)
  | .ok firstHandle =>
    match ← Http.Session.Session.openStream session (streamRequest port "/second") with
    | .error failure => do
        reportFailure s!"{label}: opening the second stream before either await"
          s!"Session.openStream returned a typed failure: {reprStr failure}"
        pure (some firstHandle, none)
    | .ok secondHandle => do
        IO.println s!"PASS {label}: both handles are open before either await"
        pure (some firstHandle, some secondHandle)

/-- Report both handles' identifiers against the fixed submission-order pair 1 and 3. -/
def checkStreamIds (label : String)
    (firstHandle secondHandle : Http.Session.StreamHandle TransportLeanin.Error) : IO Bool := do
  let firstId? ← firstHandle.streamId?
  let secondId? ← secondHandle.streamId?
  let firstIdOk ← checkEq s!"{label}: the first handle reports stream 1"
    (some (1 : UInt32)) firstId?
  let secondIdOk ← checkEq s!"{label}: the second handle reports stream 3"
    (some (3 : UInt32)) secondId?
  pure (firstIdOk && secondIdOk)

/-- Row `h2-failure-scoping-pinned-reset`: the stream-1 handle reports the peer's reset as a typed
transport failure carrying the rendered refusal for code 7, while the stream-3 handle completes
with its own 201 `sibling` response. -/
def checkResetRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withSessionRoute lp executor executable "two-stream-reset"
      "h2-failure-scoping-pinned-reset" fun peer session _ => do
    let label := "h2-failure-scoping-pinned-reset"
    match ← openTwoStreams label session peer.port with
    | (some firstHandle, some secondHandle) => do
        let idsOk ← checkStreamIds label firstHandle secondHandle
        let firstOutcome ← firstHandle.await
        let firstOk ← checkTypedFailureOutcome
          s!"{label}: stream-1 handle" resetRefusalDetail firstOutcome
        let secondOutcome ← secondHandle.await
        let secondOk ← checkResponseOutcome
          s!"{label}: stream-3 handle" 201 "sibling".toUTF8 secondOutcome
        pure (idsOk && firstOk && secondOk)
    | (_, _) => pure false

/-- Row `h2-failure-scoping-pinned-goaway`: both active handles report the peer's own GOAWAY
refusal (code 11 and last-stream identifier 1) as typed transport failures, and neither await
hangs. -/
def checkGoAwayRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withSessionRoute lp executor executable "two-stream-goaway"
      "h2-failure-scoping-pinned-goaway" fun peer session _ => do
    let label := "h2-failure-scoping-pinned-goaway"
    match ← openTwoStreams label session peer.port with
    | (some firstHandle, some secondHandle) => do
        let idsOk ← checkStreamIds label firstHandle secondHandle
        let firstOutcome ← firstHandle.await
        let secondOutcome ← secondHandle.await
        let firstOk ← checkTypedFailureOutcome
          s!"{label}: stream-1 handle" goAwayRefusalDetail firstOutcome
        let secondOk ← checkTypedFailureOutcome
          s!"{label}: stream-3 handle" goAwayRefusalDetail secondOutcome
        pure (idsOk && firstOk && secondOk)
    | (_, _) => pure false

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
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let resetOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkResetRow lp e executable
        let goAwayOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkGoAwayRow lp e executable
        let ok := resetOk && goAwayOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-h2-failure-scoping-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-failure-scoping-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninH2FailureScopingContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2FailureScopingContract.run args

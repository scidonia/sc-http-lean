/-
  Behavior contract for send-side credit rows over the pinned LeanIn HTTP/2 session route.

  Actor: a Lean caller of `Http.Session` that builds a pool from `TransportLeanin.H2.h2Pool`
  (a pinned `Config`, an executor, the carrier loop it owns from `Runtime.withCarrierLoop`, and
  `Controls`), derives the session transport with `Http.Session.Pool.toTransport`, constructs a
  `Http.Session.Session` literal, and issues `Http.Session.Session.openStream` calls from the
  owner thread inside the `withCarrierLoop` continuation, awaiting the handles on that owner
  thread. Every pool operation runs on that owner thread, per the module's documented driver
  precondition.

  Boundary: the session stream route end to end with a request body — the pool's multiplexed
  `openStream` carrying a `bodySource` request through `Connection.submit` → the shared
  body-sender task → the leanin writer relay — against an external loopback peer over
  `127.0.0.1`.

  Scenario `h2-credit-row-pinned-zero-window`: against the tracked `fixtures/h2/h2-peer.c` peer in
  mode `zero-window-upload` (initial `INITIAL_WINDOW_SIZE 0` and `MAX_FRAME_SIZE 16384`, PING and
  a second request HEADERS as the upload barrier, then 20,000-octet stream-credit steps granted
  only as consumed), one 70,000-octet POST upload (indexed body, octet `i` is `i % 251`) is opened
  as the first stream and a bodyless control GET as the second, both before any await; the
  zero initial stream window needs no gate because no DATA can precede the control HEADERS. The
  upload handle reports stream 1 and the control handle stream 3; both handles' `await` return
  `.ok` with status 200 and body byte-equal to `ok`, which the peer sends only after validating
  every DATA frame's stream, octets, then-outstanding credit, frame limit, and END_STREAM
  position.

  Scenario `h2-credit-row-pinned-interleaved`: against the same peer in mode
  `mux-interleaved-upload`, two POST uploads are opened before either is awaited: stream 1 carries
  70,000 indexed octets (`i % 251`) and stream 3 carries a distinct 4,096 indexed octets
  (`(i + 128) % 251`). Both body sources wait on one shared one-shot gate, released only after
  both `Session.openStream` calls returned, so both request HEADERS are on the wire before either
  source yields a body octet. The handles report stream 1 and stream 3; both handles' `await`
  return `.ok` with status 200 and body byte-equal to `ok`, after the peer validated both bodies
  under shared connection credit with 1,024-octet stream-0 returns and the 16,384-octet frame
  limit. Each row starts its own peer instance from the one compiled binary, pins the session's
  attempt budget (`maxAttempts := 1`, every error classified `.permanent`), and asserts clean
  teardown: an empty `onCloseFailure` sink, a completing `pool.sweep`, and a reaped peer.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit):

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-credit-row-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-credit-row.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
      TRANSPORT_LEANIN_PEER="$artifacts/h2-peer" lake exe transport-leanin-h2-credit-row-contract'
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

namespace TransportLeaninH2CreditRowContract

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

/-! ## The deterministic bodies and their sources -/

/-- The deterministic indexed body: octet `i` is `(i + shift) % 251`. -/
def indexedBody (size shift : Nat) : ByteArray :=
  ByteArray.mk ((Array.range size).map fun index => UInt8.ofNat ((index + shift) % 251))

/-- A body source that yields `body` as one piece from its first `next`, then reports the end. It
declares its exact length. -/
def oneShotBodySource (body : ByteArray) : Http.BodySource :=
  { length := some body.size
    openReader := do
      let finished ← IO.mkRef false
      pure {
        next := do
          if ← finished.get then
            pure .end
          else do
            finished.set true
            pure (.piece body) } }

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

/-! ## The scenario -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def uploadRequest (port : Nat) (path : String) (source : Http.BodySource) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path }
    bodySource := some source }

def controlRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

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

/-- Row `h2-credit-row-pinned-zero-window`: a 70,000-octet upload is opened first, then a
bodyless control GET, both before either is awaited. The upload handle is stream 1 and the control
stream 3; both complete with status 200 and body `ok` once the peer has validated every DATA
frame against its granted credit rows. -/
def checkZeroWindowRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withSessionRoute lp executor executable "zero-window-upload"
      "h2-credit-row-pinned-zero-window" fun peer session _ => do
    let label := "h2-credit-row-pinned-zero-window"
    let body := indexedBody 70000 0
    let source := oneShotBodySource body
    match ← Http.Session.Session.openStream session
        (uploadRequest peer.port "/upload" source) with
    | .error failure => do
        reportFailure s!"{label}: opening the 70,000-octet upload as the first stream"
          s!"Session.openStream returned a typed failure: {reprStr failure}"
        pure false
    | .ok uploadHandle =>
      match ← Http.Session.Session.openStream session
          (controlRequest peer.port "/control") with
      | .error failure => do
          reportFailure s!"{label}: opening the bodyless control before either await"
            s!"Session.openStream returned a typed failure: {reprStr failure}"
          pure false
      | .ok controlHandle => do
          IO.println s!"PASS {label}: both handles are open before either await"
          let uploadId? ← uploadHandle.streamId?
          let controlId? ← controlHandle.streamId?
          let uploadIdOk ← checkEq
            s!"{label}: the upload handle reports stream 1"
            (some (1 : UInt32)) uploadId?
          let controlIdOk ← checkEq
            s!"{label}: the control handle reports stream 3"
            (some (3 : UInt32)) controlId?
          let uploadOutcome ← uploadHandle.await
          let controlOutcome ← controlHandle.await
          let uploadOk ← checkResponseOutcome
            s!"{label}: upload handle" 200 "ok".toUTF8 uploadOutcome
          let controlOk ← checkResponseOutcome
            s!"{label}: control handle" 200 "ok".toUTF8 controlOutcome
          pure (uploadIdOk && controlIdOk && uploadOk && controlOk)

/-- Row `h2-credit-row-pinned-interleaved`: a 70,000-octet upload (stream 1) and a 4,096-octet
upload (stream 3) are opened behind one shared one-shot gate, released only after both
`Session.openStream` calls returned, so both HEADERS precede any body octet. Both complete with
status 200 and body `ok` only after the peer validated both bodies under the shared connection
credit and each stream's own credit. -/
def checkInterleavedRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withSessionRoute lp executor executable "mux-interleaved-upload"
      "h2-credit-row-pinned-interleaved" fun peer session _ => do
    let label := "h2-credit-row-pinned-interleaved"
    let gate ← Gate.new
    let largeSource := gatedBodySource gate (indexedBody 70000 0)
    let smallSource := gatedBodySource gate (indexedBody 4096 128)
    let large? ←
      try
        match ← Http.Session.Session.openStream session
            (uploadRequest peer.port "/large" largeSource) with
        | .error failure => do
            reportFailure s!"{label}: opening the 70,000-octet upload as the first stream"
              s!"Session.openStream returned a typed failure: {reprStr failure}"
            pure none
        | .ok handle => pure (some handle)
      catch error =>
        gate.release
        throw error
    match large? with
    | none => do
        gate.release
        pure false
    | some largeHandle =>
      let small? ←
        try
          match ← Http.Session.Session.openStream session
              (uploadRequest peer.port "/small" smallSource) with
          | .error failure => do
              reportFailure s!"{label}: opening the 4,096-octet upload as the second stream"
                s!"Session.openStream returned a typed failure: {reprStr failure}"
              pure none
          | .ok handle => pure (some handle)
        catch error =>
          gate.release
          throw error
      match small? with
      | none => do
          gate.release
          pure false
      | some smallHandle => do
          -- Both openStream calls returned; release the shared gate so both sources may yield.
          gate.release
          IO.println
            s!"PASS {label}: both handles are open before either source yields a body octet"
          let largeId? ← largeHandle.streamId?
          let smallId? ← smallHandle.streamId?
          let largeIdOk ← checkEq
            s!"{label}: the 70,000-octet upload handle reports stream 1"
            (some (1 : UInt32)) largeId?
          let smallIdOk ← checkEq
            s!"{label}: the 4,096-octet upload handle reports stream 3"
            (some (3 : UInt32)) smallId?
          let largeOutcome ← largeHandle.await
          let smallOutcome ← smallHandle.await
          let largeOk ← checkResponseOutcome
            s!"{label}: 70,000-octet upload handle" 200 "ok".toUTF8 largeOutcome
          let smallOk ← checkResponseOutcome
            s!"{label}: 4,096-octet upload handle" 200 "ok".toUTF8 smallOutcome
          pure (largeIdOk && smallIdOk && largeOk && smallOk)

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
        let zeroWindowOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkZeroWindowRow lp e executable
        let interleavedOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkInterleavedRow lp e executable
        let ok := zeroWindowOk && interleavedOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-h2-credit-row-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-credit-row-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninH2CreditRowContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2CreditRowContract.run args

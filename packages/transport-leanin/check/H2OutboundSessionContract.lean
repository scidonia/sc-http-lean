/-
  Behavior contract for the outbound HTTP/2 dispatcher over one pinned connection.

  Actor: a Lean caller of `TransportLeanin.H2.Outbound` that owns the carrier loop from
  `Runtime.withCarrierLoop` (the owner-thread rows), and a second OS thread that never enters
  the loop (the off-owner refusal row and the cross-thread `Session.openStream` caller in the
  interleaved scenario).

  Boundary: the dispatcher route end to end against an external loopback HTTP/2 peer process
  over `127.0.0.1`: `Outbound.connect` → `Outbound.Session.openStream` →
  `Outbound.StreamHandle.await` → `Outbound.Session.close`. The scenario observes only the public
  API's returns and the peer's wire behavior; it never reaches inside the module.

  Scenarios:

  * `h2-outbound-dispatch-single-owner`: against the tracked `fixtures/h2/h2-peer.c` peer in
    mode `mux-single` (one request HEADERS, then a complete 200 response), the owner thread
    inside the `withCarrierLoop` continuation calls `Outbound.connect`; the connect returns
    `.ok session` (the connect is issued on the owner lane, since `connectPinned` refuses a
    foreign-lane connect), one bodyless GET through `Outbound.Session.openStream` yields a handle
    whose `await` parses to version major 2, status 200, and a body byte-equal to the peer's
    two-octet `ok`, and `Outbound.Session.close` returns `none`.
  * `h2-outbound-dispatch-single-off-owner`: a thread that is not the loop's owner calls
    `Outbound.connect` while the owner thread is inside the continuation; the call returns a
    typed `.error` whose detail names the carrier-loop owner-thread precondition, immediately
    and without constructing a session.
  * `h2-outbound-dispatch-cross-thread`: against the same peer in mode `two-stream-interleaved`
    (two request HEADERS, then interleaved 200 and 201 responses whose DATA frames alternate
    between the streams), the owner thread opens the first stream and then a non-owner OS thread
    opens the second and awaits it while the owner thread drives the loop by awaiting its own
    handle. The owner-opened handle's `await` yields status 200 and body `first-body`; the
    non-owner-opened handle's `await` yields status 201 and body `second`; both responses parse
    with version major 2. Each assertion binds a handle to its own distinct (status, body) pair.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit):

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-outbound-session-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-outbound.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
      TRANSPORT_LEANIN_PEER="$artifacts/h2-peer" lake exe transport-leanin-h2-outbound-session-contract'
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

namespace TransportLeaninH2OutboundSessionContract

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

/-- The response of row `h2-outbound-dispatch-single-owner` is checked on the handle returned by
`Session.openStream`, and the session is closed with `none`. -/
def finishSingleOwner (label : String)
    (session : TransportLeanin.H2.Outbound.Session)
    (handle : TransportLeanin.H2.Outbound.StreamHandle) : IO Bool := do
  let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
  let responseOk ← checkResponseOutcome label 200 "ok".toUTF8 outcome
  let note ← TransportLeanin.H2.Outbound.Session.close session
  let closeOk ← checkThat s!"{label}: Outbound.Session.close returns none"
    (match note with
     | none => "the condition was false"
     | some error => s!"expected none, got some {reprStr error}")
    note.isNone
  pure (responseOk && closeOk)

/-- Row `h2-outbound-dispatch-single-owner` entry: connect on the owner thread, open one stream,
and check its handle's parsed response and the clean close. -/
def checkSingleOwner (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "mux-single" "h2-outbound-dispatch-single-owner" fun peer => do
    let label := "h2-outbound-dispatch-single-owner"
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
            (streamRequest peer.port "/") with
        | .error failure => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            reportFailure label
              s!"Outbound.Session.openStream returned a typed failure: {reprStr failure}"
            pure false
        | .ok handle => finishSingleOwner label session handle

/-- Row `h2-outbound-dispatch-single-off-owner`: a thread that is not the loop's owner calls
`Outbound.connect` while the owner thread is inside the continuation; the call returns a typed
`.error` naming the carrier-loop owner-thread precondition, without constructing a session. -/
def checkOffOwnerRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "mux-single" "h2-outbound-dispatch-single-off-owner" fun peer => do
    let label := "h2-outbound-dispatch-single-off-owner"
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    let address := peerAddress peer.port
    let thread ← IO.asTask (do
        let outcome ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
          address
        pure outcome) _root_.Task.Priority.dedicated
    let joined ← IO.wait thread
    match joined with
    | .error error => do
        reportFailure label s!"the off-owner connect threw: {error}"
        pure false
    | .ok (.ok _) => do
        reportFailure label
          "Outbound.connect on a non-owner thread returned .ok session instead of a typed error"
        pure false
    | .ok (.error error) => do
        match error with
        | .connectFailed detail => do
            IO.println s!"PASS {label}: off-owner Outbound.connect returns .error (Error.connectFailed)"
            checkThat
              s!"{label}: the detail names the carrier-loop owner-thread precondition"
              s!"the detail was {reprStr detail}"
              (detail.contains "carrier loop"
                && detail.contains "owning thread"
                && detail.contains "withCarrierLoop")
        | other => do
            reportFailure label
              s!"expected Error.connectFailed naming the owner-thread precondition, got {reprStr other}"
            pure false

/-- The non-owner thread's side of `h2-outbound-dispatch-cross-thread`: open one stream, signal
`opened` so the owner thread can proceed to drive the loop, then await this stream's own handle
from the non-owner thread. -/
def nonOwnerOpenAndAwait
    (session : TransportLeanin.H2.Outbound.Session) (request : Request)
    (opened : IO.Promise (Except TransportLeanin.H2.Outbound.StreamFailure Unit)) :
    IO (Except TransportLeanin.H2.Outbound.StreamFailure Response) := do
  let openedOutcome : Except TransportLeanin.H2.Outbound.StreamFailure
      TransportLeanin.H2.Outbound.StreamHandle ←
    try TransportLeanin.H2.Outbound.Session.openStream session request
    catch error =>
      pure (.error (.refused s!"openStream threw on the non-owner thread: {error}"))
  match openedOutcome with
  | .error failure => do
      opened.resolve (.error failure)
      pure (.error failure)
  | .ok handle => do
      opened.resolve (.ok ())
      TransportLeanin.H2.Outbound.StreamHandle.await handle

/-- Row `h2-outbound-dispatch-cross-thread`: against the two-stream-interleaved peer, the owner
thread opens the first stream, a non-owner OS thread opens the second and awaits it, and the
owner thread drives the loop by awaiting its own handle; each handle yields its own distinct
parsed (status, body) pair. -/
def checkCrossThreadRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "two-stream-interleaved" "h2-outbound-dispatch-cross-thread"
      fun peer => do
    let label := "h2-outbound-dispatch-cross-thread"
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
            (streamRequest peer.port "/owner") with
        | .error failure => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            reportFailure label
              s!"Outbound.Session.openStream for the owner-opened stream returned a typed failure: {reprStr failure}"
            pure false
        | .ok ownerHandle => do
            let opened ← (IO.Promise.new : IO (IO.Promise
              (Except TransportLeanin.H2.Outbound.StreamFailure Unit)))
            let thread ← IO.asTask
              (nonOwnerOpenAndAwait session (streamRequest peer.port "/non-owner") opened)
              _root_.Task.Priority.dedicated
            let opened? ← IO.wait opened.result?
            match opened? with
            | none => do
                let _ ← TransportLeanin.H2.Outbound.Session.close session
                reportFailure label
                  "the non-owner thread did not report its openStream outcome"
                pure false
            | some (.error failure) => do
                let _ ← IO.wait thread
                let _ ← TransportLeanin.H2.Outbound.Session.close session
                reportFailure s!"{label}: non-owner openStream"
                  s!"Session.openStream returned a typed failure: {reprStr failure}"
                pure false
            | some (.ok ()) => do
                IO.println
                  s!"PASS {label}: the non-owner thread's Session.openStream returns without the owner driving the loop"
                let ownerOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await ownerHandle
                let ownerOk ← checkResponseOutcome
                  s!"{label}: owner-opened handle" 200 "first-body".toUTF8 ownerOutcome
                let nonOwnerJoin ← IO.wait thread
                let nonOwnerOk ←
                  match nonOwnerJoin with
                  | .error error => do
                      reportFailure s!"{label}: non-owner thread" s!"the thread threw: {error}"
                      pure false
                  | .ok outcome => do
                      checkResponseOutcome
                        s!"{label}: non-owner-opened handle" 201 "second".toUTF8 outcome
                let note ← TransportLeanin.H2.Outbound.Session.close session
                let closeOk ← checkThat s!"{label}: Outbound.Session.close returns none"
                  (match note with
                   | none => "the condition was false"
                   | some error => s!"expected none, got some {reprStr error}")
                  note.isNone
                pure (ownerOk && nonOwnerOk && closeOk)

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
        let ownerOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkSingleOwner lp e executable
        let offOwnerOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkOffOwnerRow lp e executable
        let crossOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkCrossThreadRow lp e executable
        let ok := ownerOk && offOwnerOk && crossOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-h2-outbound-session-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-outbound-session-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninH2OutboundSessionContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundSessionContract.run args

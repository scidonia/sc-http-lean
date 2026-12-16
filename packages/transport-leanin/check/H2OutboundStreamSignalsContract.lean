/-
  Behavior contract for per-stream deadline and handle-cancel signals over the outbound HTTP/2
  dispatcher.

  Actor: one caller of `TransportLeanin.H2.Outbound` — the owner thread inside
  `Runtime.withCarrierLoop`.

  Boundary: the dispatcher route end to end against a package-local loopback HTTP/2 peer process
  over `127.0.0.1`: `Outbound.connect` → `Outbound.Session.openStream` (twice, before either is
  awaited) → `Outbound.StreamHandle.deadline` or `Outbound.StreamHandle.cancel` on stream A's
  handle → `Outbound.StreamHandle.await` on each handle → `Outbound.Session.close`. The scenario
  observes only the public API's returns and the peer's wire behavior; no lane state, latch,
  mailbox or live set is reachable.

  Scenarios:

  * `h2-outbound-deadline-cancels-its-stream`: the peer in mode `signal-deadline` (server
    SETTINGS, read the client preface/SETTINGS/ACK and the two request HEADERS recording their
    stream identifiers in arrival order, answer the second-arrived stream with a 200 response
    with body `ok`, then validate on the wire that the first-arrived stream receives one
    RST_STREAM carrying the CANCEL code 8 and that no frame resets any other stream). The owner
    connects, opens streams A and B before either is awaited, and delivers the deadline signal on
    A's handle once both opens have returned; A's handle is asserted to be exactly
    `.error .deadline` with the constructor matched structurally; after that await a second
    deadline signal on the settled handle A is asserted to return `.ok ()` (a benign no-op with
    no further wire reset), B's handle is asserted to be `.ok` with status 200, body byte-equal
    to `ok`, and version major 2, `Session.close` is asserted to return `none`, and the peer is
    asserted to exit 0 after validating that exactly one RST_STREAM with the CANCEL code 8
    arrived on A's stream and no frame reset any other stream.
  * `h2-outbound-cancel-cancels-its-stream`: the same shape against peer mode `signal-cancel`
    with the handle-cancel signal, asserting exactly `.error .cancelled` on A's handle, a second
    cancel signal on the settled handle returning `.ok ()`, and the sibling's own 200/`ok`
    response.

  Each row runs inside its own `withCarrierLoop`; no assertion depends on elapsed time. The check
  executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit; the peer needs no TLS library, only `-pthread`):

    nix develop "path:$PWD" -c timeout --kill-after=1s 40s bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-outbound-stream-signals-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-outbound-stream-signals.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/signal-peer" check/H2OutboundSignalPeer.c &&
      TRANSPORT_LEANIN_PEER="$artifacts/signal-peer" lake exe transport-leanin-h2-outbound-stream-signals-contract'
-/
import Http.H2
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

namespace TransportLeaninH2OutboundStreamSignalsContract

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
  /-- Wait for the peer to exit on its own and return its exit status. -/
  waitExit : IO UInt32
  /-- Release the peer: kill it if still running and reap the process; idempotent. -/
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

/-- Start the package-local signal peer in `mode` and read the `PORT <n>` line it prints after
binding an ephemeral port on `127.0.0.1`. Any other readiness line, or a port outside 1..65535, is
a named setup failure. The peer is reaped on failure. -/
def startPeer (executable mode : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let waited ← IO.mkRef (false : Bool)
  let exitCode ← IO.mkRef (0 : UInt32)
  let waitOnce : IO UInt32 := do
    if ← waited.get then
      pure (← exitCode.get)
    else do
      let code ← child.wait
      exitCode.set code
      waited.set true
      pure code
  let reap : IO Unit := do
    if ← waited.get then
      pure ()
    else do
      try child.kill catch _ => pure ()
      try
        let code ← child.wait
        exitCode.set code
        waited.set true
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
            s!"the loopback signal peer reported port {port}, not a nonzero port in 1..65535")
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
          pure { port := port, waitExit := waitOnce, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback signal peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback signal peer in mode {mode} failed: {error}"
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

/-- Which per-stream signal a row delivers: the deadline or the handle cancel. -/
inductive SignalKind where
  | deadline
  | cancelled

def SignalKind.label : SignalKind → String
  | .deadline => "h2-outbound-deadline-cancels-its-stream"
  | .cancelled => "h2-outbound-cancel-cancels-its-stream"

def SignalKind.peerMode : SignalKind → String
  | .deadline => "signal-deadline"
  | .cancelled => "signal-cancel"

def SignalKind.signalName : SignalKind → String
  | .deadline => "deadline"
  | .cancelled => "cancel"

def SignalKind.streamPath : SignalKind → String
  | .deadline => "/deadline"
  | .cancelled => "/cancel"

def SignalKind.failureName : SignalKind → String
  | .deadline => "deadline"
  | .cancelled => "cancelled"

/-- Deliver the row's signal on `handle` through the public `StreamHandle` operation. -/
def deliverSignal (kind : SignalKind)
    (handle : TransportLeanin.H2.Outbound.StreamHandle) :
    IO (Except TransportLeanin.H2.Outbound.StreamFailure Unit) :=
  match kind with
  | .deadline => TransportLeanin.H2.Outbound.StreamHandle.deadline handle
  | .cancelled => TransportLeanin.H2.Outbound.StreamHandle.cancel handle

/-- Assert one handle's outcome is exactly `.error .deadline` or `.error .cancelled` for the row's
signal: the constructor is matched structurally. -/
def checkSignalOutcome (kind : SignalKind) (label : String)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) : IO Bool :=
  match kind, outcome with
  | .deadline, .error .deadline => do
      IO.println s!"PASS {label}: the stream outcome is exactly StreamFailure.deadline"
      pure true
  | .cancelled, .error .cancelled => do
      IO.println s!"PASS {label}: the stream outcome is exactly StreamFailure.cancelled"
      pure true
  | .deadline, .error other => do
      reportFailure s!"{label}: the stream outcome is exactly StreamFailure.deadline"
        s!"expected StreamFailure.deadline, got {reprStr other}"
      pure false
  | .cancelled, .error other => do
      reportFailure s!"{label}: the stream outcome is exactly StreamFailure.cancelled"
        s!"expected StreamFailure.cancelled, got {reprStr other}"
      pure false
  | _, .ok response => do
      reportFailure
        s!"{label}: the stream outcome is exactly StreamFailure.{kind.failureName}"
        s!"await returned a response with status {response.status.code} and {response.body.size} body octets"
      pure false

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

/-- Open one bodyless GET stream on `session`, returning its handle or reporting a named failure
when the open returns a typed refusal. -/
def openOrReport (session : TransportLeanin.H2.Outbound.Session) (port : Nat)
    (path : String) (label streamName : String) :
    IO (Option TransportLeanin.H2.Outbound.StreamHandle) := do
  match ← TransportLeanin.H2.Outbound.Session.openStream session
      (streamRequest port path) with
  | .error failure => do
      reportFailure label
        s!"Outbound.Session.openStream for stream {streamName} returned a typed failure: {reprStr failure}"
      pure none
  | .ok handle => do
      IO.println s!"PASS {label}: Outbound.Session.openStream returns a handle for stream {streamName}"
      pure (some handle)

/-- Run one signal row: open A then B before awaiting either, deliver the signal on A's handle
once both opens have returned, assert A's typed signal outcome, B's own 200/`ok` response,
`Session.close` returning `none`, and the peer exiting 0 after its wire validation. -/
def checkSignalsRow (kind : SignalKind) (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  let label := kind.label
  withPeer executable kind.peerMode label fun peer => do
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
        match ← openOrReport session peer.port (kind.streamPath) label "A" with
        | none => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure false
        | some aHandle =>
            match ← openOrReport session peer.port "/sibling" label "B" with
            | none => do
                let _ ← TransportLeanin.H2.Outbound.Session.close session
                pure false
            | some bHandle => do
                let signalOutcome ← deliverSignal kind aHandle
                let signalOk ←
                  match signalOutcome with
                  | .ok () => do
                      IO.println s!"PASS {label}: delivering the {kind.signalName} signal on A's handle returns .ok ()"
                      pure true
                  | .error failure => do
                      reportFailure
                        s!"{label}: delivering the {kind.signalName} signal on A's handle returns .ok ()"
                        s!"the signal returned typed failure {reprStr failure}"
                      pure false
                let aOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await aHandle
                let aOk ← checkSignalOutcome kind s!"{label}: A handle" aOutcome
                let repeatOutcome ← deliverSignal kind aHandle
                let repeatOk ←
                  match repeatOutcome with
                  | .ok () => do
                      IO.println s!"PASS {label}: a second {kind.signalName} signal on the settled handle A returns a no-op .ok ()"
                      pure true
                  | .error failure => do
                      reportFailure
                        s!"{label}: a second {kind.signalName} signal on the settled handle A returns a no-op .ok ()"
                        s!"expected .ok (), got typed failure {reprStr failure}"
                      pure false
                let bOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await bHandle
                let bOk ← checkResponseOutcome s!"{label}: B handle" 200 "ok".toUTF8 bOutcome
                let closeNote ← TransportLeanin.H2.Outbound.Session.close session
                let closeOk ← checkThat s!"{label}: Outbound.Session.close returns none"
                  (match closeNote with
                   | none => "the condition was false"
                   | some error => s!"expected none, got some {reprStr error}")
                  closeNote.isNone
                let exitOk ←
                  if closeNote.isNone then do
                    let code ← peer.waitExit
                    checkEq
                      s!"{label}: the loopback signal peer exits 0 after validating the wire RST_STREAM CANCEL on A's stream only"
                      0 code
                  else do
                    reportFailure
                      s!"{label}: the loopback signal peer exits 0 after validating the wire RST_STREAM CANCEL on A's stream only"
                      "the session did not close cleanly, so the peer was not awaited to exit"
                    pure false
                pure (signalOk && aOk && repeatOk && bOk && closeOk && exitOk)

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback signal peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback signal peer executable is missing at {executable}"
        pure 1
      else do
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let deadlineOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkSignalsRow .deadline lp e executable
        let cancelOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkSignalsRow .cancelled lp e executable
        LeanIn.Runtime.Io.stop
        IO.println (if deadlineOk && cancelOk then
          "PASS transport-leanin-h2-outbound-stream-signals-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-outbound-stream-signals-contract: one or more cases failed")
        pure (if deadlineOk && cancelOk then 0 else 1)

end TransportLeaninH2OutboundStreamSignalsContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundStreamSignalsContract.run args

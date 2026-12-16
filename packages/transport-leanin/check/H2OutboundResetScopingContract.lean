/-
  Behavior contract for per-stream typed reset scoping over the outbound HTTP/2 dispatcher.

  Actor: one caller of `TransportLeanin.H2.Outbound` — the owner thread inside
  `Runtime.withCarrierLoop`.

  Boundary: the dispatcher route end to end against a package-local loopback HTTP/2 peer process
  over `127.0.0.1`: `Outbound.connect` → `Outbound.Session.openStream` (twice, before either is
  awaited) → `Outbound.StreamHandle.await` on each handle → `Outbound.Session.close`. The scenario
  observes only the public API's returns and the peer's wire behavior; no lane state, latch,
  mailbox or live set is reachable.

  Scenario:

  * `h2-outbound-reset-scoping-sibling-completes`: the peer in mode `reset-scoping` (server
    SETTINGS, read the client preface/SETTINGS/ACK and the two request HEADERS recording their
    stream identifiers in arrival order, send RST_STREAM with INTERNAL_ERROR code 2 on the
    first-arrived stream while the second stream is still active, then serve the second stream a
    200 response with body `ok`). The owner connects and opens streams A and B before either is
    awaited; A's handle is asserted to be `.error (.transport (.receiveFailed detail))` where
    `detail` is the refusal rendered for `ProtocolError.reset 2`, with the constructor matched
    structurally and the detail compared with `checkEq`; B's handle is asserted to be `.ok` with
    status 200 and body byte-equal to `ok`; `Session.close` is asserted to return `none`.

  The row runs inside its own `withCarrierLoop`; no assertion depends on elapsed time. The check
  executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit; the peer needs no TLS library, only `-pthread`):

    nix develop "path:$PWD" -c timeout --kill-after=1s 40s bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-outbound-reset-scoping-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-outbound-reset-scoping.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/loss-peer" check/H2OutboundLossPeer.c &&
      TRANSPORT_LEANIN_PEER="$artifacts/loss-peer" lake exe transport-leanin-h2-outbound-reset-scoping-contract'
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

namespace TransportLeaninH2OutboundResetScopingContract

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

/-- Start the package-local loss peer in `mode` and read the `PORT <n>` line it prints after
binding an ephemeral port on `127.0.0.1`. Any other readiness line, or a port outside 1..65535, is
a named setup failure. The peer is reaped on failure. -/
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
            s!"the loopback loss peer reported port {port}, not a nonzero port in 1..65535")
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
          s!"the loopback loss peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback loss peer in mode {mode} failed: {error}"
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

def peerAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def freshControls (executor : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  Controls.withoutStop hooks clock

/-- The refusal detail the dispatcher renders for the peer's own reset: derived from the route's
rendering form (`HTTP/2 protocol refusal: {reprStr error}`) and the protocol value itself rather
than retyped, so the fixture cannot silently disagree with the mapping. -/
def resetRefusalDetail : String :=
  s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset 2)}"

/-- Assert one handle's outcome is `.error (.transport (.receiveFailed expectedDetail))`: the
constructor is matched structurally and the detail compared with `checkEq` as its own reported
assertion. -/
def checkResetOutcome (label : String) (expectedDetail : String)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) : IO Bool := do
  match outcome with
  | .ok response => do
      reportFailure
        s!"{label}: the stream outcome constructor is StreamFailure.transport (Error.receiveFailed ...)"
        s!"await returned a response with status {response.status.code} and {response.body.size} body octets"
      pure false
  | .error failure => do
      let constructorOk ← checkThat
        s!"{label}: the stream outcome constructor is StreamFailure.transport (Error.receiveFailed ...)"
        s!"expected StreamFailure.transport (Error.receiveFailed ...), got {reprStr failure}"
        (match failure with
         | .transport (.receiveFailed _) => true
         | _ => false)
      let detailOk ←
        match failure with
        | .transport (.receiveFailed detail) =>
            checkEq s!"{label}: the reset detail is exactly the expected protocol refusal detail"
              expectedDetail detail
        | _ => do
            reportFailure
              s!"{label}: the reset detail is exactly the expected protocol refusal detail"
              s!"the observed failure {reprStr failure} carries no receiveFailed detail"
            pure false
      pure (constructorOk && detailOk)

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

/-- Row `h2-outbound-reset-scoping-sibling-completes`: the peer resets the first-arrived stream
with INTERNAL_ERROR while the sibling on the same session completes with its own 200/`ok`
response, and the session closes cleanly with `none`. -/
def checkResetScopingRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "reset-scoping" "h2-outbound-reset-scoping-sibling-completes" fun peer => do
    let label := "h2-outbound-reset-scoping-sibling-completes"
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
        match ← openOrReport session peer.port "/reset" label "A" with
        | none => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure false
        | some aHandle =>
            match ← openOrReport session peer.port "/sibling" label "B" with
            | none => do
                let _ ← TransportLeanin.H2.Outbound.Session.close session
                pure false
            | some bHandle => do
                let aOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await aHandle
                let aOk ← checkResetOutcome s!"{label}: A handle" resetRefusalDetail aOutcome
                let bOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await bHandle
                let bOk ← checkResponseOutcome s!"{label}: B handle" 200 "ok".toUTF8 bOutcome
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
        "FAIL setup: pass the compiled loopback loss peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback loss peer executable is missing at {executable}"
        pure 1
      else do
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let resetOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkResetScopingRow lp e executable
        LeanIn.Runtime.Io.stop
        IO.println (if resetOk then
          "PASS transport-leanin-h2-outbound-reset-scoping-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-outbound-reset-scoping-contract: one or more cases failed")
        pure (if resetOk then 0 else 1)

end TransportLeaninH2OutboundResetScopingContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundResetScopingContract.run args

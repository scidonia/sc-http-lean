/-
  Behavior contract for typed connection loss over the outbound HTTP/2 dispatcher.

  Actor: one caller of `TransportLeanin.H2.Outbound` per row — the owner thread inside
  `Runtime.withCarrierLoop`, plus a second OS thread in the close-during-await row that never
  enters the loop. Each row names which thread does what.

  Boundary: the dispatcher route end to end against a package-local loopback HTTP/2 peer process
  over `127.0.0.1`: `Outbound.connect` → `Outbound.Session.openStream` →
  `Outbound.StreamHandle.await` on each handle, then `Outbound.Session.close` (twice). The
  scenarios observe only the public API's returns and the peer's wire behavior; no lane state,
  latch, mailbox, live set or loss cell is reachable.

  Scenarios:

  * `h2-outbound-loss-goaway-both-handles`: the peer in mode `loss-goaway` (server SETTINGS, read
    the client preface/SETTINGS/ACK and the two request HEADERS, then send GOAWAY with
    last-stream identifier 1 and error code 11) while both streams are active. The owner connects
    and opens streams A and B before either is awaited; each handle's `await` is asserted to be
    `.error (.connectionLost goAwayRefusalDetail)` — the constructor matched structurally and the
    detail compared with `checkEq` — and the first `Session.close` to be
    `some (.receiveFailed goAwayRefusalDetail)` with the second close returning that same note.
  * `h2-outbound-loss-eof-both-handles-close-sane`: the peer in mode `loss-eof` (the same
    handshake, then FIN with no response frames). Both handles assert
    `.error (.connectionLost "the HTTP/2 peer closed the connection")`; the first `Session.close`
    reports `some (.receiveFailed "the HTTP/2 peer closed the connection")` and the second returns
    that same note.
  * `h2-outbound-loss-abrupt-both-handles`: the peer in mode `loss-abrupt` (the same handshake,
    then `SO_LINGER` on/0 forcing RST instead of FIN). Both handles assert
    `.error (.connectionLost detail)` where `detail` begins with the read-arm error prefix
    `"reading from the HTTP/2 connection failed: "`; the first `Session.close` reports
    `some (.receiveFailed closeDetail)` whose detail is byte-equal to each handle's own loss
    detail (one episode, one cause detail), and the second close returns that same note.
  * `h2-outbound-loss-close-during-owner-await`: the peer in mode `loss-stall` (server SETTINGS,
    read one request HEADERS, then hold the connection open and answer nothing). The owner opens
    stream A and receives its handle; a second OS thread then calls `Session.close` and reports
    its result through a promise; the owner calls `A.await` and asserts
    `.error (.connectionLost "the outbound HTTP/2 session was closed before the stream
    completed")`, then waits on the close promise and asserts `none`, and a second close returns
    `none`.

  Each row runs inside its own `withCarrierLoop`; no assertion depends on elapsed time. The check
  executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit; the peer needs no TLS library, only `-pthread`):

    nix develop "path:$PWD" -c timeout --kill-after=1s 40s bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-outbound-loss-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-outbound-loss.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/loss-peer" check/H2OutboundLossPeer.c &&
      TRANSPORT_LEANIN_PEER="$artifacts/loss-peer" lake exe transport-leanin-h2-outbound-loss-contract'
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

namespace TransportLeaninH2OutboundLossContract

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

/-- The refusal detail the dispatcher renders for the peer's own GOAWAY refusal. Derived from the
route's rendering form (`HTTP/2 protocol refusal: {reprStr error}`) and the protocol value itself
rather than retyped, so the fixture cannot silently disagree with the mapping. -/
def goAwayRefusalDetail : String :=
  s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.goAway 11 1)}"

/-- The read-arm error prefix the dispatcher wraps around a carrier read failure. -/
def readErrorPrefix : String := "reading from the HTTP/2 connection failed: "

/-- The detail a connection is failed with when its read arm observes end of input. -/
def eofDetail : String := "the HTTP/2 peer closed the connection"

/-- The detail a live stream is failed with when the session is closed before it completes. -/
def closedBeforeCompletionDetail : String :=
  "the outbound HTTP/2 session was closed before the stream completed"

/-- The cause detail a typed failure carries: the `connectionLost` detail or the inner
`Error.receiveFailed` detail of a `.transport` failure. Used to report the observed detail beside
the constructor assertion, so a wrong-constructor near-miss still names the detail it carried. -/
def observedDetail? (failure : TransportLeanin.H2.Outbound.StreamFailure) : Option String :=
  match failure with
  | .connectionLost detail => some detail
  | .transport (.receiveFailed detail) => some detail
  | _ => none

/-- Assert one handle's outcome is `.error (.connectionLost expectedDetail)`: the constructor is
matched structurally and the detail compared with `checkEq` as its own reported assertion. -/
def checkConnectionLostOutcome (label : String) (expectedDetail : String)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) : IO Bool := do
  match outcome with
  | .ok response => do
      reportFailure s!"{label}: the stream outcome constructor is StreamFailure.connectionLost"
        s!"await returned a response with status {response.status.code} and {response.body.size} body octets"
      pure false
  | .error failure => do
      let constructorOk ← checkThat
        s!"{label}: the stream outcome constructor is StreamFailure.connectionLost"
        s!"expected StreamFailure.connectionLost, got {reprStr failure}"
        (match failure with
         | .connectionLost _ => true
         | _ => false)
      let detailOk ←
        match observedDetail? failure with
        | some observed =>
            checkEq s!"{label}: the loss detail is exactly the expected cause detail"
              expectedDetail observed
        | none => do
            reportFailure s!"{label}: the loss detail is exactly the expected cause detail"
              s!"the observed failure {reprStr failure} carries no cause detail"
            pure false
      pure (constructorOk && detailOk)

/-- Assert one handle's outcome is `.error (.connectionLost detail)` whose detail begins with the
read-arm error prefix, returning the detail so the close note can be bound to that same episode's
cause. -/
def checkReadArmLossOutcome (label : String) (requiredPrefix : String)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) :
    IO (Bool × Option String) := do
  match outcome with
  | .ok response => do
      reportFailure s!"{label}: the stream outcome constructor is StreamFailure.connectionLost"
        s!"await returned a response with status {response.status.code} and {response.body.size} body octets"
      pure (false, none)
  | .error (.connectionLost detail) => do
      IO.println s!"PASS {label}: the stream outcome constructor is StreamFailure.connectionLost"
      let prefixOk ← checkThat s!"{label}: the loss detail begins with the read-arm error prefix"
        s!"expected a detail beginning with {reprStr requiredPrefix}, got {reprStr detail}"
        (detail.startsWith requiredPrefix)
      pure (prefixOk, some detail)
  | .error other => do
      reportFailure s!"{label}: the stream outcome constructor is StreamFailure.connectionLost"
        s!"expected StreamFailure.connectionLost, got {reprStr other}"
      pure (false, none)

/-- Assert one `Session.close` note is `some (.receiveFailed expectedDetail)`: the constructor is
matched structurally and the detail compared as its own reported assertion. -/
def checkCloseNote (label : String) (expectedDetail : String)
    (note : Option TransportLeanin.Error) : IO Bool := do
  match note with
  | some (.receiveFailed detail) => do
      IO.println s!"PASS {label}: Session.close reports some (Error.receiveFailed ...)"
      checkEq s!"{label}: the close note detail is exactly the expected cause detail"
        expectedDetail detail
  | none => do
      reportFailure s!"{label}: Session.close reports some (Error.receiveFailed ...)"
        "expected some (Error.receiveFailed ...), got none"
      pure false
  | some other => do
      reportFailure s!"{label}: Session.close reports some (Error.receiveFailed ...)"
        s!"expected some (Error.receiveFailed ...), got some {reprStr other}"
      pure false

/-- Assert one `Session.close` note is `some (.receiveFailed closeDetail)` whose detail is
byte-equal to the handle's loss detail, binding the close note to the same episode's cause; returns
the close detail for the sibling handle's binding. -/
def checkCloseNoteMatches (label : String) (handleDetail : String)
    (note : Option TransportLeanin.Error) : IO (Bool × Option String) := do
  match note with
  | some (.receiveFailed closeDetail) => do
      IO.println s!"PASS {label}: Session.close reports some (Error.receiveFailed ...)"
      let detailOk ← checkEq
        s!"{label}: the close note detail is byte-equal to the handle's loss detail"
        handleDetail closeDetail
      pure (detailOk, some closeDetail)
  | none => do
      reportFailure s!"{label}: Session.close reports some (Error.receiveFailed ...)"
        "expected some (Error.receiveFailed ...), got none"
      pure (false, none)
  | some other => do
      reportFailure s!"{label}: Session.close reports some (Error.receiveFailed ...)"
        s!"expected some (Error.receiveFailed ...), got some {reprStr other}"
      pure (false, none)

/-- Assert a repeated `Session.close` reports the same note as the first close. -/
def checkRepeatedCloseNote (label : String) (first second : Option TransportLeanin.Error) :
    IO Bool :=
  checkEq label first second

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

/-- Connect one session on the owner thread and report a named failure on a typed refusal. -/
def connectOrReport (lp : LeanIn.Runtime.Io.CarrierLoop) (executor : CheckExecutor)
    (config : Config) (peer : Peer) (label : String) :
    IO (Option TransportLeanin.H2.Outbound.Session) := do
  let controls ← freshControls executor
  match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
      (peerAddress peer.port) with
  | .error error => do
      reportFailure label
        s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
      pure none
  | .ok session => do
      IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
      pure (some session)

/-- Open two bodyless GET streams before either is awaited, closing the session and reporting a
named failure if either open is refused. -/
def openPairOrClose (session : TransportLeanin.H2.Outbound.Session) (port : Nat)
    (label firstPath secondPath : String) :
    IO (Option (TransportLeanin.H2.Outbound.StreamHandle × TransportLeanin.H2.Outbound.StreamHandle)) := do
  match ← openOrReport session port firstPath label "A" with
  | none => do
      let _ ← TransportLeanin.H2.Outbound.Session.close session
      pure none
  | some aHandle =>
      match ← openOrReport session port secondPath label "B" with
      | none => do
          let _ ← TransportLeanin.H2.Outbound.Session.close session
          pure none
      | some bHandle => pure (some (aHandle, bHandle))

/-- Row `h2-outbound-loss-goaway-both-handles`: both active handles report the typed
`.connectionLost` constructor carrying the peer's GOAWAY refusal detail, and both closes report the
same episode's `.receiveFailed` note. -/
def checkGoawayRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "loss-goaway" "h2-outbound-loss-goaway-both-handles" fun peer => do
    let label := "h2-outbound-loss-goaway-both-handles"
    let config : Config := { clientKind := .pinned }
    match ← connectOrReport lp executor config peer label with
    | none => pure false
    | some session =>
        match ← openPairOrClose session peer.port label "/first" "/second" with
        | none => pure false
        | some (aHandle, bHandle) => do
            let aOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await aHandle
            let aOk ← checkConnectionLostOutcome s!"{label}: A handle"
              goAwayRefusalDetail aOutcome
            let bOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await bHandle
            let bOk ← checkConnectionLostOutcome s!"{label}: B handle"
              goAwayRefusalDetail bOutcome
            let firstNote ← TransportLeanin.H2.Outbound.Session.close session
            let firstOk ← checkCloseNote s!"{label}: first Session.close"
              goAwayRefusalDetail firstNote
            let secondNote ← TransportLeanin.H2.Outbound.Session.close session
            let secondOk ← checkRepeatedCloseNote
              s!"{label}: second Session.close reports the same note" firstNote secondNote
            pure (aOk && bOk && firstOk && secondOk)

/-- Row `h2-outbound-loss-eof-both-handles-close-sane`: a peer FIN fails both active handles typed
with the read-arm EOF detail, and both closes report the same episode's note. -/
def checkEofRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "loss-eof" "h2-outbound-loss-eof-both-handles-close-sane" fun peer => do
    let label := "h2-outbound-loss-eof-both-handles-close-sane"
    let config : Config := { clientKind := .pinned }
    match ← connectOrReport lp executor config peer label with
    | none => pure false
    | some session =>
        match ← openPairOrClose session peer.port label "/eof-a" "/eof-b" with
        | none => pure false
        | some (aHandle, bHandle) => do
            let aOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await aHandle
            let aOk ← checkConnectionLostOutcome s!"{label}: A handle" eofDetail aOutcome
            let bOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await bHandle
            let bOk ← checkConnectionLostOutcome s!"{label}: B handle" eofDetail bOutcome
            let firstNote ← TransportLeanin.H2.Outbound.Session.close session
            let firstOk ← checkCloseNote s!"{label}: first Session.close" eofDetail firstNote
            let secondNote ← TransportLeanin.H2.Outbound.Session.close session
            let secondOk ← checkRepeatedCloseNote
              s!"{label}: second Session.close reports the same note" firstNote secondNote
            pure (aOk && bOk && firstOk && secondOk)

/-- Row `h2-outbound-loss-abrupt-both-handles`: a peer RST fails both active handles typed with the
read-arm error prefix, and the close note's detail is byte-equal to each handle's own loss detail;
the second close returns that same note. -/
def checkAbruptRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "loss-abrupt" "h2-outbound-loss-abrupt-both-handles" fun peer => do
    let label := "h2-outbound-loss-abrupt-both-handles"
    let config : Config := { clientKind := .pinned }
    match ← connectOrReport lp executor config peer label with
    | none => pure false
    | some session =>
        match ← openPairOrClose session peer.port label "/abrupt-a" "/abrupt-b" with
        | none => pure false
        | some (aHandle, bHandle) => do
            let aOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await aHandle
            let (aOk, aDetail?) ← checkReadArmLossOutcome s!"{label}: A handle"
              readErrorPrefix aOutcome
            let bOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await bHandle
            let (bOk, bDetail?) ← checkReadArmLossOutcome s!"{label}: B handle"
              readErrorPrefix bOutcome
            let firstNote ← TransportLeanin.H2.Outbound.Session.close session
            let (firstOk, closeDetail?, secondOk) ←
              match aDetail?, bDetail? with
              | some aDetail, some bDetail => do
                  let (firstOk, closeDetail?) ← checkCloseNoteMatches
                    s!"{label}: first Session.close" aDetail firstNote
                  let siblingOk ←
                    match closeDetail? with
                    | some closeDetail =>
                        checkEq
                          s!"{label}: the close note detail is byte-equal to B handle's loss detail"
                          bDetail closeDetail
                    | none => pure false
                  let secondNote ← TransportLeanin.H2.Outbound.Session.close session
                  let secondOk ← checkRepeatedCloseNote
                    s!"{label}: second Session.close reports the same note"
                    firstNote secondNote
                  pure (firstOk && siblingOk, closeDetail?, secondOk)
              | _, _ => do
                  let secondNote ← TransportLeanin.H2.Outbound.Session.close session
                  let secondOk ← checkRepeatedCloseNote
                    s!"{label}: second Session.close reports the same note"
                    firstNote secondNote
                  pure (false, none, secondOk)
            let _ := closeDetail?
            pure (aOk && bOk && firstOk && secondOk)

/-- Row `h2-outbound-loss-close-during-owner-await`: a non-owner `Session.close` while the owner
awaits a stalled stream resolves the stream through the `.done` arm's typed detail and returns
`none`; the owner's second close also returns `none`. -/
def checkCloseDuringOwnerAwaitRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "loss-stall" "h2-outbound-loss-close-during-owner-await" fun peer => do
    let label := "h2-outbound-loss-close-during-owner-await"
    let config : Config := { clientKind := .pinned }
    match ← connectOrReport lp executor config peer label with
    | none => pure false
    | some session =>
        match ← openOrReport session peer.port "/stalled" label "A" with
        | none => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure false
        | some aHandle => do
            let completion ← (IO.Promise.new : IO (IO.Promise (Option TransportLeanin.Error)))
            let closeOnOtherThread : IO Unit := do
              let note ← TransportLeanin.H2.Outbound.Session.close session
              completion.resolve note
            let thread ← IO.asTask closeOnOtherThread _root_.Task.Priority.dedicated
            let aOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await aHandle
            let aOk ← checkConnectionLostOutcome s!"{label}: A handle"
              closedBeforeCompletionDetail aOutcome
            let closeOutcome? ← IO.wait completion.result?
            let closeOk ←
              match closeOutcome? with
              | none => do
                  reportFailure s!"{label}: the non-owner Session.close result"
                    "the close promise was not resolved"
                  pure false
              | some note =>
                  checkThat s!"{label}: the non-owner Session.close returns none"
                    s!"expected none for a clean close while a stream was in flight, got {reprStr note}"
                    note.isNone
            let _ ← IO.wait thread
            let secondNote ← TransportLeanin.H2.Outbound.Session.close session
            let secondOk ← checkThat s!"{label}: the second Session.close returns none"
              s!"expected none, got {reprStr secondNote}" secondNote.isNone
            pure (aOk && closeOk && secondOk)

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
        let goawayOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkGoawayRow lp e executable
        let eofOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkEofRow lp e executable
        let abruptOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkAbruptRow lp e executable
        let closeOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkCloseDuringOwnerAwaitRow lp e executable
        let ok := goawayOk && eofOk && abruptOk && closeOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-h2-outbound-loss-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-outbound-loss-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninH2OutboundLossContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundLossContract.run args

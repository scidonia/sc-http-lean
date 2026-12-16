/-
  Behavior contract for full-duplex request and response bodies over the outbound HTTP/2
  dispatcher.

  Actor: one caller of `TransportLeanin.H2.Outbound` — the owner thread inside
  `Runtime.withCarrierLoop`.

  Boundary: the dispatcher route end to end against a package-local loopback HTTP/2 peer process
  over `127.0.0.1`: `Outbound.connect` → `Outbound.Session.openStreamDuplex` for stream A with a
  gated streamed `BodySource` → `Outbound.Session.openStream` for a bodyless sibling B →
  `Outbound.DuplexHandle.read?` on A while the source is mid-stream → `Outbound.DuplexHandle.await`
  on A → `Outbound.StreamHandle.await` on B → `Outbound.Session.close`. The scenario observes only
  the public API's returns, the caller-supplied body source fixture's state, and the peer's wire
  behavior; no lane state, latch, queue, mailbox or live set is reachable.

  Scenario:

  * `h2-outbound-duplex-bodies-flow-concurrently`: the peer in mode `duplex-interleave` (server
    SETTINGS, read the client preface/SETTINGS/ACK and two request HEADERS recording their stream
    identifiers in arrival order — first = duplex stream A, second = plain stream B — answer B
    with a complete 200/`ok` response, read A's first request DATA frame, send A's response
    HEADERS 200 and DATA `early` without END_STREAM, keep reading A's request DATA until
    END_STREAM requiring a non-empty request DATA frame after the response DATA, then send A's
    final response DATA `late` with END_STREAM and drain until the client closes). The owner
    connects, opens A as a duplex stream whose body source gates its second piece on a release
    the scenario performs only after `read?` has returned a response piece, opens B before reading
    A, reads A's first piece via `read?` and asserts it is exactly `.data "early"` while the
    source is still mid-stream (not finished and not released), releases the source's remaining
    piece, reads A's pieces via `read?` until `none` and asserts the pieces are exactly `early`
    then `late` with no trailer pieces, asserts `read?` after completion returns `none`, awaits A
    and asserts status 200 with body `earlylate` and version major 2, awaits B and asserts its own
    200/`ok` response, closes the session with `none`, and asserts the peer exits 0 after
    validating the wire interleave.

  The row runs inside its own `withCarrierLoop`; no assertion depends on elapsed time. The check
  executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit; the peer needs no TLS library, only `-pthread`):

    nix develop "path:$PWD" -c timeout --kill-after=1s 40s bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-outbound-duplex-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-outbound-duplex.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/duplex-peer" check/H2OutboundDuplexPeer.c &&
      TRANSPORT_LEANIN_PEER="$artifacts/duplex-peer" lake exe transport-leanin-h2-outbound-duplex-contract'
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

namespace TransportLeaninH2OutboundDuplexContract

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

/-- A readable rendering of a piece list for failure messages. -/
def describePieces (pieces : List ByteArray) : String :=
  String.intercalate ", " (pieces.map describeBytes)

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

/-- Start the package-local duplex peer in `mode` and read the `PORT <n>` line it prints after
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
            s!"the loopback duplex peer reported port {port}, not a nonzero port in 1..65535")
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
          s!"the loopback duplex peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback duplex peer in mode {mode} failed: {error}"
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

/-! ## The gated body source fixture -/

/-- The caller's body source begins with `alpha`; its remaining piece `beta` is released only by
the scenario after the first response piece has been observed, so the source is still mid-stream
when response octets arrive. -/
structure BodyControlState where
  released : Bool := false
  finished : Bool := false
  pulls : Nat := 0

structure BodyControl where
  state : Std.Mutex BodyControlState
  ready : Std.Condvar

def BodyControl.new : IO BodyControl := do
  pure { state := ← Std.Mutex.new ({} : BodyControlState), ready := ← Std.Condvar.new }

/-- Release the source's remaining piece and wake the waiting pull. -/
def BodyControl.release (control : BodyControl) : IO Unit := do
  control.state.atomically do
    set { (← get) with released := true }
  control.ready.notifyAll

def BodyControl.snapshot (control : BodyControl) : IO BodyControlState :=
  control.state.atomically do pure (← get)

/-- The gated streamed body source: first pull returns `alpha`, the second waits for the
scenario's release and returns `beta`, and the third marks the source finished and ends. -/
def BodyControl.source (control : BodyControl) : BodySource :=
  { length := none
    openReader := do
      pure { next := do
        let index ← control.state.atomically do
          let st ← get
          set { st with pulls := st.pulls + 1 }
          pure st.pulls
        match index with
        | 0 => pure (.piece "alpha".toUTF8)
        | 1 => do
            control.state.atomicallyOnce control.ready
              (pred := do return (← get).released)
              (k := pure ())
            pure (.piece "beta".toUTF8)
        | _ => do
            control.state.atomically do
              set { (← get) with finished := true }
            pure .end } }

/-! ## The scenario -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def streamRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def duplexRequest (port : Nat) (control : BodyControl) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/duplex" }
    bodySource := some (control.source) }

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

/-- The row `h2-outbound-duplex-bodies-flow-concurrently`: a gated streamed request body keeps
pulling while response DATA octets arrive incrementally on the duplex handle, the wire interleaves
request DATA after response DATA on stream A, and both handles complete with their own parsed
responses. -/
def checkDuplexRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  let label := "h2-outbound-duplex-bodies-flow-concurrently"
  withPeer executable "duplex-interleave" label fun peer => do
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
        let control ← BodyControl.new
        match ← TransportLeanin.H2.Outbound.Session.openStreamDuplex session
            (duplexRequest peer.port control) with
        | .error failure => do
            reportFailure label
              s!"Outbound.Session.openStreamDuplex for stream A returned a typed failure: {reprStr failure}"
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure false
        | .ok aHandle => do
            IO.println s!"PASS {label}: Outbound.Session.openStreamDuplex returns a duplex handle for stream A"
            match ← openOrReport session peer.port "/sibling" label "B" with
            | none => do
                let _ ← TransportLeanin.H2.Outbound.Session.close session
                pure false
            | some bHandle => do
                let first? ← TransportLeanin.H2.Outbound.DuplexHandle.read? aHandle
                let firstOk ←
                  match first? with
                  | some (.data bytes) =>
                      checkEqBytes
                        s!"{label}: the first response piece delivered by read? is exactly early"
                        "early".toUTF8 bytes
                  | some (.trailers _) => do
                      reportFailure
                        s!"{label}: the first response piece delivered by read? is exactly early"
                        "expected a .data piece, got .trailers"
                      pure false
                  | none => do
                      reportFailure
                        s!"{label}: the first response piece delivered by read? is exactly early"
                        "read? returned none before any response piece arrived"
                      pure false
                let snapshot ← control.snapshot
                let midStreamOk ← checkThat
                  s!"{label}: the first response piece arrived while the request body source was mid-stream"
                  s!"expected the source to still be pulling (released={snapshot.released}, finished={snapshot.finished}, pulls={snapshot.pulls})"
                  (!snapshot.finished && !snapshot.released && snapshot.pulls >= 1)
                control.release
                let mut pieces : List ByteArray := []
                match first? with
                | some (.data bytes) => pieces := pieces ++ [bytes]
                | _ => pure ()
                let mut sawTrailers := false
                let mut go := true
                while go do
                  match ← TransportLeanin.H2.Outbound.DuplexHandle.read? aHandle with
                  | none => go := false
                  | some (.data bytes) => pieces := pieces ++ [bytes]
                  | some (.trailers _) => sawTrailers := true
                let expectedPieces : List ByteArray := ["early".toUTF8, "late".toUTF8]
                let piecesOk ← checkThat
                  s!"{label}: read? delivers exactly the response DATA pieces early then late and then none"
                  s!"expected [\"early\", \"late\"] with no trailer pieces, got [{describePieces pieces}] (sawTrailers={sawTrailers})"
                  (pieces == expectedPieces && !sawTrailers)
                let aOutcome ← TransportLeanin.H2.Outbound.DuplexHandle.await aHandle
                let aOk ← checkResponseOutcome s!"{label}: A handle" 200 "earlylate".toUTF8 aOutcome
                let afterAwait? ← TransportLeanin.H2.Outbound.DuplexHandle.read? aHandle
                let afterDetail :=
                  match afterAwait? with
                  | none => "none"
                  | some (.data bytes) => s!"some (.data {describeBytes bytes})"
                  | some (.trailers _) => "some (.trailers ...)"
                let completedOk ← checkThat
                  s!"{label}: read? after completion returns none"
                  s!"expected none, got {afterDetail}" afterAwait?.isNone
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
                      s!"{label}: the loopback duplex peer exits 0 after validating request DATA after response DATA on stream A"
                      0 code
                  else do
                    reportFailure
                      s!"{label}: the loopback duplex peer exits 0 after validating request DATA after response DATA on stream A"
                      "the session did not close cleanly, so the peer was not awaited to exit"
                    pure false
                pure (firstOk && midStreamOk && piecesOk && aOk && completedOk && bOk &&
                  closeOk && exitOk)

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback duplex peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback duplex peer executable is missing at {executable}"
        pure 1
      else do
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let duplexOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkDuplexRow lp e executable
        LeanIn.Runtime.Io.stop
        IO.println (if duplexOk then
          "PASS transport-leanin-h2-outbound-duplex-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-outbound-duplex-contract: one or more cases failed")
        pure (if duplexOk then 0 else 1)

end TransportLeaninH2OutboundDuplexContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundDuplexContract.run args

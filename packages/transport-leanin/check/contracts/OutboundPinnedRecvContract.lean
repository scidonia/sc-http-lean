/-
  Behavior contract for the outbound HTTP/2 dispatcher's pinned receive controls.

  Actor: the check process acting as a public client of `TransportLeanin.H2.Outbound` on the
  carrier loop's owning thread inside `Runtime.withCarrierLoop`, using only the public
  `Outbound.connect`, `Session.openStream`, `StreamHandle.await` and `Session.close` entries and
  the public `TransportLeanin.Controls` record.

  Boundary: the public connect, stream-handle and close outcomes beside the loopback HTTP/2 peer
  process's stdout exchange (`PORT`, `REQ`, `DONE` lines). Controls enter only through
  `Controls` (`hooks`, `clock`, `stop`, `readDeadline`, `deadlineAt`); no private dispatcher state
  is named and no live clock is read. The loopback peer is the check-owned plaintext h2c process
  compiled from `check/contracts/OutboundPinnedRecvPeer.c`: it binds `127.0.0.1` on an ephemeral
  port, accepts one connection, reads the client preface and SETTINGS, sends an empty server
  SETTINGS frame, answers the first request HEADERS with one complete 200/`ok` response, and exits
  0 when the connection ends.

  Rows (each runs with a fresh peer process, executor, carrier loop and `HarnessClock`; each
  prints `PASS <id>` or `FAIL <id>: detail`, and the process exits 0 only when every row passes):

  * `outbound-default-handshake-control`: with a fresh never-set stop token, no read deadline and
    no absolute deadline, `Outbound.connect` returns `.ok session`, one bodyless GET yields a
    response with version major 2, status 200 and body byte-equal to `ok`, `Session.close`
    returns `none`, and the peer printed `REQ` and exited 0. Establishes that the harness, peer,
    clock and recorder observe live route behavior.
  * `outbound-handshake-stop-red`: with the caller's stop token fired before `Outbound.connect`,
    the connect returns `.error (.receiveFailed "the HTTP/2 server SETTINGS read was stopped")`.
  * `outbound-handshake-deadline-red`: with `Controls.readDeadline` set to a spent zero bound
    and a fresh never-set stop token, the connect returns
    `.error (.receiveFailed "the HTTP/2 server SETTINGS read reached its deadline")`.
  * `outbound-session-stop-red`: after a clean handshake, the caller opens one bodyless GET,
    fires its stop token and awaits the handle; the handle reports
    `.error (.connectionLost "the HTTP/2 connection read was stopped")` and `Session.close`
    reports `some (.receiveFailed "the HTTP/2 connection read was stopped")`.
  * `outbound-session-deadline-red`: after a clean handshake at virtual instant 0 with
    `Controls.deadlineAt` set to 5,000,000,000 nanoseconds, the check advances its harness clock
    to that instant through a local marker before opening a bodyless GET; the handle reports
    `.error (.connectionLost "the HTTP/2 connection read reached its deadline")` and
    `Session.close` reports
    `some (.receiveFailed "the HTTP/2 connection read reached its deadline")`.

  Each row runs on the carrier loop's owner thread with an executor that starts no background
  carriers: `withCarrierLoop` does not drive the lane between calls, `Session.openStream` only
  enqueues its command and pushes the wake, and neither `Task.Cancel.cancel` nor
  `HarnessClock.advance` drives the lane. The lane is driven only by `StreamHandle.await` and
  `Session.close`, so the observation order follows the check's call order without waiting on
  peer output or sleeping. The check executable receives the compiled loopback peer as its first
  argument or through `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when
  neither is set. From the repository root (the artifact directory and compiled peer live outside
  the repository and are removed on exit; the peer needs no TLS library, only `-pthread`):

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build TransportLeanin &&
      artifacts=$(mktemp -d /tmp/transport-leanin-pinned-recv.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundPinnedRecvPeer.c &&
      timeout --kill-after=1s 60s lake env lean \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_common.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_mpsc.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
        --run check/contracts/OutboundPinnedRecvContract.lean "$artifacts/peer"'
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

namespace TransportLeaninOutboundPinnedRecvContract

/-! ## Reporting -/

def finishRow (label : String) (failures : List String) : IO Bool := do
  match failures with
  | [] => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      IO.println s!"FAIL {label}: {String.intercalate "; " failures}"
      pure false

/-- A readable rendering of bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def describeResponse (response : Response) : String :=
  s!"response status {response.status.code}, body {describeBytes response.body}, version major {response.version.major}"

/-! ## The loopback peer -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

structure Peer where
  port : Nat
  /-- Read the peer's remaining stdout lines and wait for it to exit on its own. -/
  finish : IO (List String × UInt32)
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

/-- Start the loopback peer and read the `PORT <n>` line it prints after binding an ephemeral port
on `127.0.0.1`. Any other readiness line, or a port outside 1..65535, is a named setup failure. The
peer is reaped on failure. -/
def startPeer (executable : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[]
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
  let finish : IO (List String × UInt32) := do
    let mut lines : List String := []
    let mut reading := true
    while reading do
      let line ← readLineFrom child.stdout 256
      let text := line.trimAscii.toString
      if text.isEmpty then
        reading := false
      else
        lines := lines ++ [text]
    let code ← waitOnce
    pure (lines, code)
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
            s!"the loopback h2c peer reported port {port}, not a nonzero port in 1..65535")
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
          pure { port := port, finish := finish, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback h2c peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable))
    catch error => do
      IO.println s!"FAIL {label}: starting the loopback h2c peer failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        IO.println s!"FAIL {label}: the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-! ## Shared request and outcome helpers -/

def streamRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def peerAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

/-- Assert one stream handle outcome is `.error (.connectionLost expectedDetail)`. -/
def streamFailureFailures (expectedDetail : String)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) : Array String :=
  match outcome with
  | .ok response =>
      #[s!"expected stream handle .error (.connectionLost {reprStr expectedDetail}), observed {describeResponse response}"]
  | .error failure =>
      if failure == TransportLeanin.H2.Outbound.StreamFailure.connectionLost expectedDetail then
        #[]
      else
        #[s!"expected stream handle .error (.connectionLost {reprStr expectedDetail}), observed .error {reprStr failure}"]

/-- Assert one `Session.close` note is `some (.receiveFailed expectedDetail)`. -/
def closeNoteFailures (expectedDetail : String)
    (note : Option TransportLeanin.Error) : Array String :=
  match note with
  | none =>
      #[s!"expected Session.close some (.receiveFailed {reprStr expectedDetail}), observed none"]
  | some (.receiveFailed detail) =>
      if detail == expectedDetail then
        #[]
      else
        #[s!"expected Session.close some (.receiveFailed {reprStr expectedDetail}), observed some (.receiveFailed {reprStr detail})"]
  | some other =>
      #[s!"expected Session.close some (.receiveFailed {reprStr expectedDetail}), observed some {reprStr other}"]

/-! ## Handshake control rows -/

def handshakeStopControls (e : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  let stop : LeanIn.Task.Task Unit := { cell := cell, token := token }
  LeanIn.Task.Cancel.cancel token
  pure { hooks := hooks, clock := clock, stop := stop, readDeadline := none, deadlineAt := none }

def handshakeDeadlineControls (e : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  let stop : LeanIn.Task.Task Unit := { cell := cell, token := token }
  let spent : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 0
  pure { hooks := hooks, clock := clock, stop := stop, readDeadline := some spent,
         deadlineAt := none }

def runHandshakeRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable label : String) (buildControls : CheckExecutor → IO Controls)
    (expectedDetail : String) : IO Bool :=
  withPeer executable label fun peer => do
    let controls ← buildControls e
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
        (peerAddress peer.port) with
    | .ok session => do
        let _ ← TransportLeanin.H2.Outbound.Session.close session
        finishRow label
          [s!"expected .error (.receiveFailed {reprStr expectedDetail}), observed .ok session"]
    | .error error =>
        if error == TransportLeanin.Error.receiveFailed expectedDetail then
          finishRow label []
        else
          finishRow label
            [s!"expected .error (.receiveFailed {reprStr expectedDetail}), observed .error {reprStr error}"]

def handshakeStopRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  runHandshakeRow lp e executable "outbound-handshake-stop-red" handshakeStopControls
    "the HTTP/2 server SETTINGS read was stopped"

def handshakeDeadlineRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  runHandshakeRow lp e executable "outbound-handshake-deadline-red" handshakeDeadlineControls
    "the HTTP/2 server SETTINGS read reached its deadline"

/-! ## Default handshake control row -/

def defaultHandshakeControlRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  let label := "outbound-default-handshake-control"
  withPeer executable label fun peer => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
    let token ← LeanIn.Task.Cancel.new
    let stop : LeanIn.Task.Task Unit := { cell := cell, token := token }
    let controls : Controls :=
      { hooks := hooks, clock := clock, stop := stop, readDeadline := none, deadlineAt := none }
    let config : Config := { clientKind := .pinned }
    let failures ← IO.mkRef (#[] : Array String)
    let record (detail : String) : IO Unit := failures.modify fun fs => fs.push detail
    match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        record s!"expected Outbound.connect .ok session, observed .error {reprStr error}"
        finishRow label (← failures.get).toList
    | .ok session => do
        let handle? ←
          match ← TransportLeanin.H2.Outbound.Session.openStream session
              (streamRequest peer.port "/") with
          | .error failure => do
              record s!"expected Session.openStream .ok handle, observed .error {reprStr failure}"
              pure (none : Option TransportLeanin.H2.Outbound.StreamHandle)
          | .ok handle => pure (some handle)
        match handle? with
        | none => pure ()
        | some handle => do
            let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
            match outcome with
            | .error failure =>
                record s!"expected stream handle .ok response with version major 2, status 200 and body \"ok\", observed .error {reprStr failure}"
            | .ok response => do
                if response.version.major != 2 then
                  record s!"expected response version major 2, observed {response.version.major}"
                if response.status.code != 200 then
                  record s!"expected response status 200, observed {response.status.code}"
                if response.body != "ok".toUTF8 then
                  record s!"expected response body \"ok\", observed {describeBytes response.body}"
        let note ← TransportLeanin.H2.Outbound.Session.close session
        match note with
        | none => pure ()
        | some error => record s!"expected Session.close none, observed some {reprStr error}"
        let (lines, code) ← peer.finish
        if !lines.any (fun line => line == "REQ") then
          record s!"expected peer stdout to contain REQ, observed {reprStr lines}"
        if code != 0 then
          record s!"expected peer exit 0, observed {code}"
        finishRow label (← failures.get).toList

/-! ## Session read rows -/

def sessionStopRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  let label := "outbound-session-stop-red"
  let expectedDetail := "the HTTP/2 connection read was stopped"
  withPeer executable label fun peer => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
    let token ← LeanIn.Task.Cancel.new
    let stop : LeanIn.Task.Task Unit := { cell := cell, token := token }
    let controls : Controls :=
      { hooks := hooks, clock := clock, stop := stop, readDeadline := none, deadlineAt := none }
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
        (peerAddress peer.port) with
    | .error error =>
        finishRow label
          [s!"expected Outbound.connect .ok session, observed .error {reprStr error}"]
    | .ok session => do
        let failures ← IO.mkRef (#[] : Array String)
        let record (detail : String) : IO Unit := failures.modify fun fs => fs.push detail
        let handle? ←
          match ← TransportLeanin.H2.Outbound.Session.openStream session
              (streamRequest peer.port "/") with
          | .error failure => do
              record s!"expected Session.openStream .ok handle, observed .error {reprStr failure}"
              pure (none : Option TransportLeanin.H2.Outbound.StreamHandle)
          | .ok handle => pure (some handle)
        LeanIn.Task.Cancel.cancel token
        match handle? with
        | none => pure ()
        | some handle => do
            let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
            for detail in streamFailureFailures expectedDetail outcome do
              record detail
        let note ← TransportLeanin.H2.Outbound.Session.close session
        for detail in closeNoteFailures expectedDetail note do
          record detail
        finishRow label (← failures.get).toList

def sessionDeadlineRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  let label := "outbound-session-deadline-red"
  let expectedDetail := "the HTTP/2 connection read reached its deadline"
  let deadlineNanos : Nat := 5_000_000_000
  withPeer executable label fun peer => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
    let token ← LeanIn.Task.Cancel.new
    let stop : LeanIn.Task.Task Unit := { cell := cell, token := token }
    let controls : Controls :=
      { hooks := hooks, clock := clock, stop := stop, readDeadline := none,
        deadlineAt := some deadlineNanos }
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
        (peerAddress peer.port) with
    | .error error =>
        finishRow label
          [s!"expected Outbound.connect .ok session, observed .error {reprStr error}"]
    | .ok session => do
        let failures ← IO.mkRef (#[] : Array String)
        let record (detail : String) : IO Unit := failures.modify fun fs => fs.push detail
        let marker ← IO.mkRef (false : Bool)
        LeanIn.Runtime.HarnessClock.schedule hc deadlineNanos (marker.set true)
        let mut resolved ← marker.get
        while !resolved do
          let _ ← LeanIn.Runtime.HarnessClock.advance hc
          resolved ← marker.get
        let now ← LeanIn.Runtime.HarnessClock.now hc
        if now < deadlineNanos then
          record s!"expected the harness clock to reach {deadlineNanos}, observed {now}"
        let handle? ←
          match ← TransportLeanin.H2.Outbound.Session.openStream session
              (streamRequest peer.port "/") with
          | .error failure => do
              record s!"expected Session.openStream .ok handle, observed .error {reprStr failure}"
              pure (none : Option TransportLeanin.H2.Outbound.StreamHandle)
          | .ok handle => pure (some handle)
        match handle? with
        | none => pure ()
        | some handle => do
            let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
            for detail in streamFailureFailures expectedDetail outcome do
              record detail
        let note ← TransportLeanin.H2.Outbound.Session.close session
        for detail in closeNoteFailures expectedDetail note do
          record detail
        finishRow label (← failures.get).toList

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback outbound-pinned-recv-peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback outbound-pinned-recv-peer executable is missing at {executable}"
        pure 1
      else do
        let runRow (row : LeanIn.Runtime.Io.CarrierLoop → CheckExecutor → String → IO Bool) :
            IO Bool := do
          let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
          LeanIn.Runtime.withCarrierLoop fun lp => row lp e executable
        let controlOk ← runRow defaultHandshakeControlRow
        let handshakeStopOk ← runRow handshakeStopRow
        let handshakeDeadlineOk ← runRow handshakeDeadlineRow
        let sessionStopOk ← runRow sessionStopRow
        let sessionDeadlineOk ← runRow sessionDeadlineRow
        let ok := controlOk && handshakeStopOk && handshakeDeadlineOk
          && sessionStopOk && sessionDeadlineOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-outbound-pinned-recv-contract: all five rows passed"
        else
          "FAIL transport-leanin-outbound-pinned-recv-contract: one or more rows failed")
        pure (if ok then 0 else 1)

end TransportLeaninOutboundPinnedRecvContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninOutboundPinnedRecvContract.run args

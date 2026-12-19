/-
  Behavior contract for outbound HTTP/2 session wake and close delivery while an owner waits.

  Actor: public callers of one `TransportLeanin.H2.Outbound` session inside
  `LeanIn.Runtime.withCarrierLoop`. In the first row, the carrier-loop owning thread calls
  `Outbound.connect`, `Session.openStream` for stream 0, and `StreamHandle.await` on stream 0,
  while one dedicated non-owner OS thread reads the peer's `REQ 0` line, calls
  `Session.openStream` for stream 1, calls `StreamHandle.await` on handle 1, and calls
  `Session.close`. That thread publishes its recorded outcomes through check-owned `IO.Ref` cells
  and the owner reads them after joining the thread. In the second row, the carrier-loop owning
  thread opens stream 0 and stream 1, awaits the helper handle 1, closes the session, and awaits
  the withheld handle 0; no non-owner thread is used.

  Boundary: only the public `TransportLeanin.H2.Outbound` entries (`Outbound.connect`,
  `Session.openStream`, `Session.close`, `StreamHandle.await`) beside the check-owned loopback h2c
  peer `check/contracts/OutboundMailboxPeer.c` (compiled outside the repository with `-pthread`,
  no TLS library). No private session, dispatcher, queue, wake, cell or lane state is named or
  reached.

  Rows (each runs with a fresh peer process, executor, carrier loop and session; each prints
  `PASS <id>` or `FAIL <id>: detail`, and the process exits 0 only when both rows pass):

  * `outbound-lane-wake-while-read-parked`: against a peer withholding ordinal 0, `connect`
    returns `.ok session`. A dedicated non-owner OS thread reads one stdout line from the peer,
    expecting exactly `REQ 0`. The owner opens stream 0 for `/wake/0` and awaits it, driving the
    session while stream 0 stays live with its response withheld. Once `REQ 0` is observed, the
    non-owner thread opens stream 1 for `/wake/1`, expecting `.ok handle`; when the open succeeds
    it awaits handle 1 and expects a parsed response with status 200, version major 2 and body
    byte-equal to `"1"` (`0x31`), stream 1's own response. It then calls `Session.close`, expecting
    `none`, while the owner's await of stream 0 returns exactly
    `.error (.connectionLost "the outbound HTTP/2 session was closed before the stream
    completed")`. After joining the thread, the peer's stdout lines are exactly `["REQ 0",
    "REQ 1"]` in order with no `RST` or other lines, and the peer exits 0.
  * `outbound-lane-close-wakes-parked-owner`: against a peer withholding ordinal 0, `connect`
    returns `.ok session`. The owner opens `/close/0` and `/close/1` before the session is driven,
    then awaits the helper handle 1 and expects status 200, version major 2 and body `"1"`. The
    lane has stream 0 live and withheld when `Session.close` is called on the owner thread; close
    returns `none`, and awaiting stream 0 then returns exactly
    `.error (.connectionLost "the outbound HTTP/2 session was closed before the stream
    completed")`. The peer's stdout lines are exactly `["REQ 0", "REQ 1"]` in order with no `RST`
    or other lines, and the peer exits 0.

  Each row runs on the carrier loop's owning thread with an executor that starts no background
  carriers, so the session is driven only by the owner's `StreamHandle.await` and `Session.close`
  calls; the observation order follows the check's call order without sleeping or reading a live
  clock, and only the outer process timeout bounds the run. The check executable receives the
  compiled loopback peer as its first argument or through `TRANSPORT_LEANIN_PEER`, and refuses
  with a named setup failure when neither is set. From the repository root (the artifact directory
  and compiled peer live outside the repository and are removed on exit; the peer needs no TLS
  library, only `-pthread`):

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build TransportLeanin &&
      artifacts=$(mktemp -d /tmp/transport-leanin-lane-handoff.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundMailboxPeer.c &&
      timeout --kill-after=1s 60s lake env lean \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_common.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_mpsc.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
        --run check/H2OutboundLaneHandoffContract.lean "$artifacts/peer"'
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

namespace TransportLeaninOutboundLaneHandoffContract

abbrev OutFailure := TransportLeanin.H2.Outbound.StreamFailure
abbrev OutHandle := TransportLeanin.H2.Outbound.StreamHandle
abbrev OutSession := TransportLeanin.H2.Outbound.Session

def closedDetail : String :=
  "the outbound HTTP/2 session is closed"

def closedBeforeCompleteDetail : String :=
  "the outbound HTTP/2 session was closed before the stream completed"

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
  /-- The peer's stdout pipe, read one byte at a time when a row observes a single line. -/
  stdout : IO.FS.Handle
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

/-- Start the loopback peer in `serve` mode with the withhold argument and read the `PORT <n>`
line it prints after binding an ephemeral port on `127.0.0.1`. Any other readiness line, or a port
outside 1..65535, is a named setup failure. The peer is reaped on failure. -/
def startPeer (executable withhold : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #["serve", withhold]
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
          pure { port := port, stdout := child.stdout, finish := finish, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback h2c peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, returning the collected failure
detail lines. A failed scenario still reaps its peer. -/
def withPeerFailures (executable withhold label : String)
    (body : Peer → IO (Array String)) : IO (Array String) := do
  let startResult : Except IO.Error Peer ←
    try
      pure (.ok (← startPeer executable withhold))
    catch error => pure (.error error)
  match startResult with
  | .error error =>
      pure #[s!"{label}: starting the loopback h2c peer failed: {error}"]
  | .ok peer => do
      let failures ←
        try
          body peer
        catch error =>
          pure #[s!"{label}: the scenario threw: {error}"]
      peer.stop
      pure failures

/-! ## Shared request, outcome, and loop helpers -/

def withFreshLoop {α : Type}
    (action : LeanIn.Runtime.Io.CarrierLoop → CheckExecutor → IO α) : IO α := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  LeanIn.Runtime.withCarrierLoop fun lp => action lp e

def freshControls (executor : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  Controls.withoutStop hooks clock

def streamRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def peerAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

/-- Assert one awaited outcome is status 200, version major 2 and a body byte-equal to
`expectedBody`. -/
def checkResponse (label : String) (record : String → IO Unit) (expectedBody : ByteArray)
    (outcome : Except OutFailure Response) : IO Bool := do
  match outcome with
  | .error failure => do
      record s!"{label}: expected status 200, version major 2, body {describeBytes expectedBody}, observed .error {reprStr failure}"
      pure false
  | .ok response => do
      let versionOk := response.version.major == 2
      let statusOk := response.status.code == 200
      let bodyOk := response.body == expectedBody
      if !versionOk then
        record s!"{label}: expected version major 2, observed {response.version.major}"
      if !statusOk then
        record s!"{label}: expected status 200, observed {response.status.code}"
      if !bodyOk then
        record s!"{label}: expected body {describeBytes expectedBody}, observed {describeBytes response.body}"
      pure (versionOk && statusOk && bodyOk)

/-- Assert an awaited outcome is exactly `.error expected`. -/
def checkAwaitFailure (label : String) (record : String → IO Unit) (expected : OutFailure)
    (outcome : Except OutFailure Response) : IO Bool := do
  match outcome with
  | .error failure =>
      if failure == expected then
        pure true
      else do
        record s!"{label}: expected .error {reprStr expected}, observed .error {reprStr failure}"
        pure false
  | .ok response => do
      record s!"{label}: expected .error {reprStr expected}, observed {describeResponse response}"
      pure false

/-- Assert the peer printed exactly the expected `REQ` lines in order, no `RST` lines and no other
lines, and that the peer exited 0. -/
def checkPeerOutput (record : String → IO Unit) (expectedReq : List String)
    (lines : List String) (code : UInt32) : IO Unit := do
  let reqLines := lines.filter fun line => line.startsWith "REQ "
  let rstLines := lines.filter fun line => line.startsWith "RST "
  let otherLines := lines.filter fun line =>
    !(line.startsWith "REQ ") && !(line.startsWith "RST ")
  if reqLines != expectedReq then
    record s!"peer-stdout: expected peer REQ lines {reprStr expectedReq}, observed {reprStr reqLines}"
  if !rstLines.isEmpty then
    record s!"peer-stdout: expected no peer RST lines, observed {reprStr rstLines}"
  if !otherLines.isEmpty then
    record s!"peer-stdout: expected no other peer stdout lines, observed {reprStr otherLines}"
  if code != 0 then
    record s!"peer-exit: expected peer exit 0, observed {code}"

/-! ## Row 1: cross-thread open while the owner awaits a withheld stream -/

inductive OpenResult where
  | opened
  | refused (failure : OutFailure)
  | threw (detail : String)
  | skipped

inductive ResponseResult where
  | received (outcome : Except OutFailure Response)
  | threw (detail : String)
  | skipped

inductive CloseResult where
  | closed (note : Option Error)
  | threw (detail : String)

structure Row1Report where
  /-- The trimmed first stdout line the non-owner thread read, or empty on a read failure. -/
  firstLine : String
  firstLineError : Option String := none
  openResult : OpenResult := .skipped
  responseResult : ResponseResult := .skipped
  closeResult : CloseResult := .threw "the non-owner cleanup close was not attempted"

inductive OpenAttempt where
  | opened (handle : OutHandle)
  | refused (failure : OutFailure)
  | threw (detail : String)

/-- Read the peer's first stdout line on the non-owner thread and keep any read failure. -/
private def readFirstLine (peer : Peer) : IO (String × Option String) := do
  try
    let line ← readLineFrom peer.stdout 256
    pure (line.trimAscii.toString, none)
  catch error =>
    pure ("", some (toString error))

/-- Open one bodyless GET on the non-owner thread and keep the typed outcome or thrown error. -/
private def attemptOpenStream1 (session : OutSession) (port : Nat) : IO OpenAttempt := do
  try
    match ← TransportLeanin.H2.Outbound.Session.openStream session
        (streamRequest port "/wake/1") with
    | .error failure => pure (.refused failure)
    | .ok handle => pure (.opened handle)
  catch error =>
    pure (.threw (toString error))

/-- Await one handle on the non-owner thread and keep the typed outcome or thrown error. -/
private def attemptAwait (handle : OutHandle) : IO ResponseResult := do
  try
    let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
    pure (.received outcome)
  catch error =>
    pure (.threw (toString error))

/-- Close the session on the non-owner thread and keep the note or thrown error. -/
private def attemptClose (session : OutSession) : IO CloseResult := do
  try
    let note ← TransportLeanin.H2.Outbound.Session.close session
    pure (.closed note)
  catch error =>
    pure (.threw (toString error))

/-- Record the non-owner thread's observations under the row's assertion labels. -/
def recordRow1Report (record : String → IO Unit) (report : Row1Report) : IO Unit := do
  match report.firstLineError with
  | some detail => record s!"peer-stdout: reading peer stdout failed: {detail}"
  | none => pure ()
  match report.openResult with
  | .opened => pure ()
  | .refused failure =>
      record s!"stream1-open: expected .ok handle, observed .error {reprStr failure}"
  | .threw detail =>
      record s!"stream1-open: the non-owner open threw: {detail}"
  | .skipped => pure ()
  match report.openResult, report.responseResult with
  | .opened, .received outcome => do
      let _ ← checkResponse "stream1-response" record "1".toUTF8 outcome
      pure ()
  | .opened, .threw detail =>
      record s!"stream1-response: the non-owner await threw: {detail}"
  | .opened, .skipped =>
      record "stream1-response: the non-owner await did not run"
  | _, _ => pure ()
  match report.closeResult with
  | .closed none => pure ()
  | .closed (some error) =>
      record s!"close-note: expected none, observed some {reprStr error}"
  | .threw detail =>
      record s!"close-note: the non-owner close threw: {detail}"

def wakeWhileReadParkedRow (executable : String) : IO Bool := do
  let label := "outbound-lane-wake-while-read-parked"
  let failures ← withPeerFailures executable "0" label fun peer =>
    withFreshLoop fun lp e => do
      let failures ← IO.mkRef (#[] : Array String)
      let record : String → IO Unit :=
        fun detail => failures.modify fun items => items.push detail
      let controls ← freshControls e
      let config : Config := { clientKind := .pinned }
      match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
          (peerAddress peer.port) with
      | .error error => do
          record s!"connect: expected .ok session, observed .error {reprStr error}"
          pure (← failures.get)
      | .ok session => do
          let report ← IO.mkRef (none : Option Row1Report)
          let worker : IO Unit := do
            let (first, firstError) ← readFirstLine peer
            let mut openResult : OpenResult := .skipped
            let mut responseResult : ResponseResult := .skipped
            if firstError.isNone then do
              match ← attemptOpenStream1 session peer.port with
              | .opened handle1 => do
                  openResult := .opened
                  let response ← attemptAwait handle1
                  responseResult := response
              | .refused failure => do
                  openResult := .refused failure
              | .threw detail => do
                  openResult := .threw detail
            let closeResult ← attemptClose session
            report.set (some {
              firstLine := first
              firstLineError := firstError
              openResult := openResult
              responseResult := responseResult
              closeResult := closeResult })
          let thread ← IO.asTask worker _root_.Task.Priority.dedicated
          match ← TransportLeanin.H2.Outbound.Session.openStream session
              (streamRequest peer.port "/wake/0") with
          | .error failure => do
              record s!"stream0-open: expected .ok handle, observed .error {reprStr failure}"
              let _ ← TransportLeanin.H2.Outbound.Session.close session
              let _ ← IO.wait thread
              pure (← failures.get)
          | .ok handle0 => do
              let outcome0 ← TransportLeanin.H2.Outbound.StreamHandle.await handle0
              let firstLine ←
                match ← IO.wait thread with
                | .error error => do
                    record s!"worker: the non-owner thread threw: {error}"
                    pure ""
                | .ok () => do
                    match ← report.get with
                    | none => do
                        record "worker: the non-owner thread published no result"
                        pure ""
                    | some report => do
                        recordRow1Report record report
                        pure report.firstLine
              let _ ← checkAwaitFailure "stream0-failure" record
                (TransportLeanin.H2.Outbound.StreamFailure.connectionLost
                  closedBeforeCompleteDetail)
                outcome0
              let (remaining, code) ← peer.finish
              let lines := (if firstLine.isEmpty then [] else [firstLine]) ++ remaining
              checkPeerOutput record ["REQ 0", "REQ 1"] lines code
              pure (← failures.get)
  finishRow label failures.toList

/-! ## Row 2: owner close wakes the parked owner with a live withheld stream -/

def closeWakesParkedOwnerRow (executable : String) : IO Bool := do
  let label := "outbound-lane-close-wakes-parked-owner"
  let failures ← withPeerFailures executable "0" label fun peer =>
    withFreshLoop fun lp e => do
      let failures ← IO.mkRef (#[] : Array String)
      let record : String → IO Unit :=
        fun detail => failures.modify fun items => items.push detail
      let controls ← freshControls e
      let config : Config := { clientKind := .pinned }
      match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
          (peerAddress peer.port) with
      | .error error => do
          record s!"connect: expected .ok session, observed .error {reprStr error}"
          pure (← failures.get)
      | .ok session => do
          match ← TransportLeanin.H2.Outbound.Session.openStream session
              (streamRequest peer.port "/close/0") with
          | .error failure => do
              record s!"stream0-open: expected .ok handle, observed .error {reprStr failure}"
              let _ ← TransportLeanin.H2.Outbound.Session.close session
              pure (← failures.get)
          | .ok handle0 => do
              match ← TransportLeanin.H2.Outbound.Session.openStream session
                  (streamRequest peer.port "/close/1") with
              | .error failure => do
                  record s!"stream1-open: expected .ok handle, observed .error {reprStr failure}"
                  let _ ← TransportLeanin.H2.Outbound.Session.close session
                  let _ ← TransportLeanin.H2.Outbound.StreamHandle.await handle0
                  pure (← failures.get)
              | .ok handle1 => do
                  let response1 ← TransportLeanin.H2.Outbound.StreamHandle.await handle1
                  let _ ← checkResponse "stream1-response" record "1".toUTF8 response1
                  let note ← TransportLeanin.H2.Outbound.Session.close session
                  match note with
                  | none => pure ()
                  | some error =>
                      record s!"close-note: expected none, observed some {reprStr error}"
                  let response0 ← TransportLeanin.H2.Outbound.StreamHandle.await handle0
                  let _ ← checkAwaitFailure "stream0-failure" record
                    (TransportLeanin.H2.Outbound.StreamFailure.connectionLost
                      closedBeforeCompleteDetail)
                    response0
                  let (lines, code) ← peer.finish
                  checkPeerOutput record ["REQ 0", "REQ 1"] lines code
                  pure (← failures.get)
  finishRow label failures.toList

/-! ## Main -/

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback outbound-mailbox-peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback outbound-mailbox-peer executable is missing at {executable}"
        pure 1
      else do
        let wakeOk ← wakeWhileReadParkedRow executable
        let closeOk ← closeWakesParkedOwnerRow executable
        let ok := wakeOk && closeOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-h2-outbound-lane-handoff-contract: all two rows passed"
        else
          "FAIL transport-leanin-h2-outbound-lane-handoff-contract: one or more rows failed")
        pure (if ok then 0 else 1)

end TransportLeaninOutboundLaneHandoffContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninOutboundLaneHandoffContract.run args

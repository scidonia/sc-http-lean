/-
  Behavior contract for the outbound HTTP/2 dispatcher's bounded command mailbox.

  Actor: one Lean caller of `TransportLeanin.H2.Outbound` per row on the carrier loop's owning
  thread inside `Runtime.withCarrierLoop`, using only the public `Outbound.connect`,
  `Session.openStream`, `openSubscription`, `Session.close`, `StreamHandle.await`/`cancel`/
  `deadline` and `SubscriptionHandle.await`/`complete` entries. In the wake-cycle row a dedicated
  non-owner OS thread performs the cross-thread `Session.openStream` offers and publishes each
  open outcome through an `IO.Promise`; the owner thread drives the lane only through
  `StreamHandle.await` and `Session.close`.

  Boundary: the public outbound session surface beside the check-owned loopback h2c peer
  `check/contracts/OutboundMailboxPeer.c` (compiled outside the repository with `-pthread`, no TLS
  library) and the caller's own `Http.BodySource` open and pull observations. No private
  dispatcher mailbox, queue or wake state is named or reached.

  Rows (each runs with a fresh peer process, executor, carrier loop and session; each prints
  `PASS <id>` or `FAIL <id>: detail`, and the process exits 0 only when all four rows pass):

  * `outbound-mailbox-capacity-full-fifo`: with the peer withholding ordinal 65, `connect`
    returns `.ok session`, 64 bodyless GETs open before the lane is driven, the 65th open returns
    exactly `.error (.refused "the outbound HTTP/2 dispatcher command mailbox is full")`, and
    `StreamHandle.cancel` on handle 0 while full returns that same refusal without disturbing
    handle 0. Awaiting handles 0..63 yields status 200, version major 2 and body byte-equal to each
    handle's own decimal ordinal (FIFO across open order, wire arrival and response); a later open
    is then accepted and yields body `64`. Opening `/sig` and `/keep`, cancelling `/sig` before
    any await, and awaiting both yields `.error .cancelled` for `/sig` and status 200/version
    major 2/body `66` for `/keep`; the peer printed exactly `REQ 0`..`REQ 66` in order and one
    `RST 65 8`. `Session.close` returns `none` and the peer exits 0.
  * `outbound-mailbox-wake-cycles-cross-thread`: four cycles each have a dedicated non-owner OS
    thread call `Session.openStream` for a bodyless GET while the owner thread waits on the
    outcome promise without driving the lane; each open returns `.ok handle`, then the owner's
    `StreamHandle.await` drives the parked lane and yields status 200, version major 2 and body
    byte-equal to that cycle's decimal ordinal. The peer printed exactly `REQ 0`..`REQ 3` in
    order, `Session.close` returns `none`, and the peer exits 0.
  * `outbound-mailbox-body-offer-waiting`: a check-owned `Http.BodySource` carries three
    1,024-octet pieces (`0x10`, `0x20`, `0x30` repeated; declared length 3,072), counts its
    `openReader`/`next` calls, parks its first `next` on a one-shot gate, and signals when
    `openReader` is entered, when that first `next` is entered, and when the first piece is
    handed back. Phase A opens the streamed POST and fills the remaining 63 slots, drives the 63
    fills to status 200/body `1`..`63`, observes the worker parked in its first pull, fills the
    mailbox with 64 further opens, releases the first pull, and observes no further pull and a
    non-blocking probe refused with the exact full-mailbox failure while the body offer waits.
    Draining the 64 opens delivers bodies `64`..`127`, and awaiting the streamed stream delivers
    the peer's echo of the joined three pieces with exactly one `openReader` call and four `next`
    observations; the peer printed exactly `REQ 0`..`REQ 127`, no `RST`, and exits 0 after close.
    Phase B repeats the setup, closes the session while the body offer waits (a second close is
    idempotent and also `none`), and observes the streamed handle fail with
    `.error (.connectionLost "the outbound HTTP/2 session was closed before the stream
    completed")`, no further pull, exactly `REQ 0`..`REQ 63` with no `RST` and no wire for the 64
    queued opens, and peer exit 0.
  * `outbound-mailbox-close-closed-refusal-idempotent`: two bodyless streams and a bodyless
    subscription open before the lane is driven; the first and second `Session.close` both return
    `none`; opening a bodyless stream after close returns exactly `.error (.connectionLost "the
    outbound HTTP/2 session is closed")`; opening a `bodySource` request after close returns that
    same failure and records zero `openReader` and zero `next` calls; `StreamHandle.cancel` on the
    first handle and `StreamHandle.deadline` on the second after close each return that same
    failure; `SubscriptionHandle.complete` on the subscription returns `.ok ()`; awaiting the two
    stream handles and the subscription handle returns exactly
    `.error (.connectionLost "the outbound HTTP/2 session was closed before the stream
    completed")` for each; the peer printed no `REQ` and no `RST` line and exits 0.

  Each row runs on the carrier loop's owning thread with an executor that starts no background
  carriers, so the lane is driven only by the owner's `StreamHandle.await` and `Session.close`
  calls and the observation order follows the check's call order without sleeping or waiting on
  peer timing. The check executable receives the compiled loopback peer as its first argument or
  through `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set.
  From the repository root (the artifact directory and compiled peer live outside the repository
  and are removed on exit; the peer needs no TLS library, only `-pthread`):

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build TransportLeanin &&
      artifacts=$(mktemp -d /tmp/transport-leanin-mailbox.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundMailboxPeer.c &&
      timeout --kill-after=1s 60s lake env lean \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_common.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/liblane_handoff_mpsc.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
        --run check/contracts/OutboundMailboxContract.lean "$artifacts/peer"'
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

namespace TransportLeaninOutboundMailboxContract

abbrev OutFailure := TransportLeanin.H2.Outbound.StreamFailure
abbrev OutHandle := TransportLeanin.H2.Outbound.StreamHandle
abbrev OutSession := TransportLeanin.H2.Outbound.Session
abbrev OutSubscriptionHandle := TransportLeanin.H2.Outbound.SubscriptionHandle

def fullDetail : String :=
  "the outbound HTTP/2 dispatcher command mailbox is full"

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
          pure { port := port, finish := finish, stop := stop }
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

/-! ## Check-owned gates, events, and body source -/

/-- One positive-event flag waited on with a condvar predicate; no clock decides the wait. -/
structure Event where
  flag : Std.Mutex Bool
  cv : Std.Condvar

def Event.new : IO Event := do
  pure { flag := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

def Event.signal (event : Event) : IO Unit :=
  event.flag.atomically do
    set true
    event.cv.notifyAll

def Event.wait (event : Event) : IO Unit :=
  event.flag.atomicallyOnce event.cv
    (pred := do pure (← get))
    (k := pure ())

/-- One repeated octet over `size` bytes. -/
def octetPiece (octet : UInt8) (size : Nat) : ByteArray :=
  ByteArray.mk (Array.range size |>.map fun _ => octet)

/-- A caller-owned body source over fixed pieces. It counts `openReader` and `next` calls, signals
when `openReader` is entered, parks its first `next` on `releaseFirst` after signaling
`nextEntered`, and signals `pieceReturned` when it hands the first piece back. -/
structure GatedBodySource where
  source : BodySource
  openReaderCount : IO.Ref Nat
  nextCount : IO.Ref Nat
  openReaderEntered : Event
  nextEntered : Event
  pieceReturned : Event
  releaseFirst : Event

def GatedBodySource.new (pieces : Array ByteArray) : IO GatedBodySource := do
  let openReaderCount ← IO.mkRef (0 : Nat)
  let nextCount ← IO.mkRef (0 : Nat)
  let openReaderEntered ← Event.new
  let nextEntered ← Event.new
  let pieceReturned ← Event.new
  let releaseFirst ← Event.new
  let declaredLength : Nat :=
    pieces.foldl (fun total bytes => total + bytes.size) 0
  let source : BodySource :=
    { length := some declaredLength
      openReader := do
        openReaderCount.modify (· + 1)
        openReaderEntered.signal
        let cursor ← IO.mkRef (0 : Nat)
        pure {
          next := do
            nextCount.modify (· + 1)
            let index ← cursor.get
            cursor.set (index + 1)
            match pieces[index]? with
            | some bytes =>
                if index == 0 then do
                  nextEntered.signal
                  releaseFirst.wait
                  pieceReturned.signal
                  pure (.piece bytes)
                else
                  pure (.piece bytes)
            | none => pure .end } }
  pure { source, openReaderCount, nextCount, openReaderEntered, nextEntered,
         pieceReturned, releaseFirst }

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

def bodyRequest (port : Nat) (path : String) (source : BodySource) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path }
    bodySource := some source }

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

/-- Assert any public call outcome is exactly `.error expected`. -/
def checkFailure {α : Type} (label : String) (record : String → IO Unit)
    (expected : OutFailure) (okDescription : String)
    (outcome : Except OutFailure α) : IO Bool := do
  match outcome with
  | .error failure =>
      if failure == expected then
        pure true
      else do
        record s!"{label}: expected .error {reprStr expected}, observed .error {reprStr failure}"
        pure false
  | .ok _ => do
      record s!"{label}: expected .error {reprStr expected}, observed .ok {okDescription}"
      pure false

/-- Open `count` bodyless GETs named `pathPrefix{i}` without driving the lane, returning all handles
only when each open is `.ok`. -/
def openBodylessMany (session : OutSession) (port : Nat) (pathPrefix : String) (count : Nat)
    (record : String → IO Unit) (step : String) : IO (Option (Array OutHandle)) := do
  let mut handles : Array OutHandle := #[]
  let mut ok := true
  for i in List.range count do
    if ok then
      match ← TransportLeanin.H2.Outbound.Session.openStream session
          (streamRequest port s!"{pathPrefix}{i}") with
      | .ok handle => handles := handles.push handle
      | .error failure => do
          record s!"{step}: Session.openStream {pathPrefix}{i}: expected .ok handle, observed .error {reprStr failure}"
          ok := false
  pure (if ok then some handles else none)

/-- Await each handle in order and assert its response body equals the decimal wire ordinal
`startOrdinal + i`. -/
def awaitExpectedResponses (handles : Array OutHandle) (startOrdinal : Nat)
    (tag : String) (record : String → IO Unit) : IO Bool := do
  let mut ok := true
  for i in List.range handles.size do
    if ok then
      match handles[i]? with
      | none => do
          record s!"{tag}: missing handle at index {i}"
          ok := false
      | some handle => do
          let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handle
          let responseOk ← checkResponse
            s!"{tag}: handle {i} (wire ordinal {startOrdinal + i})"
            record (toString (startOrdinal + i)).toUTF8 outcome
          ok := responseOk
  pure ok

def requestLines (count : Nat) : List String :=
  (List.range count).map fun i => "REQ " ++ toString i

/-- Assert the peer's stdout holds exactly the expected `REQ` and `RST` lines (in the expected
order within each kind, with no other lines) and that the peer exited 0. -/
def checkPeerStdout (label : String) (record : String → IO Unit)
    (expectedReq : List String) (expectedRst : List String)
    (lines : List String) (code : UInt32) : IO Unit := do
  let reqLines := lines.filter fun line => line.startsWith "REQ "
  let rstLines := lines.filter fun line => line.startsWith "RST "
  if reqLines != expectedReq then
    record s!"{label}: expected peer REQ lines {reprStr expectedReq}, observed {reprStr reqLines}"
  if rstLines != expectedRst then
    record s!"{label}: expected peer RST lines {reprStr expectedRst}, observed {reprStr rstLines}"
  if lines.length != expectedReq.length + expectedRst.length then
    record s!"{label}: expected exactly {expectedReq.length + expectedRst.length} peer stdout lines, observed {reprStr lines}"
  if code != 0 then
    record s!"{label}: expected peer exit 0, observed {code}"

/-! ## Row 1: capacity-64 full refusal and FIFO command processing -/

def capacityFullFifoRow (executable : String) : IO Bool := do
  let label := "outbound-mailbox-capacity-full-fifo"
  let failures ← withPeerFailures executable "65" label fun peer =>
    withFreshLoop fun lp e => do
      let failures ← IO.mkRef (#[] : Array String)
      let record : String → IO Unit :=
        fun detail => failures.modify fun items => items.push detail
      let controls ← freshControls e
      let config : Config := { clientKind := .pinned }
      match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
          (peerAddress peer.port) with
      | .error error => do
          record s!"step 1: Outbound.connect expected .ok session, observed .error {reprStr error}"
          pure (← failures.get)
      | .ok session => do
          match ← openBodylessMany session peer.port "/fifo/" 64 record "step 1" with
          | none => do
              let _ ← TransportLeanin.H2.Outbound.Session.close session
              pure (← failures.get)
          | some handles => do
              let step2Ok ←
                match ← TransportLeanin.H2.Outbound.Session.openStream session
                    (streamRequest peer.port "/fifo/64") with
                | .ok _ => do
                    record s!"step 2: the 65th Session.openStream: expected .error (.refused {reprStr fullDetail}), observed .ok handle"
                    pure false
                | .error failure =>
                    if failure == TransportLeanin.H2.Outbound.StreamFailure.refused fullDetail then
                      pure true
                    else do
                      record s!"step 2: the 65th Session.openStream: expected .error (.refused {reprStr fullDetail}), observed .error {reprStr failure}"
                      pure false
              if !step2Ok then do
                let _ ← TransportLeanin.H2.Outbound.Session.close session
                pure (← failures.get)
              else do
                let step3Ok ←
                  match handles[0]? with
                  | none => do
                      record "step 3: handle 0 is missing"
                      pure false
                  | some handle0 =>
                      match ← TransportLeanin.H2.Outbound.StreamHandle.cancel handle0 with
                      | .ok () => do
                          record s!"step 3: StreamHandle.cancel on handle 0 while full: expected .error (.refused {reprStr fullDetail}), observed .ok ()"
                          pure false
                      | .error failure =>
                          if failure == TransportLeanin.H2.Outbound.StreamFailure.refused fullDetail then
                            pure true
                          else do
                            record s!"step 3: StreamHandle.cancel on handle 0 while full: expected .error (.refused {reprStr fullDetail}), observed .error {reprStr failure}"
                            pure false
                if !step3Ok then do
                  let _ ← TransportLeanin.H2.Outbound.Session.close session
                  pure (← failures.get)
                else do
                  let step4Ok ← awaitExpectedResponses handles 0 "step 4" record
                  if !step4Ok then do
                    let _ ← TransportLeanin.H2.Outbound.Session.close session
                    pure (← failures.get)
                  else do
                    let step5Handle? ←
                      match ← TransportLeanin.H2.Outbound.Session.openStream session
                          (streamRequest peer.port "/fifo/64") with
                      | .ok handle => pure (some handle)
                      | .error failure => do
                          record s!"step 5: Session.openStream /fifo/64 after drain: expected .ok handle, observed .error {reprStr failure}"
                          pure none
                    match step5Handle? with
                    | none => do
                        let _ ← TransportLeanin.H2.Outbound.Session.close session
                        pure (← failures.get)
                    | some handle => do
                        let step5Ok ← checkResponse "step 5: handle /fifo/64" record "64".toUTF8
                          (← TransportLeanin.H2.Outbound.StreamHandle.await handle)
                        if !step5Ok then do
                          let _ ← TransportLeanin.H2.Outbound.Session.close session
                          pure (← failures.get)
                        else do
                          let sigOpen ← TransportLeanin.H2.Outbound.Session.openStream session
                            (streamRequest peer.port "/sig")
                          let keepOpen ← TransportLeanin.H2.Outbound.Session.openStream session
                            (streamRequest peer.port "/keep")
                          match sigOpen, keepOpen with
                          | .ok sigHandle, .ok keepHandle => do
                              let cancelOk ←
                                match ← TransportLeanin.H2.Outbound.StreamHandle.cancel
                                    sigHandle with
                                | .ok () => pure true
                                | .error failure => do
                                    record s!"step 6: StreamHandle.cancel /sig: expected .ok (), observed .error {reprStr failure}"
                                    pure false
                              if !cancelOk then do
                                let _ ← TransportLeanin.H2.Outbound.Session.close session
                                pure (← failures.get)
                              else do
                                let sigOk ← checkAwaitFailure "step 6: /sig handle" record
                                  TransportLeanin.H2.Outbound.StreamFailure.cancelled
                                  (← TransportLeanin.H2.Outbound.StreamHandle.await sigHandle)
                                let keepOk ← checkResponse "step 6: /keep handle" record
                                  "66".toUTF8
                                  (← TransportLeanin.H2.Outbound.StreamHandle.await keepHandle)
                                if !(sigOk && keepOk) then do
                                  let _ ← TransportLeanin.H2.Outbound.Session.close session
                                  pure (← failures.get)
                                else do
                                  let note ← TransportLeanin.H2.Outbound.Session.close session
                                  match note with
                                  | none => pure ()
                                  | some error =>
                                      record s!"step 7: Session.close expected none, observed some {reprStr error}"
                                  let (lines, code) ← peer.finish
                                  checkPeerStdout "step 8" record (requestLines 67)
                                    ["RST 65 8"] lines code
                                  pure (← failures.get)
                          | .ok _, .error failure => do
                              record s!"step 6: Session.openStream /keep: expected .ok handle, observed .error {reprStr failure}"
                              let _ ← TransportLeanin.H2.Outbound.Session.close session
                              pure (← failures.get)
                          | .error failure, _ => do
                              record s!"step 6: Session.openStream /sig: expected .ok handle, observed .error {reprStr failure}"
                              let _ ← TransportLeanin.H2.Outbound.Session.close session
                              pure (← failures.get)
  finishRow label failures.toList

/-! ## Row 2: wake cycles across repeated park/drain with cross-thread offers -/

private instance : Nonempty (Except OutFailure OutHandle) :=
  ⟨.error .cancelled⟩

def wakeCyclesCrossThreadRow (executable : String) : IO Bool := do
  let label := "outbound-mailbox-wake-cycles-cross-thread"
  let failures ← withPeerFailures executable "none" label fun peer =>
    withFreshLoop fun lp e => do
      let failures ← IO.mkRef (#[] : Array String)
      let record : String → IO Unit :=
        fun detail => failures.modify fun items => items.push detail
      let controls ← freshControls e
      let config : Config := { clientKind := .pinned }
      match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
          (peerAddress peer.port) with
      | .error error => do
          record s!"step 1: Outbound.connect expected .ok session, observed .error {reprStr error}"
          pure (← failures.get)
      | .ok session => do
          let mut ok := true
          for i in List.range 4 do
            if ok then do
              let completion ← (IO.Promise.new : IO (IO.Promise
                (Except OutFailure OutHandle)))
              let worker : IO Unit := do
                let outcome ← TransportLeanin.H2.Outbound.Session.openStream session
                  (streamRequest peer.port s!"/wake/{i}")
                completion.resolve outcome
              let thread ← IO.asTask worker _root_.Task.Priority.dedicated
              let joined ← IO.wait thread
              match joined with
              | .error error => do
                  record s!"step 2 cycle {i}: the cross-thread opener threw: {error}"
                  ok := false
              | .ok () => do
                  let outcome? ← IO.wait completion.result?
                  match outcome? with
                  | none => do
                      record s!"step 2 cycle {i}: the cross-thread opener published no result"
                      ok := false
                  | some (.error failure) => do
                      record s!"step 2 cycle {i}: cross-thread Session.openStream: expected .ok handle, observed .error {reprStr failure}"
                      ok := false
                  | some (.ok handle) => do
                      let responseOk ← checkResponse s!"step 2 cycle {i}: handle" record
                        (toString i).toUTF8
                        (← TransportLeanin.H2.Outbound.StreamHandle.await handle)
                      if !responseOk then ok := false
          if !ok then do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure (← failures.get)
          else do
            let note ← TransportLeanin.H2.Outbound.Session.close session
            match note with
            | none => pure ()
            | some error =>
                record s!"step 4: Session.close expected none, observed some {reprStr error}"
            let (lines, code) ← peer.finish
            checkPeerStdout "step 3" record (requestLines 4) [] lines code
            pure (← failures.get)
  finishRow label failures.toList

/-! ## Row 3: blocking body offer waiting and close stop -/

def bodyOrderPhaseA (executable label : String) : IO (Array String) :=
  withPeerFailures executable "none" label fun peer =>
    withFreshLoop fun lp e => do
      let failures ← IO.mkRef (#[] : Array String)
      let record : String → IO Unit :=
        fun detail => failures.modify fun items => items.push detail
      let controls ← freshControls e
      let config : Config := { clientKind := .pinned }
      match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
          (peerAddress peer.port) with
      | .error error => do
          record s!"phase A step 1: Outbound.connect expected .ok session, observed .error {reprStr error}"
          pure (← failures.get)
      | .ok session => do
          let p0 := octetPiece 0x10 1024
          let p1 := octetPiece 0x20 1024
          let p2 := octetPiece 0x30 1024
          let source ← GatedBodySource.new #[p0, p1, p2]
          let handleA? ←
            match ← TransportLeanin.H2.Outbound.Session.openStream session
                (bodyRequest peer.port "/body" source.source) with
            | .ok handle => pure (some handle)
            | .error failure => do
                record s!"phase A step 1: Session.openStream with bodySource: expected .ok handle, observed .error {reprStr failure}"
                pure none
          match handleA? with
          | none => do
              let _ ← TransportLeanin.H2.Outbound.Session.close session
              pure (← failures.get)
          | some handleA => do
              match ← openBodylessMany session peer.port "/fill/" 63 record
                  "phase A step 2" with
              | none => do
                  let _ ← TransportLeanin.H2.Outbound.Session.close session
                  pure (← failures.get)
              | some fills => do
                  let fillsOk ← awaitExpectedResponses fills 1 "phase A step 3" record
                  if !fillsOk then do
                    let _ ← TransportLeanin.H2.Outbound.Session.close session
                    pure (← failures.get)
                  else do
                    source.nextEntered.wait
                    let openCount ← source.openReaderCount.get
                    let nextCount ← source.nextCount.get
                    if openCount != 1 then
                      record s!"phase A step 3: expected openReaderCount 1, observed {openCount}"
                    if nextCount != 1 then
                      record s!"phase A step 3: expected nextCount 1, observed {nextCount}"
                    if !(openCount == 1 && nextCount == 1) then do
                      let _ ← TransportLeanin.H2.Outbound.Session.close session
                      pure (← failures.get)
                    else do
                      match ← openBodylessMany session peer.port "/block/" 64 record
                          "phase A step 4" with
                      | none => do
                          let _ ← TransportLeanin.H2.Outbound.Session.close session
                          pure (← failures.get)
                      | some blocks => do
                          source.releaseFirst.signal
                          source.pieceReturned.wait
                          let nextCountHeld ← source.nextCount.get
                          let mut step5Ok := true
                          if nextCountHeld != 1 then do
                            record s!"phase A step 5: expected nextCount 1 while the body offer waits, observed {nextCountHeld}"
                            step5Ok := false
                          let probeOk ←
                            match ← TransportLeanin.H2.Outbound.Session.openStream session
                                (streamRequest peer.port "/probe") with
                            | .error failure =>
                                if failure == TransportLeanin.H2.Outbound.StreamFailure.refused fullDetail then
                                  pure true
                                else do
                                  record s!"phase A step 5: probe Session.openStream: expected .error (.refused {reprStr fullDetail}), observed .error {reprStr failure}"
                                  pure false
                            | .ok _ => do
                                record s!"phase A step 5: probe Session.openStream: expected .error (.refused {reprStr fullDetail}), observed .ok handle"
                                pure false
                          if !(step5Ok && probeOk) then do
                            let _ ← TransportLeanin.H2.Outbound.Session.close session
                            pure (← failures.get)
                          else do
                            let blocksOk ← awaitExpectedResponses blocks 64
                              "phase A step 6" record
                            if !blocksOk then do
                              let _ ← TransportLeanin.H2.Outbound.Session.close session
                              pure (← failures.get)
                            else do
                              let bodyOk ← checkResponse "phase A step 7: handle A" record
                                (p0 ++ p1 ++ p2)
                                (← TransportLeanin.H2.Outbound.StreamHandle.await handleA)
                              let openCountFinal ← source.openReaderCount.get
                              let nextCountFinal ← source.nextCount.get
                              if openCountFinal != 1 then
                                record s!"phase A step 7: expected openReaderCount 1, observed {openCountFinal}"
                              if nextCountFinal != 4 then
                                record s!"phase A step 7: expected nextCount 4, observed {nextCountFinal}"
                              if !(bodyOk && openCountFinal == 1 && nextCountFinal == 4) then do
                                let _ ← TransportLeanin.H2.Outbound.Session.close session
                                pure (← failures.get)
                              else do
                                let note ← TransportLeanin.H2.Outbound.Session.close session
                                match note with
                                | none => pure ()
                                | some error =>
                                    record s!"phase A step 8: Session.close expected none, observed some {reprStr error}"
                                let (lines, code) ← peer.finish
                                checkPeerStdout "phase A step 8" record
                                  (requestLines 128) [] lines code
                                pure (← failures.get)

def bodyClosePhaseB (executable label : String) : IO (Array String) :=
  withPeerFailures executable "none" label fun peer =>
    withFreshLoop fun lp e => do
      let failures ← IO.mkRef (#[] : Array String)
      let record : String → IO Unit :=
        fun detail => failures.modify fun items => items.push detail
      let controls ← freshControls e
      let config : Config := { clientKind := .pinned }
      match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
          (peerAddress peer.port) with
      | .error error => do
          record s!"phase B step 1: Outbound.connect expected .ok session, observed .error {reprStr error}"
          pure (← failures.get)
      | .ok session => do
          let p0 := octetPiece 0x10 1024
          let p1 := octetPiece 0x20 1024
          let p2 := octetPiece 0x30 1024
          let source ← GatedBodySource.new #[p0, p1, p2]
          let handleA? ←
            match ← TransportLeanin.H2.Outbound.Session.openStream session
                (bodyRequest peer.port "/body" source.source) with
            | .ok handle => pure (some handle)
            | .error failure => do
                record s!"phase B step 1: Session.openStream with bodySource: expected .ok handle, observed .error {reprStr failure}"
                pure none
          match handleA? with
          | none => do
              let _ ← TransportLeanin.H2.Outbound.Session.close session
              pure (← failures.get)
          | some handleA => do
              match ← openBodylessMany session peer.port "/fill/" 63 record
                  "phase B step 1" with
              | none => do
                  let _ ← TransportLeanin.H2.Outbound.Session.close session
                  pure (← failures.get)
              | some fills => do
                  let fillsOk ← awaitExpectedResponses fills 1 "phase B step 2" record
                  if !fillsOk then do
                    let _ ← TransportLeanin.H2.Outbound.Session.close session
                    pure (← failures.get)
                  else do
                    source.nextEntered.wait
                    let openCount ← source.openReaderCount.get
                    let nextCount ← source.nextCount.get
                    if openCount != 1 then
                      record s!"phase B step 2: expected openReaderCount 1, observed {openCount}"
                    if nextCount != 1 then
                      record s!"phase B step 2: expected nextCount 1, observed {nextCount}"
                    if !(openCount == 1 && nextCount == 1) then do
                      let _ ← TransportLeanin.H2.Outbound.Session.close session
                      pure (← failures.get)
                    else do
                      match ← openBodylessMany session peer.port "/block/" 64 record
                          "phase B step 3" with
                      | none => do
                          let _ ← TransportLeanin.H2.Outbound.Session.close session
                          pure (← failures.get)
                      | some _blocks => do
                          source.releaseFirst.signal
                          source.pieceReturned.wait
                          let note1 ← TransportLeanin.H2.Outbound.Session.close session
                          match note1 with
                          | none => pure ()
                          | some error =>
                              record s!"phase B step 4: first Session.close expected none, observed some {reprStr error}"
                          let note2 ← TransportLeanin.H2.Outbound.Session.close session
                          match note2 with
                          | none => pure ()
                          | some error =>
                              record s!"phase B step 4: second Session.close expected none, observed some {reprStr error}"
                          let closedOk ← checkAwaitFailure "phase B step 5: handle A" record
                            (TransportLeanin.H2.Outbound.StreamFailure.connectionLost closedBeforeCompleteDetail)
                            (← TransportLeanin.H2.Outbound.StreamHandle.await handleA)
                          let openCountFinal ← source.openReaderCount.get
                          let nextCountFinal ← source.nextCount.get
                          if openCountFinal != 1 then
                            record s!"phase B step 5: expected openReaderCount 1, observed {openCountFinal}"
                          if nextCountFinal != 1 then
                            record s!"phase B step 5: expected nextCount 1, observed {nextCountFinal}"
                          let (lines, code) ← peer.finish
                          if closedOk && openCountFinal == 1 && nextCountFinal == 1 then
                            checkPeerStdout "phase B step 6" record
                              (requestLines 64) [] lines code
                          pure (← failures.get)

def bodyOfferWaitingRow (executable : String) : IO Bool := do
  let label := "outbound-mailbox-body-offer-waiting"
  let failuresA ← bodyOrderPhaseA executable label
  let failuresB ← bodyClosePhaseB executable label
  finishRow label (failuresA ++ failuresB).toList

/-! ## Row 4: close, closed refusal, and idempotent teardown -/

def closeRefusalRow (executable : String) : IO Bool := do
  let label := "outbound-mailbox-close-closed-refusal-idempotent"
  let failures ← withPeerFailures executable "none" label fun peer =>
    withFreshLoop fun lp e => do
      let failures ← IO.mkRef (#[] : Array String)
      let record : String → IO Unit :=
        fun detail => failures.modify fun items => items.push detail
      let controls ← freshControls e
      let config : Config := { clientKind := .pinned }
      match ← TransportLeanin.H2.Outbound.connect config e lp (pure controls)
          (peerAddress peer.port) with
      | .error error => do
          record s!"step 1: Outbound.connect expected .ok session, observed .error {reprStr error}"
          pure (← failures.get)
      | .ok session => do
          let handleA? ←
            match ← TransportLeanin.H2.Outbound.Session.openStream session
                (streamRequest peer.port "/closed/a") with
            | .ok handle => pure (some handle)
            | .error failure => do
                record s!"step 2: stream A Session.openStream: expected .ok handle, observed .error {reprStr failure}"
                pure none
          match handleA? with
          | none => do
              let _ ← TransportLeanin.H2.Outbound.Session.close session
              pure (← failures.get)
          | some handleA => do
              let handleB? ←
                match ← TransportLeanin.H2.Outbound.Session.openStream session
                    (streamRequest peer.port "/closed/b") with
                | .ok handle => pure (some handle)
                | .error failure => do
                    record s!"step 2: stream B Session.openStream: expected .ok handle, observed .error {reprStr failure}"
                    pure none
              match handleB? with
              | none => do
                  let _ ← TransportLeanin.H2.Outbound.Session.close session
                  pure (← failures.get)
              | some handleB => do
                  let received ← IO.mkRef (#[] : Array ByteArray)
                  let onMessage : ByteArray → IO Unit :=
                    fun bytes => received.modify fun items => items.push bytes
                  let subscriptionC? ←
                    match ← TransportLeanin.H2.Outbound.Session.openSubscription session
                        (streamRequest peer.port "/closed/c") onMessage with
                    | .ok handle => pure (some handle)
                    | .error failure => do
                        record s!"step 2: subscription C Session.openSubscription: expected .ok handle, observed .error {reprStr failure}"
                        pure none
                  match subscriptionC? with
                  | none => do
                      let _ ← TransportLeanin.H2.Outbound.Session.close session
                      pure (← failures.get)
                  | some handleC => do
                      let note1 ← TransportLeanin.H2.Outbound.Session.close session
                      match note1 with
                      | none => pure ()
                      | some error =>
                          record s!"step 3: first Session.close expected none, observed some {reprStr error}"
                      let note2 ← TransportLeanin.H2.Outbound.Session.close session
                      match note2 with
                      | none => pure ()
                      | some error =>
                          record s!"step 3: second Session.close expected none, observed some {reprStr error}"
                      let postOpenOk ←
                        match ← TransportLeanin.H2.Outbound.Session.openStream session
                            (streamRequest peer.port "/closed/after") with
                        | .error failure =>
                            if failure == TransportLeanin.H2.Outbound.StreamFailure.connectionLost closedDetail then
                              pure true
                            else do
                              record s!"step 3: post-close Session.openStream: expected .error (.connectionLost {reprStr closedDetail}), observed .error {reprStr failure}"
                              pure false
                        | .ok _ => do
                            record s!"step 3: post-close Session.openStream: expected .error (.connectionLost {reprStr closedDetail}), observed .ok handle"
                            pure false
                      if !postOpenOk then
                        pure (← failures.get)
                      else do
                        let sourceOpen ← IO.mkRef (0 : Nat)
                        let sourceNext ← IO.mkRef (0 : Nat)
                        let source : BodySource :=
                          { length := some 4
                            openReader := do
                              sourceOpen.modify (· + 1)
                              pure { next := do
                                sourceNext.modify (· + 1)
                                pure .end } }
                        let postSourceOk ←
                          match ← TransportLeanin.H2.Outbound.Session.openStream session
                              (bodyRequest peer.port "/closed/source" source) with
                          | .error failure =>
                              if failure == TransportLeanin.H2.Outbound.StreamFailure.connectionLost closedDetail then
                                pure true
                              else do
                                record s!"step 4: post-close bodySource Session.openStream: expected .error (.connectionLost {reprStr closedDetail}), observed .error {reprStr failure}"
                                pure false
                          | .ok _ => do
                              record s!"step 4: post-close bodySource Session.openStream: expected .error (.connectionLost {reprStr closedDetail}), observed .ok handle"
                              pure false
                        let openCount ← sourceOpen.get
                        let nextCount ← sourceNext.get
                        if openCount != 0 then
                          record s!"step 4: expected openReaderCount 0, observed {openCount}"
                        if nextCount != 0 then
                          record s!"step 4: expected nextCount 0, observed {nextCount}"
                        if !postSourceOk || openCount != 0 || nextCount != 0 then
                          pure (← failures.get)
                        else do
                          let cancelOk ← checkFailure "step 5: StreamHandle.cancel on A"
                            record (TransportLeanin.H2.Outbound.StreamFailure.connectionLost closedDetail) "()"
                            (← TransportLeanin.H2.Outbound.StreamHandle.cancel handleA)
                          let deadlineOk ← checkFailure "step 5: StreamHandle.deadline on B"
                            record (TransportLeanin.H2.Outbound.StreamFailure.connectionLost closedDetail) "()"
                            (← TransportLeanin.H2.Outbound.StreamHandle.deadline handleB)
                          if !(cancelOk && deadlineOk) then
                            pure (← failures.get)
                          else do
                            let completeOk ←
                              match ← TransportLeanin.H2.Outbound.SubscriptionHandle.complete
                                  handleC with
                              | .ok () => pure true
                              | .error failure => do
                                  record s!"step 6: SubscriptionHandle.complete on C: expected .ok (), observed .error {reprStr failure}"
                                  pure false
                            if !completeOk then
                              pure (← failures.get)
                            else do
                              let awaitAOk ← checkAwaitFailure "step 7: handle A" record
                                (TransportLeanin.H2.Outbound.StreamFailure.connectionLost closedBeforeCompleteDetail)
                                (← TransportLeanin.H2.Outbound.StreamHandle.await handleA)
                              let awaitBOk ← checkAwaitFailure "step 7: handle B" record
                                (TransportLeanin.H2.Outbound.StreamFailure.connectionLost closedBeforeCompleteDetail)
                                (← TransportLeanin.H2.Outbound.StreamHandle.await handleB)
                              let awaitCOk ← checkAwaitFailure
                                "step 7: subscription C" record
                                (TransportLeanin.H2.Outbound.StreamFailure.connectionLost closedBeforeCompleteDetail)
                                (← TransportLeanin.H2.Outbound.SubscriptionHandle.await
                                  handleC)
                              let (lines, code) ← peer.finish
                              if awaitAOk && awaitBOk && awaitCOk then
                                checkPeerStdout "step 8" record [] [] lines code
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
        let capacityOk ← capacityFullFifoRow executable
        let wakeOk ← wakeCyclesCrossThreadRow executable
        let bodyOk ← bodyOfferWaitingRow executable
        let closeOk ← closeRefusalRow executable
        let ok := capacityOk && wakeOk && bodyOk && closeOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-outbound-mailbox-contract: all four rows passed"
        else
          "FAIL transport-leanin-outbound-mailbox-contract: one or more rows failed")
        pure (if ok then 0 else 1)

end TransportLeaninOutboundMailboxContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninOutboundMailboxContract.run args

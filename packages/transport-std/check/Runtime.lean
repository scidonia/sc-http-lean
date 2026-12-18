/-
  Runtime evidence for the Std.Async adapter's deadline, cancellation and verified-TLS paths.

  Actor: a caller of the `TransportStd` package holding an `Http.Request`. Boundary: the events
  `exchange` and `nextEvent` deliver for a real exchange against loopback peers over 127.0.0.1.
  No host HTTP tool and no public network.

  Cases:
    deadline   a parked read expires at the exchange's absolute deadline, and the same exchange
               then reports `none`.
    mid-body   the head arrives, the peer sends the initial `partial` body at about 1.5 s and a
               late piece at about 2.75 s under a 2000 ms deadline; the body must be exactly the
               initial piece, the deadline error must arrive between 2000 ms and 6000 ms from
               exchange entry, and a deadline restarted on the body read would consume the late
               piece and fail the body assertion.
    cancel     a dedicated task signals cancellation while a read is parked; the exchange reports
               `cancelled` and then `none`.
    boundary   a cancellation signalled after `exchange` returns but before the first pull is
               observed at a phase boundary rather than by a parked-read race; it is reported
               without blocking, and the exchange is terminal.
    control    an unsignalled cancellation handle and an unexpired deadline do not disturb a
               normal exchange.
    retain     an exchange returned and left unpulled keeps the peer's read side OPEN while the
               handle stays reachable; it is read for its close note after the probe, and never
               pulled or closed.
    close      an explicit `Exchange.close` makes the same nonblocking peer detector report EOF.
    connect    a loopback listener whose accept queue is full makes `connect` report the typed
               `Error.deadlineExpired` at its 400 ms `connectTimeout`; draining the queued accepts
               lets the earlier native connect complete, and a late accept observes it within 3 s.
    tls-stall  a TLS peer completes the handshake and then does not read; a streamed 64 MiB
               request write keeps the exchange task pending past its 1 s deadline, and after the
               peer is released the exchange reports the typed `Error.deadlineExpired` within
               15 s and the strict peer observes the exact clean client shutdown
               (`read=0`, `ssl_error=6`, `received_shutdown=1`) and exits 0. The same detector's
               explicit-close control, run as a second bounded case in the same run, observes the
               same clean tuple and exit 0.
    tls        a chunked response with a trailer arrives over the shared TLS bridge peer, the
               response completes with no close error, and the peer exits 0 after the client's
               close_notify.
    close      a close-delimited response (no length, no chunking) completes only at the shared
               peer's close_notify, with no close error, a terminal stream and a clean peer exit.
    echo       the shared peer's echo mode returns the HTTPS request plaintext, so the engine's
               typed protocol failure proves request bytes crossed the verified session.
    truncate   a Content-Length response whose body is short preserves the head and partial body,
               then reports the session's typed `truncated`, followed by `none`.
    untrusted  a certificate the client does not trust is refused as `untrustedCa` before an HTTP
               response.
    identity   a configured client certificate and key are accepted by a strict TLS 1.3 peer on the
               one-shot, early-open, and `connect`/`Connection.start` routes, and the public h2
               carrier presents that exact certificate, whose subject the peer reports back over
               TLS.
    h2-setup   a configured client identity is accepted during negotiated-h2 TLS setup on the
               one-shot route; the strict peer echoes the plaintext preface, so the first public
               response pull reports the exact frame-size refusal rather than an HTTP/2 response.
    alert      a readable TLS 1.3 missing-client-identity alert, from a strict peer that keeps the
               connection open, is returned exactly `Tls.Error.clientIdentityRequired` on the first
               response pull after the request write completed.
    reset      a peer that completes TLS 1.3 without requesting a client identity, reads positive
               request ciphertext, and resets during request writing with no readable TLS alert
               makes the one-shot exchange return `Error.sendFailed` at its call boundary. This
               does not demonstrate that a `certificate_required` identity alert was emitted and
               then lost.
    key-check  a valid client certificate with a different valid private key is refused as
               `Tls.Error.clientKeyCheck` before a stream is returned.
    pair       exactly one identity path is refused as `Tls.Error.setup` before the handshake.
    pha-after-data
               a configured client identity advertised for TLS 1.3 post-handshake authentication is
               presented after the peer has read and compared the exact request bytes, and the
               peer's raw report reaches the HTTP engine as exactly the typed protocol failure; the
               same request and peer with no configured identity report exactly
               `Tls.Error.clientIdentityRequired` on the first pull instead.
    pha-status a same-run pair over the public h2 carrier shows the enabled ClientHello advertising
               post_handshake_auth with its post-handshake request succeeding, and the
               default-false ClientHello omitting it with its request refused as the missing
               extension.

  The TLS cases drive the pinned dependency's own peer fixture
  (`.lake/packages/sc_tls/fixtures/bridge/peer.c`) with credentials generated under a temporary
  directory by the OpenSSL recipe the dependency's harness uses. The shared peer source is an
  external input: it is compiled under the temporary directory and never copied into this package.
  The readable-alert and reset controls instead use the tracked `check/MtlsRefusalPeer.c`, compiled
  into that same temporary directory; every other TLS case keeps the pinned peer.

  The parked-read cases exercise the read race only. The phase-boundary case observes the same
  signal where no read is parked yet. The `retain` and `close` cases show only what the peer
  observes: a retained unpulled exchange leaves the peer's read side OPEN, and an explicit
  `Exchange.close` makes the same `recv(MSG_PEEK | MSG_DONTWAIT)` detector report EOF. Neither
  observation proves that the local socket or file descriptor was reclaimed, and the check makes
  no such claim.

  The `connect` and `tls-stall` cases observe the caller's bound on native work that is not
  interrupted. `connect` fills a loopback listener's accept queue and requires the typed
  `Error.deadlineExpired` at the 400 ms `connectTimeout`; draining the queued accepts lets the
  earlier native connect finish, and a late accept must observe it within 3 s. `tls-stall` drives
  a streamed 64 MiB request write into a TLS peer that completes the handshake and then does not
  read: the exchange task must remain pending after the 1 s deadline, and after the peer is
  released it must report the typed `Error.deadlineExpired` within 15 s. The deadline does not
  select on the in-flight native `sendAll`, so the released write returns first and the next
  phase boundary observes the expired deadline. The error path then closes the carrier through
  `Tls.Session.shutdown` on the at-rest session, which queues and sends `close_notify` before the
  socket write-side shutdown. The strict peer therefore observes the exact clean shutdown -
  `read=0`, `ssl_error=6`, `received_shutdown=1` - and exits 0; the exit is accepted only
  alongside the exact tuple and the typed result, never as a generic nonzero status. The same
  detector runs an explicit-close control in the same run: explicitly closing an unpulled
  exchange sends the client's `close_notify`, and the peer drains to the same clean tuple and
  exits 0. Neither case claims that the native connect or write was preemptible, and neither
  interrupts an operation in flight; the adapter documents that limit.

  Elapsed-time waits in these cases use the real monotonic clock and are bounded per phase. A
  behaviour deadline under test (the 400 ms connect budget or the 1 s exchange deadline) is
  distinct from the fail-fast watchdog around each operation, and a watchdog or phase timeout is
  a failure, never a pass. The HTTPS exchange also sends a 2 MiB POST body, above the pinned
  bridge's 1 MiB per-call write clamp, so the adapter's offset loop is exercised; the accepted
  count is not observable through the HTTP API, so the check claims only that the whole request
  was written before `exchange` returned.

  Build the HTTP peer, then run from this package's directory:
    cc -O2 -std=c11 -Wall -Wextra -o peer/transport-std-runtime-peer peer/runtime-peer.c
    lake build
    timeout --kill-after=1s 75s lake exe transport-std-runtime-check
  The HTTP peer path may be overridden by the first argument or by
  `TRANSPORT_STD_RUNTIME_PEER`; the shared TLS peer source by the second argument or
  `SC_TLS_BRIDGE_PEER_C`; and the compiled mTLS refusal peer by the third argument, with the
  tracked `check/MtlsRefusalPeer.c` compiled into the temporary directory when it is omitted.
  `--case c5-delivered-alert`, `--case c5-reset-no-readable-alert`,
  `--case c11-connect-start-identity`, `--case c12-one-shot-h2-identity`,
  `--case pha-after-data-identity`, `--case pha-after-data-no-identity`, or
  `--case pha-status-control` runs only that control;
  without a selector every case runs. `openssl` and a C compiler must be on `PATH`. The
  abandonment, TLS stall and mTLS refusal peers are tracked `check/` sources that the check
  compiles into temporary directories itself, so they need no separate build step and leave
  nothing behind.
-/
import TransportStd
import Std.Async

open Http
open Http.Wire
open TransportStd
open Std.Async
open Std.Net

namespace RuntimeCheck

/-! ## Reporting -/

/-- Run one case body, print exactly one PASS/FAIL line, and report whether it passed. A body
raises an `IO.Error` carrying the first mismatch, so a case stops at its own failing assertion. -/
def runCase (label : String) (body : IO Unit) : IO Bool := do
  try
    body
    IO.println s!"PASS {label}"
    pure true
  catch e => do
    IO.println s!"FAIL {label}: {e}"
    pure false

/-- Record a case that could not run at all, with the reason. -/
def failCase (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def expect (condition : Bool) (detail : String) : IO Unit :=
  if condition then pure () else throw (IO.userError detail)

def expectEq {α : Type} [BEq α] [Repr α] (expected actual : α) (detail : String) : IO Unit :=
  if expected == actual then
    pure ()
  else
    throw (IO.userError s!"{detail}: expected {repr expected}, got {repr actual}")

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none => s!"<{bytes.size} octets>"

def expectBytes (expected actual : ByteArray) (detail : String) : IO Unit :=
  if expected == actual then
    pure ()
  else
    throw (IO.userError
      s!"{detail}: expected {describeBytes expected}, got {describeBytes actual}")

/-! ## Event observations -/

def describeEvent : Event → String
  | .head head => s!"a head event with status {head.status.code}"
  | .body bytes => s!"a body event of {bytes.size} bytes"
  | .trailers fields => s!"a trailer event with {fields.size} fields"
  | .complete => "the complete event"

def header? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header =>
    if header.nameEq name then some header.value else none

def headOf? (events : Array Event) : Option ResponseHead :=
  events.findSome? fun event =>
    match event with
    | .head head => some head
    | _ => none

def trailersOf? (events : Array Event) : Option (Array Header) :=
  events.findSome? fun event =>
    match event with
    | .trailers fields => some fields
    | _ => none

def bodyBytes (events : Array Event) : ByteArray :=
  events.foldl (fun accumulated event =>
    match event with
    | .body bytes => accumulated ++ bytes
    | _ => accumulated) .empty

def lastIsComplete (events : Array Event) : Bool :=
  if events.isEmpty then
    false
  else
    match events[events.size - 1]? with
    | some .complete => true
    | _ => false

/-- Pull events until the exchange fails, ends, or the local limit is reached. The failure is kept
so a case can assert the exact typed class without losing the events that arrived before it. -/
partial def collectUntilError (stream : Exchange) (limit : Nat) :
    IO (Array Event × Option Error) := do
  let mut events : Array Event := #[]
  let mut failure : Option Error := none
  let mut done := false
  while !done do
    if events.size ≥ limit then
      done := true
    else
      match ← nextEvent stream with
      | .error error => do
          failure := some error
          done := true
      | .ok none => done := true
      | .ok (some event) => events := events.push event
  return (events, failure)

/-! ## Loopback peers -/

structure Peer where
  port : Nat
  /-- Wait up to the given milliseconds for the peer to exit, or `none` on timeout. -/
  waitExit : Nat → IO (Option UInt32)
  stop : IO Unit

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

/-- Await a task only up to a real-clock bound. On timeout the task is left running and the miss is
reported; the caller never treats an unfinished operation as a pass. -/
def awaitTask {α : Type} (millis : Nat) (label : String)
    (task : Task (Except IO.Error α)) : IO α := do
  let deadline := (← IO.monoMsNow) + millis
  let mut finished := false
  let mut expired := false
  while !finished && !expired do
    match ← IO.getTaskState task with
    | .finished => finished := true
    | _ =>
        if (← IO.monoMsNow) ≥ deadline then
          expired := true
        else do
          IO.sleep 10
          pure ()
  if !(← IO.hasFinished task) then
    throw (IO.userError s!"{label}: did not finish within {millis} ms")
  match ← IO.wait task with
  | .ok value => pure value
  | .error error => throw error

/-- Run one operation under a fail-fast real-clock watchdog. The watchdog bounds the caller's
wait only; it does not cancel the operation. -/
def withWatchdog {α : Type} (millis : Nat) (label : String) (action : IO α) : IO α := do
  awaitTask millis label (← IO.asTask action)

/-- Read one line from a peer's stdout, bounded in real time. -/
def readLineWithin (handle : IO.FS.Handle) (millis : Nat) (label : String) : IO String := do
  pure ((← awaitTask millis label (← IO.asTask (readLineFrom handle 512))).trimAscii.toString)

/-- A peer that keeps standard input open so the driver can send one probe or release line, and
whose termination is bounded. -/
structure ProbePeer where
  port : Nat
  stdin : IO.FS.Handle
  stdout : IO.FS.Handle
  /-- Wait up to the given milliseconds for the peer to exit, or `none` on timeout. -/
  waitExit : Nat → IO (Option UInt32)
  /-- Terminate and reap the peer within 3 s; `false` if the reap did not finish. -/
  stop : IO Bool

/-- Start one peer with piped standard input and output, read its readiness line, and return its
port. A peer prints its own readiness line on stdout; its diagnostics stay on the inherited
stderr. -/
def startProbePeer (cmd : String) (args : Array String) (readiness : String → Option Nat) :
    IO ProbePeer := do
  let child ← IO.Process.spawn {
    cmd := cmd
    args := args
    stdin := .piped
    stdout := .piped
    stderr := .inherit }
  let exited ← IO.mkRef false
  let waitExit : Nat → IO (Option UInt32) := fun millis => do
    let deadline := (← IO.monoMsNow) + millis
    let rec wait (fuel : Nat) : IO (Option UInt32) := do
      match fuel with
      | 0 => pure none
      | fuel + 1 =>
          match ← child.tryWait with
          | some status => do
              exited.set true
              pure (some status)
          | none =>
              if (← IO.monoMsNow) ≥ deadline then
                pure none
              else do
                IO.sleep 20
                wait fuel
    wait (millis / 20 + 1)
  let stop : IO Bool := do
    if ← exited.get then
      pure true
    else do
      try child.kill catch _ => pure ()
      try
        let _ ← awaitTask 3000 "the probe peer's reap" (← IO.asTask child.wait)
        exited.set true
        pure true
      catch _ => pure false
  let port? ←
    try
      let line ← readLineWithin child.stdout 3000 "the probe peer's readiness line"
      pure (readiness line)
    catch e => do
      let _ ← stop
      throw e
  match port? with
  | some port =>
      pure { port, stdin := child.stdin, stdout := child.stdout, waitExit, stop }
  | none => do
      let _ ← stop
      throw (IO.userError "the probe peer's readiness line did not name a port")

/-- Start one peer, read its readiness line, and return its port. A peer prints its own readiness
line on stdout; its diagnostics stay on the inherited stderr. -/
def startPeer (cmd : String) (args : Array String) (readiness : String → Option Nat) :
    IO Peer := do
  let child ← IO.Process.spawn {
    cmd := cmd
    args := args
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let line ← readLineFrom child.stdout 512
  let text := line.trimAscii.toString
  match readiness text with
  | some port => do
      let exited ← IO.mkRef false
      pure {
        port,
        waitExit := fun millis => do
          let deadline := (← IO.monoMsNow) + millis
          let rec wait (fuel : Nat) : IO (Option UInt32) := do
            match fuel with
            | 0 => pure none
            | fuel + 1 =>
                match ← child.tryWait with
                | some status => do
                    exited.set true
                    pure (some status)
                | none =>
                    if (← IO.monoMsNow) ≥ deadline then
                      pure none
                    else do
                      IO.sleep 20
                      wait fuel
          wait (millis / 20 + 1),
        stop := do
          if ← exited.get then
            pure ()
          else do
            try child.kill catch _ => pure ()
            try
              let _ ← child.wait
              pure ()
            catch _ => pure ()
            exited.set true }
  | none => do
      try child.kill catch _ => pure ()
      try
        let _ ← child.wait
        pure ()
      catch _ => pure ()
      throw (IO.userError
        s!"the peer printed {reprStr text} instead of a readiness line")

def parseHttpReadiness (line : String) : Option Nat :=
  if line.startsWith "PORT " then
    (line.drop 5).toString.toNat?
  else
    none

def parseTlsReadiness (line : String) : Option Nat :=
  match (line.splitOn ":").getLast? with
  | some port => port.toNat?
  | none => none

def startHttpPeer (executable mode : String) : IO Peer :=
  startPeer executable #[mode] parseHttpReadiness

/-! ## Deadlines and cancellation -/

def holdUrl (port : Nat) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path := "/hold" }

def partialUrl (port : Nat) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path := "/partial" }

def normalUrl (port : Nat) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path := "/normal" }

/-- A parked read on a silent peer expires at the exchange deadline, and the exchange is terminal
after that failure. -/
def caseDeadlineParked (executable : String) : IO Bool :=
  runCase "deadline: a parked read expires and the exchange is terminal" do
    let peer ← startHttpPeer executable "hold"
    try
      let started ← IO.monoMsNow
      match ← exchange { deadline := some (Std.Time.Millisecond.Offset.ofNat 1000) }
          { method := .get, url := holdUrl peer.port } with
      | .error error =>
          throw (IO.userError s!"the exchange failed before returning: {error}")
      | .ok stream => do
          match ← nextEvent stream with
          | .error error => do
              expectEq Error.deadlineExpired error
                "the parked read reports the expired deadline"
              let elapsed := (← IO.monoMsNow) - started
              expect (elapsed ≥ 750)
                s!"the deadline fired after {elapsed} ms, before the 1000 ms deadline"
          | .ok none =>
              throw (IO.userError "the parked read ended without a deadline error")
          | .ok (some event) =>
              throw (IO.userError
                s!"the parked read produced {describeEvent event} instead of the deadline error")
          match ← nextEvent stream with
          | .ok none => pure ()
          | .error error =>
              throw (IO.userError s!"the pull after the deadline error reported {error}")
          | .ok (some event) =>
              throw (IO.userError
                s!"the pull after the deadline error produced {describeEvent event}")
    finally
      peer.stop

/-- The peer sends the head, the initial `partial` body at about 1.5 s, and a late piece at about
2.75 s under a 2000 ms deadline. The absolute deadline stops the exchange before the late piece, so
the body is exactly the initial `partial` and the typed failure arrives between 2000 ms and
6000 ms from exchange entry. A deadline restarted on the body read would still be parked at about
3.5 s and consume the late piece, so the exact-body assertion is what fails for that cut. -/
def caseDeadlineMidBody (executable : String) : IO Bool :=
  runCase "deadline: a mid-body expiry keeps the head and partial body" do
    let peer ← startHttpPeer executable "delayed-partial"
    try
      let started ← IO.monoMsNow
      match ← exchange { deadline := some (Std.Time.Millisecond.Offset.ofNat 2000) }
          { method := .get, url := partialUrl peer.port } with
      | .error error =>
          throw (IO.userError s!"the exchange failed before returning: {error}")
      | .ok stream => do
          let (events, failure) ← collectUntilError stream 8
          match headOf? events with
          | none =>
              throw (IO.userError
                s!"no response head arrived before the deadline ({events.size} events)")
          | some head =>
              expectEq 200 head.status.code "the response status is 200"
          expectBytes "partial".toUTF8 (bodyBytes events)
            "the body is exactly the initial partial piece"
          match failure with
          | some error =>
              expectEq Error.deadlineExpired error
                "the parked read after the partial body reports the expired deadline"
          | none =>
              throw (IO.userError "the exchange ended without the deadline error")
          let elapsed := (← IO.monoMsNow) - started
          expect (elapsed ≥ 2000)
            s!"the expiry arrived only {elapsed} ms after exchange entry"
          expect (elapsed ≤ 6000)
            s!"the expiry arrived {elapsed} ms after exchange entry"
          match ← nextEvent stream with
          | .ok none => pure ()
          | .error error =>
              throw (IO.userError s!"the pull after the deadline error reported {error}")
          | .ok (some event) =>
              throw (IO.userError
                s!"the pull after the deadline error produced {describeEvent event}")
    finally
      peer.stop

/-- A dedicated task signals cancellation while the exchange's read is parked; the parked
selector wakes it, the typed failure is reported once, and the exchange is terminal. -/
def caseCancelParked (executable : String) : IO Bool :=
  runCase "cancel: a dedicated task wakes a parked read and the exchange is terminal" do
    let peer ← startHttpPeer executable "hold"
    try
      let cancel ← Cancel.new
      let task ← Async.block (async (t := AsyncTask) do
        Std.Async.sleep (Std.Time.Millisecond.Offset.ofNat 300)
        Cancel.signal cancel)
      let started ← IO.monoMsNow
      match ← exchange { cancel := some cancel }
          { method := .get, url := holdUrl peer.port } with
      | .error error =>
          throw (IO.userError s!"the exchange failed before returning: {error}")
      | .ok stream => do
          match ← nextEvent stream with
          | .error error => do
              expectEq Error.cancelled error "the parked read reports cancellation"
              let elapsed := (← IO.monoMsNow) - started
              expect (elapsed ≥ 150)
                s!"the cancellation was observed after {elapsed} ms, before the signal task fired"
          | .ok none =>
              throw (IO.userError "the parked read ended without a cancellation error")
          | .ok (some event) =>
              throw (IO.userError
                s!"the parked read produced {describeEvent event} instead of the cancellation error")
          match ← nextEvent stream with
          | .ok none => pure ()
          | .error error =>
              throw (IO.userError s!"the pull after the cancellation error reported {error}")
          | .ok (some event) =>
              throw (IO.userError
                s!"the pull after the cancellation error produced {describeEvent event}")
      AsyncTask.block task
    finally
      peer.stop

/-- A cancellation signalled after `exchange` returns but before the first pull is reported
without waiting for the peer's silence to end. -/
def caseCancelBoundary (executable : String) : IO Bool :=
  runCase "cancel: a phase-boundary signal is reported without blocking" do
    let peer ← startHttpPeer executable "hold"
    try
      let cancel ← Cancel.new
      match ← exchange { cancel := some cancel }
          { method := .get, url := holdUrl peer.port } with
      | .error error =>
          throw (IO.userError s!"the exchange failed before returning: {error}")
      | .ok stream => do
          Cancel.signal cancel
          let started ← IO.monoMsNow
          match ← nextEvent stream with
          | .error error => do
              expectEq Error.cancelled error
                "the first pull after the signal reports cancellation"
              let elapsed := (← IO.monoMsNow) - started
              expect (elapsed < 2000)
                s!"the phase-boundary signal took {elapsed} ms"
          | .ok none =>
              throw (IO.userError "the first pull ended without a cancellation error")
          | .ok (some event) =>
              throw (IO.userError
                s!"the first pull produced {describeEvent event} instead of the cancellation error")
          match ← nextEvent stream with
          | .ok none => pure ()
          | .error error =>
              throw (IO.userError s!"the pull after the cancellation error reported {error}")
          | .ok (some event) =>
              throw (IO.userError
                s!"the pull after the cancellation error produced {describeEvent event}")
    finally
      peer.stop

/-- An unsignalled cancellation handle and an unexpired deadline leave a normal exchange
untouched. -/
def caseControl (executable : String) : IO Bool :=
  runCase "control: an unsignalled handle and an unexpired deadline leave an exchange intact" do
    let peer ← startHttpPeer executable "normal"
    try
      let cancel ← Cancel.new
      match ← exchange
          { cancel := some cancel, deadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
          { method := .get, url := normalUrl peer.port } with
      | .error error =>
          throw (IO.userError s!"the control exchange failed before returning: {error}")
      | .ok stream => do
          let (events, failure) ← collectUntilError stream 16
          match failure with
          | some error => throw (IO.userError s!"the control exchange failed: {error}")
          | none => pure ()
          match headOf? events with
          | none =>
              throw (IO.userError s!"no response head arrived ({events.size} events)")
          | some head =>
              expectEq 200 head.status.code "the response status is 200"
          expectBytes "hello".toUTF8 (bodyBytes events) "the response body"
          expect (lastIsComplete events) "complete is the last event"
          match ← Exchange.closeError? stream with
          | none => pure ()
          | some error =>
              throw (IO.userError s!"an http exchange reported a close error: {error}")
          match ← nextEvent stream with
          | .ok none => pure ()
          | .error error =>
              throw (IO.userError s!"the pull after completion reported {error}")
          | .ok (some event) =>
              throw (IO.userError
                s!"the pull after completion produced {describeEvent event}")
    finally
      peer.stop

/-! ## Retained abandonment and explicit close (peer-observed only) -/

/-- A returned exchange left unpulled and unclosed keeps the tracked peer's read side OPEN while
the handle stays reachable. The handle is read for its close note only after the probe, so the
observation does not depend on GC. This is peer-side evidence only: it does not prove that the
local socket or descriptor was reclaimed. -/
def caseRetainedOpen (executable : String) : IO Bool :=
  runCase "retention: an unpulled retained exchange keeps the peer read side OPEN" do
    let peer ← startProbePeer executable #[] parseHttpReadiness
    let bodyError ←
      try
        let stream ← withWatchdog 5000 "the retained exchange" do
          match ← exchange {} { method := .get, url := holdUrl peer.port } with
          | .error error =>
              throw (IO.userError s!"the exchange failed before returning: {error}")
          | .ok stream => pure stream
        peer.stdin.putStr "probe\n"
        peer.stdin.flush
        let state ← readLineWithin peer.stdout 3000 "the probe peer's STATE line"
        expectEq "STATE OPEN" state
          "the peer's read side after the retained exchange was left unpulled"
        -- The handle stays reachable across the probe and is read only here, after it.
        match ← Exchange.closeError? stream with
        | none => pure ()
        | some error =>
            throw (IO.userError s!"the retained exchange reported a close error: {error}")
        pure none
      catch e => pure (some e)
    match bodyError with
    | some error => do
        let _ ← peer.stop
        throw error
    | none => do
        match ← peer.waitExit 3000 with
        | some status => do
            let clean ← peer.stop
            expectEq (0 : UInt32) status "the probe peer's exit status"
            expect clean "the probe peer was reaped within its bound"
        | none => do
            let _ ← peer.stop
            throw (IO.userError "the probe peer did not exit within 3000 ms")

/-- An explicit `Exchange.close` makes the same nonblocking peer detector report EOF. This is the
affirmative control for the retention case's detector; it still proves only what the peer sees. -/
def caseExplicitCloseEof (executable : String) : IO Bool :=
  runCase "retention: an explicit Exchange.close makes the same peer detector report EOF" do
    let peer ← startProbePeer executable #[] parseHttpReadiness
    let bodyError ←
      try
        let stream ← withWatchdog 5000 "the explicit-close exchange" do
          match ← exchange {} { method := .get, url := holdUrl peer.port } with
          | .error error =>
              throw (IO.userError s!"the exchange failed before returning: {error}")
          | .ok stream => pure stream
        withWatchdog 2000 "Exchange.close" do
          match ← Exchange.close stream with
          | .error error =>
              throw (IO.userError s!"the explicit close was refused: {error}")
          | .ok _ => pure ()
        peer.stdin.putStr "probe\n"
        peer.stdin.flush
        let state ← readLineWithin peer.stdout 3000 "the probe peer's STATE line"
        expectEq "STATE EOF" state
          "the peer's read side after the exchange was explicitly closed"
        pure none
      catch e => pure (some e)
    match bodyError with
    | some error => do
        let _ ← peer.stop
        throw error
    | none => do
        match ← peer.waitExit 3000 with
        | some status => do
            let clean ← peer.stop
            expectEq (0 : UInt32) status "the probe peer's exit status"
            expect clean "the probe peer was reaped within its bound"
        | none => do
            let _ ← peer.stop
            throw (IO.userError "the probe peer did not exit within 3000 ms")

/-! ## Real loopback connect continuation -/

def loopbackAddress (port : UInt16) : SocketAddress :=
  .v4 { addr := IPv4Addr.ofParts 127 0 0 1, port }

def addressPort (address : SocketAddress) : Nat :=
  match address with
  | .v4 value => value.port.toNat
  | .v6 value => value.port.toNat

def fillUrl (port : Nat) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path := "/fill" }

/-- Wait for one connection at most `millis`, using the public accept selector so a timeout
unregisters the pending accept (`cancelAccept`) instead of leaving the operation running. The
pinned API exposes no listener close, so the listener itself is left to the runtime finalizer;
only the pending accept is cancelled here. -/
def acceptWithin (server : TCP.Socket.Server) (millis : Nat) :
    IO (Option TCP.Socket.Client) := do
  let timer ← Async.block (Selector.sleep (Std.Time.Millisecond.Offset.ofNat millis))
  Async.block (Selectable.one #[
    { β := TCP.Socket.Client
      selector := TCP.Socket.Server.acceptSelector server
      cont := fun client => pure (some client) },
    { β := Unit
      selector := timer
      cont := fun () => pure none }])

/-- Fill a loopback listener's accept queue with public `TransportStd.connect` calls until one call
reports the typed setup deadline, then drain the queued accepts and require a late accept to
observe the earlier native connect. The 400 ms `connectTimeout` is the behaviour deadline under
test; the 2 s watchdogs, 3 s drain phase, 3 s late-accept bound and 3 s cleanup are fail-fast
bounds around real operations. Overflow or reset, cap exhaustion, a wrong error, a missing queued
accept, a missing late accept, or a missed bound fails the case. -/
def caseConnectContinuation : IO Bool :=
  runCase "connect: a full loopback accept queue expires the setup wait and completes later" do
    let server ← TCP.Socket.Server.mk
    TCP.Socket.Server.bind server (loopbackAddress 0)
    TCP.Socket.Server.listen server 1
    let port := addressPort (← TCP.Socket.Server.getSockName server)
    let fillers ← IO.mkRef (#[] : Array Connection)
    let accepted ← IO.mkRef (#[] : Array TCP.Socket.Client)
    let bodyError ←
      try
        let config : Config :=
          { connectTimeout := some (Std.Time.Millisecond.Offset.ofNat 400) }
        let mut deadlineSeen := false
        let mut calls := 0
        while calls < 8 && !deadlineSeen do
          calls := calls + 1
          match ← withWatchdog 2000 s!"connect call {calls}" (connect config
              { method := .get, url := fillUrl port }) with
          | .ok connection => fillers.modify (·.push connection)
          | .error error =>
              if error == Error.deadlineExpired then
                deadlineSeen := true
              else
                throw (IO.userError
                  s!"connect call {calls} reported {error} instead of the setup deadline")
        if !deadlineSeen then
          throw (IO.userError
            s!"all {calls} connect calls returned before the typed setup deadline")
        -- Drain exactly the queued fills. `tryAccept` is the nonblocking readiness check, so the
        -- drain never waits for a connection that is not already queued.
        let queued ← fillers.get
        let drainStart ← IO.monoMsNow
        for _ in queued do
          if (← IO.monoMsNow) - drainStart > 3000 then
            throw (IO.userError "the queued-accept drain exceeded its 3000 ms phase bound")
          match ← withWatchdog 2000 "a queued accept" (TCP.Socket.Server.tryAccept server) with
          | some client => accepted.modify (·.push client)
          | none =>
              throw (IO.userError
                "a queued accept was missing while draining (an overflow or reset)")
        if (← IO.monoMsNow) - drainStart > 3000 then
          throw (IO.userError "the queued-accept drain exceeded its 3000 ms phase bound")
        -- The earlier native connect was not cancelled; draining let it finish and reach the
        -- queue, so one late accept must observe it. The accept is raced against a timer selector
        -- so leaving the race unregisters the pending accept; a timeout is a failure, and the
        -- selector's teardown is what keeps the operation settled within the 3 s bound.
        match ← acceptWithin server 3000 with
        | some client => accepted.modify (·.push client)
        | none =>
            throw (IO.userError
              "the late accept did not observe the earlier native connection within 3000 ms")
        pure none
      catch e => pure (some e)
    let cleanupError ←
      try
        withWatchdog 3000 "the connect-continuation cleanup" do
          -- Attempt every close and shutdown even after one fails, and treat both a refused
          -- close and a close note as failures: cleanup must not discard what the carrier
          -- reported, nor skip the remaining carriers because one threw.
          let failures ← IO.mkRef (#[] : Array String)
          let record (detail : String) : IO Unit := failures.modify (·.push detail)
          for connection in (← fillers.get) do
            try
              match ← Connection.close connection with
              | .error error => record s!"a filler close was refused: {error}"
              | .ok (some error) => record s!"a filler close reported {error}"
              | .ok none => pure ()
            catch e => record s!"a filler close failed: {e}"
          for client in (← accepted.get) do
            try
              Async.block (TCP.Socket.Client.shutdown client)
            catch e => record s!"an accepted-client shutdown failed: {e}"
          let collected ← failures.get
          if collected.isEmpty then
            pure ()
          else
            throw (IO.userError (String.intercalate "; " collected.toList))
        pure none
      catch e => pure (some e)
    match bodyError, cleanupError with
    | some error, none => throw error
    | none, some error =>
        throw (IO.userError s!"the connect-continuation cleanup failed: {error}")
    | some error, some cleanupError =>
        throw (IO.userError
          s!"{error}; the connect-continuation cleanup also failed: {cleanupError}")
    | none, none => pure ()

/-! ## Verified TLS against the pinned shared peer -/

/-- The generated client identity: a CA-signed certificate with a known subject, its matching
private key, and a second valid private key that does not belong to the certificate. -/
structure TlsClient where
  cert : System.FilePath
  key : System.FilePath
  /-- A valid private key that does not match `cert`. -/
  mismatchedKey : System.FilePath
  /-- The RFC 2253 subject the generated certificate carries, as OpenSSL reports it. -/
  subject : String

structure TlsEnv where
  peer : System.FilePath
  cert : System.FilePath
  key : System.FilePath
  ca : System.FilePath
  /-- A valid but unrelated authority the peer's chain does not terminate in. -/
  unrelatedCa : System.FilePath
  /-- The client identity issued by the same generated authority. -/
  client : TlsClient

def runTool (cmd : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := cmd, args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{cmd} exited {output.exitCode}: {output.stderr.trimAscii.toString}")

/-- Run a tool and return its standard output, failing on a nonzero status. -/
def runToolOutput (cmd : String) (args : Array String) : IO String := do
  let output ← IO.Process.output { cmd := cmd, args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{cmd} exited {output.exitCode}: {output.stderr.trimAscii.toString}")
  pure output.stdout

/-- Compile the shared peer fixture and generate fresh trust material under `dir`, following the
recipe the pinned dependency's own harness uses. The client identity, its RFC 2253 subject and a
separate valid key are generated from the same authority, so a peer that verifies client
certificates against it accepts exactly this pair. Nothing is written outside `dir`. -/
def setupTls (dir : System.FilePath) (source : String) : IO TlsEnv := do
  let caKey := dir / "ca.key"
  let caCert := dir / "ca.crt"
  let unrelatedKey := dir / "unrelated-ca.key"
  let unrelatedCa := dir / "unrelated-ca.crt"
  let serverKey := dir / "server.key"
  let serverCsr := dir / "server.csr"
  let serverCert := dir / "server.crt"
  let extension := dir / "localhost.ext"
  runTool "openssl" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", caKey.toString, "-out", caCert.toString, "-days", "2",
    "-subj", "/CN=transport-std runtime CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  runTool "openssl" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", unrelatedKey.toString, "-out", unrelatedCa.toString, "-days", "2",
    "-subj", "/CN=transport-std unrelated CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  IO.FS.writeFile extension
    ("basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=serverAuth\n"
      ++ "subjectAltName=DNS:localhost\n")
  runTool "openssl" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey.toString, "-out", serverCsr.toString,
    "-subj", "/CN=localhost"]
  runTool "openssl" #[
    "x509", "-req", "-in", serverCsr.toString,
    "-CA", caCert.toString, "-CAkey", caKey.toString, "-CAcreateserial",
    "-out", serverCert.toString, "-days", "2", "-sha256",
    "-extfile", extension.toString]
  let clientKey := dir / "client.key"
  let clientCsr := dir / "client.csr"
  let clientCert := dir / "client.crt"
  let clientExtension := dir / "client.ext"
  let mismatchedKey := dir / "mismatched-client.key"
  IO.FS.writeFile clientExtension
    ("basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=clientAuth\n")
  runTool "openssl" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", clientKey.toString, "-out", clientCsr.toString,
    "-subj", "/CN=transport-std-mtls-client"]
  runTool "openssl" #[
    "x509", "-req", "-in", clientCsr.toString,
    "-CA", caCert.toString, "-CAkey", caKey.toString,
    "-out", clientCert.toString, "-days", "2", "-sha256",
    "-extfile", clientExtension.toString]
  runTool "openssl" #[
    "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048",
    "-out", mismatchedKey.toString]
  let subjectLine ← runToolOutput "openssl" #[
    "x509", "-in", clientCert.toString, "-noout", "-subject", "-nameopt", "RFC2253"]
  let subject ←
    if subjectLine.startsWith "subject=" then
      pure (subjectLine.drop 8).toString.trimAscii.toString
    else
      throw (IO.userError s!"openssl printed {reprStr subjectLine} instead of a subject")
  let peer := dir / "tls-peer"
  runTool "cc" #[
    "-O2", "-Wall", "-Wextra", "-o", peer.toString, source, "-lssl", "-lcrypto"]
  pure { peer, cert := serverCert, key := serverKey, ca := caCert, unrelatedCa,
         client := { cert := clientCert, key := clientKey, mismatchedKey, subject } }

def startTlsPeer (env : TlsEnv) (mode : String) (plaintext : Option String) : IO Peer := do
  let mut args : Array String := #[
    "--port", "0",
    "--cert", env.cert.toString,
    "--key", env.key.toString,
    "--mode", mode]
  match plaintext with
  | some text => args := args ++ #["--plaintext", text]
  | none => pure ()
  startPeer env.peer.toString args parseTlsReadiness

/-- Start the shared peer confined to TLS 1.3 and requiring a client certificate issued by the
generated authority. It selects the offered `alpn` protocol when the caller supplies one. -/
def startStrictTlsPeer (env : TlsEnv) (mode : String) (plaintext : Option String)
    (alpn : Option String) : IO Peer := do
  let mut args : Array String := #[
    "--port", "0",
    "--cert", env.cert.toString,
    "--key", env.key.toString,
    "--mode", mode,
    "--min-proto", "tls1.3",
    "--max-proto", "tls1.3",
    "--require-client-cert", env.ca.toString]
  match plaintext with
  | some text => args := args ++ #["--plaintext", text]
  | none => pure ()
  match alpn with
  | some protocol => args := args ++ #["--alpn", protocol]
  | none => pure ()
  startPeer env.peer.toString args parseTlsReadiness

/-- Start the tracked mTLS refusal peer in one of its two modes against the generated server
credentials. `delivered-alert` also needs the generated authority so its handshake can demand a
client identity the caller does not present. -/
def startMtlsRefusalPeer (env : TlsEnv) (executable : System.FilePath) (mode : String) :
    IO Peer := do
  let mut args : Array String := #[
    "--port", "0",
    "--cert", env.cert.toString,
    "--key", env.key.toString,
    "--mode", mode]
  if mode == "delivered-alert" then
    args := args ++ #["--ca", env.ca.toString]
  startPeer executable.toString args parseTlsReadiness

def tlsUrl (port : Nat) (path : String) : Url :=
  { scheme := "https", host := "localhost", port := some port, path }

/-- The chunked response the shared peer sends as its one plaintext message before its
close_notify. -/
def chunkedResponse : String :=
  "HTTP/1.1 200 OK\r\n"
    ++ "Transfer-Encoding: chunked\r\n"
    ++ "\r\n"
    ++ "5\r\nhello\r\n"
    ++ "0\r\n"
    ++ "X-Runtime-Trailer: yes\r\n"
    ++ "\r\n"

/-- A Content-Length response whose body stops after 12 of its 64 bytes. -/
def shortBodyResponse : String :=
  "HTTP/1.1 200 OK\r\n"
    ++ "Content-Length: 64\r\n"
    ++ "Connection: close\r\n"
    ++ "\r\n"
    ++ "partial-body"

/-- The response the strict TLS 1.3 peer sends only after it has accepted the configured client
identity on the early-open route. -/
def openExchangeMtlsResponse : String :=
  "HTTP/1.1 200 OK\r\n"
    ++ "Content-Length: 18\r\n"
    ++ "Connection: close\r\n"
    ++ "\r\n"
    ++ "open-exchange-mtls"

/-- The response the strict TLS 1.3 peer sends only after it has accepted the configured client
identity on the one-shot route. -/
def oneShotMtlsResponse : String :=
  "HTTP/1.1 200 OK\r\n"
    ++ "Content-Length: 16\r\n"
    ++ "Connection: close\r\n"
    ++ "\r\n"
    ++ "one-shot-mtls-ok"

/-- The empty response a strict peer sends after a refused or unneeded request, so a case that
expects a refusal still drives a peer that is otherwise ready to serve. -/
def emptyResponse : String := "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"

/-- A deterministic request body larger than the pinned bridge's 1 MiB per-call write clamp, so the
adapter's offset loop must resume at least once. The HTTP API exposes no accepted-count, so this
case claims only that the whole body was written before `exchange` returned, not a write count. -/
def largeRequestBody : ByteArray :=
  ByteArray.mk (Array.replicate 2097152 (0x78 : UInt8))

/-- A chunked response with a trailer completes over a verified TLS session, the exchange reports
no close error, and the shared peer exits 0 after receiving the client's close_notify. -/
def caseHttpsChunked (env : TlsEnv) : IO Bool :=
  runCase "tls: a chunked response with a trailer completes and the shared peer exits 0" do
    let peer ← startTlsPeer env "close-notify" (some chunkedResponse)
    try
      let request : Request := {
        method := .post,
        url := tlsUrl peer.port "/runtime",
        body := largeRequestBody }
      match ← exchange { tlsCaFile := some env.ca.toString } request with
      | .error error =>
          throw (IO.userError s!"the exchange failed before returning: {error}")
      | .ok stream => do
          let (events, failure) ← collectUntilError stream 32
          match failure with
          | some error => throw (IO.userError s!"the exchange failed: {error}")
          | none => pure ()
          match headOf? events with
          | none =>
              throw (IO.userError s!"no response head arrived ({events.size} events)")
          | some head => do
              expectEq 200 head.status.code "the response status is 200"
              expectEq (some "chunked") (header? head.headers "transfer-encoding")
                "Transfer-Encoding is chunked"
          expectBytes "hello".toUTF8 (bodyBytes events) "the chunked response body"
          match trailersOf? events with
          | none => throw (IO.userError "no trailer section arrived")
          | some fields =>
              expectEq (some "yes") (header? fields "x-runtime-trailer")
                "the trailer field arrives"
          expect (lastIsComplete events) "complete is the last event"
          match ← Exchange.closeError? stream with
          | none => pure ()
          | some error => throw (IO.userError s!"the TLS close reported {error}")
          match ← nextEvent stream with
          | .ok none => pure ()
          | .error error =>
              throw (IO.userError s!"the pull after completion reported {error}")
          | .ok (some event) =>
              throw (IO.userError
                s!"the pull after completion produced {describeEvent event}")
          -- The fixture's own receive timeout is 15 s and also ends in exit 0, so this wait is
          -- deliberately shorter: an exit within it cannot be the idle-timeout path.
          match ← peer.waitExit 5000 with
          | some status =>
              expectEq (0 : UInt32) status "the shared TLS peer's exit status"
          | none =>
              throw (IO.userError
                "the shared TLS peer did not exit after the client's close_notify")
    finally
      peer.stop

/-- A close-delimited response (no length, no chunking) completes only when the shared peer's
`close_notify` ends the body, so the head and body are followed by `complete`, no close error, a
terminal stream, and a clean peer exit. -/
def caseHttpsCloseDelimited (env : TlsEnv) : IO Bool :=
  runCase "tls: a close-delimited response completes at the peer's close_notify" do
    let peer ← startTlsPeer env "close-notify"
      (some "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nhello")
    try
      match ← exchange
          { tlsCaFile := some env.ca.toString,
            deadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
          { method := .get, url := tlsUrl peer.port "/close" } with
      | .error error =>
          throw (IO.userError s!"the exchange failed before returning: {error}")
      | .ok stream => do
          let (events, failure) ← collectUntilError stream 32
          match failure with
          | some error => throw (IO.userError s!"the exchange failed: {error}")
          | none => pure ()
          match headOf? events with
          | none =>
              throw (IO.userError s!"no response head arrived ({events.size} events)")
          | some head =>
              expectEq 200 head.status.code "the response status is 200"
          expectBytes "hello".toUTF8 (bodyBytes events)
            "the close-delimited response body"
          expect (lastIsComplete events) "complete is the last event"
          match ← Exchange.closeError? stream with
          | none => pure ()
          | some error => throw (IO.userError s!"the TLS close reported {error}")
          match ← nextEvent stream with
          | .ok none => pure ()
          | .error error =>
              throw (IO.userError s!"the pull after completion reported {error}")
          | .ok (some event) =>
              throw (IO.userError
                s!"the pull after completion produced {describeEvent event}")
          -- Below the fixture's 15 s socket timeout, whose expiry also exits 0.
          match ← peer.waitExit 5000 with
          | some status =>
              expectEq (0 : UInt32) status "the shared TLS peer's exit status"
          | none =>
              throw (IO.userError
                "the shared TLS peer did not exit after the client's close_notify")
    finally
      peer.stop

/-- The shared peer's echo mode returns the request plaintext, so an HTTPS GET makes request
output observable: the engine refuses the echoed request bytes as a protocol failure. A bounded
deadline keeps the case from waiting on a session that never answers. -/
def caseHttpsEchoRequest (env : TlsEnv) : IO Bool :=
  runCase "tls: the echoed request is refused as a protocol failure" do
    let peer ← startTlsPeer env "echo" none
    try
      match ← exchange
          { tlsCaFile := some env.ca.toString,
            deadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
          { method := .get, url := tlsUrl peer.port "/echo" } with
      | .error error =>
          throw (IO.userError s!"the exchange failed before returning: {error}")
      | .ok stream => do
          match ← nextEvent stream with
          | .error (.protocolFailed _) => pure ()
          | .error error =>
              throw (IO.userError
                s!"the first pull reported {error} instead of the engine's protocol failure")
          | .ok none =>
              throw (IO.userError
                "the first pull ended without the echoed request's failure")
          | .ok (some event) =>
              throw (IO.userError
                s!"the first pull produced {describeEvent event} instead of a protocol failure")
          match ← nextEvent stream with
          | .ok none => pure ()
          | .error error =>
              throw (IO.userError s!"the pull after the protocol failure reported {error}")
          | .ok (some event) =>
              throw (IO.userError
                s!"the pull after the protocol failure produced {describeEvent event}")
          -- Below the fixture's 15 s socket timeout, whose expiry also exits 0.
          match ← peer.waitExit 5000 with
          | some status =>
              expectEq (0 : UInt32) status "the shared TLS peer's exit status"
          | none =>
              throw (IO.userError
                "the shared TLS peer did not exit after the client's close_notify")
    finally
      peer.stop

/-- A short Content-Length body over TLS preserves the head and the bytes that arrived, then
reports the session's typed `truncated` and leaves the exchange terminal. -/
def caseHttpsTruncated (env : TlsEnv) : IO Bool :=
  runCase "tls: a short Content-Length body is truncated after its partial bytes" do
    let peer ← startTlsPeer env "truncate" (some shortBodyResponse)
    try
      match ← exchange { tlsCaFile := some env.ca.toString }
          { method := .get, url := tlsUrl peer.port "/short" } with
      | .error error =>
          throw (IO.userError s!"the exchange failed before returning: {error}")
      | .ok stream => do
          let (events, failure) ← collectUntilError stream 32
          match failure with
          | some error =>
              expectEq (Error.tls Tls.Error.truncated) error
                "the session reports the truncated stream"
          | none =>
              throw (IO.userError "the exchange ended without the truncated error")
          match headOf? events with
          | none =>
              throw (IO.userError s!"no response head arrived ({events.size} events)")
          | some head => do
              expectEq 200 head.status.code "the response status is 200"
              expectEq (some "64") (header? head.headers "content-length")
                "Content-Length is reported"
          expectBytes "partial-body".toUTF8 (bodyBytes events)
            "the partial body bytes are preserved"
          match ← nextEvent stream with
          | .ok none => pure ()
          | .error error =>
              throw (IO.userError s!"the pull after the truncated error reported {error}")
          | .ok (some event) =>
              throw (IO.userError
                s!"the pull after the truncated error produced {describeEvent event}")
    finally
      peer.stop

/-- A peer certificate that chains to an authority the client does not trust is refused as
`untrustedCa` before any response is read. The client anchors on a generated but unrelated
authority, so the control does not depend on the platform trust store. -/
def caseHttpsUntrustedCa (env : TlsEnv) : IO Bool :=
  runCase "tls: an untrusted certificate is refused before a response" do
    let peer ← startTlsPeer env "close-notify" (some "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
    try
      match ← exchange { tlsCaFile := some env.unrelatedCa.toString }
          { method := .get, url := tlsUrl peer.port "/untrusted" } with
      | .error error =>
          expectEq (Error.tls Tls.Error.untrustedCa) error
            "the untrusted chain is refused as untrustedCa"
      | .ok _ =>
          throw (IO.userError "the exchange returned a live stream instead of refusing the chain")
    finally
      peer.stop

/-- The client identity is accepted on the early-open route: the strict TLS 1.3 peer requires a
certificate from the generated authority and sends its configured response only after the
handshake verified the presented pair, which the caller observes as a status 200 head followed by
that exact body and no typed error. -/
def caseOpenExchangeMtls (env : TlsEnv) : IO Bool :=
  runCase "tls: a configured client identity is accepted on openExchange" do
    let peer ← startStrictTlsPeer env "close-notify" (some openExchangeMtlsResponse) none
    try
      match ← openExchange
          { tlsCaFile := some env.ca.toString,
            tlsClientCertFile := some env.client.cert.toString,
            tlsClientKeyFile := some env.client.key.toString }
          { method := .get, url := tlsUrl peer.port "/mtls" } with
      | .error error =>
          throw (IO.userError s!"the exchange failed before returning: {error}")
      | .ok stream => do
          let (events, failure) ← collectUntilError stream 16
          match failure with
          | some error =>
              throw (IO.userError s!"the configured identity was not accepted: {error}")
          | none => pure ()
          match headOf? events with
          | none =>
              throw (IO.userError s!"no response head arrived ({events.size} events)")
          | some head =>
              expectEq 200 head.status.code "the response status is 200"
          expectBytes "open-exchange-mtls".toUTF8 (bodyBytes events)
            "the peer's configured response body"
    finally
      peer.stop

/-- The client identity is accepted on the one-shot route: the strict TLS 1.3 peer requires a
certificate from the generated authority and its configured response arrives complete, with no
typed failure at the handshake, write, or response-pull phase. -/
def caseExchangeMtls (env : TlsEnv) : IO Bool :=
  runCase "tls: a one-shot exchange presents the configured client identity" do
    let peer ← startStrictTlsPeer env "close-notify" (some oneShotMtlsResponse) none
    try
      match ← exchange
          { tlsCaFile := some env.ca.toString,
            tlsClientCertFile := some env.client.cert.toString,
            tlsClientKeyFile := some env.client.key.toString,
            deadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
          { method := .get, url := tlsUrl peer.port "/mtls" } with
      | .error error =>
          throw (IO.userError s!"the exchange failed before returning: {error}")
      | .ok stream => do
          let (events, failure) ← collectUntilError stream 16
          match failure with
          | some error =>
              throw (IO.userError s!"the configured identity was not accepted: {error}")
          | none => pure ()
          match headOf? events with
          | none =>
              throw (IO.userError s!"no response head arrived ({events.size} events)")
          | some head =>
              expectEq 200 head.status.code "the response status is 200"
          expectBytes "one-shot-mtls-ok".toUTF8 (bodyBytes events)
            "the peer's configured response body"
          expect (lastIsComplete events) "complete is the last event"
    finally
      peer.stop

/-- The label of the reused-connection identity case. -/
def tlsConnectStartIdentityLabel : String :=
  "tls: a configured client identity is accepted on connect and Connection.start"

/-- The label of the negotiated-h2 one-shot identity-acceptance case. -/
def tlsOneShotH2IdentityLabel : String :=
  "tls: a configured client identity is accepted during negotiated-h2 setup"

/-- The configured identity is accepted on the reused-connection route. `connect` opens the carrier
against the strict TLS 1.3 peer that requires a certificate from the generated authority without
writing a request; the following `Connection.start` reuses that verified session, and the peer's
fixed response arrives with status 200, the expected body, and clean completion. -/
def caseConnectStartMtls (env : TlsEnv) : IO Bool :=
  runCase tlsConnectStartIdentityLabel do
    let peer ← startStrictTlsPeer env "close-notify" (some oneShotMtlsResponse) none
    try
      let config : Config :=
        { tlsCaFile := some env.ca.toString,
          tlsClientCertFile := some env.client.cert.toString,
          tlsClientKeyFile := some env.client.key.toString,
          deadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
      let request : Request := { method := .get, url := tlsUrl peer.port "/mtls" }
      match ← connect config request with
      | .error error =>
          throw (IO.userError s!"connect reported {error} instead of a carrier")
      | .ok connection =>
          match ← Connection.start connection request with
          | .error error =>
              throw (IO.userError
                s!"Connection.start reported {error} instead of a stream")
          | .ok stream => do
              let (events, failure) ← collectUntilError stream 16
              match failure with
              | some error =>
                  throw (IO.userError
                    s!"the configured identity was not accepted: {error}")
              | none => pure ()
              match headOf? events with
              | none =>
                  throw (IO.userError
                    s!"no response head arrived ({events.size} events)")
              | some head =>
                  expectEq 200 head.status.code "the response status is 200"
              expectBytes "one-shot-mtls-ok".toUTF8 (bodyBytes events)
                "the peer's configured response body"
              expect (lastIsComplete events) "complete is the last event"
    finally
      peer.stop

/-- The configured identity is accepted during negotiated-h2 TLS setup on the one-shot route. The
strict TLS 1.3 peer requires a certificate from the generated authority, selects h2, and echoes the
client's plaintext; the first public response pull therefore reports the exact frame-size refusal
the echoed preface produces. The echo only follows a handshake that accepted the identity, but this
is an identity-acceptance witness, not a successful HTTP/2 response contract. -/
def caseOneShotH2Identity (env : TlsEnv) : IO Bool :=
  runCase tlsOneShotH2IdentityLabel do
    let peer ← startStrictTlsPeer env "echo" none (some "h2")
    try
      match ← exchange
          { tlsCaFile := some env.ca.toString,
            tlsClientCertFile := some env.client.cert.toString,
            tlsClientKeyFile := some env.client.key.toString,
            tlsAlpn := #["h2"],
            deadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
          { method := .get, url := tlsUrl peer.port "/mtls" } with
      | .error error =>
          throw (IO.userError
            s!"the exchange reported {error} at its call boundary instead of a stream")
      | .ok stream =>
          let first ← withWatchdog 5000 "the first response pull after the h2 identity handshake"
            (nextEvent stream)
          match first with
          | .error error =>
              expectEq
                (Error.h2 (.protocol (.malformedFrame (.frameTooLarge 0x505249 16384))))
                error
                "the first response pull reports the echoed preface's frame-size refusal"
          | .ok none =>
              throw (IO.userError
                "the first response pull ended without the echoed preface's frame-size refusal")
          | .ok (some event) =>
              throw (IO.userError
                s!"the first response pull produced {describeEvent event} instead of the frame-size refusal")
    finally
      peer.stop

/-- The bytes before the first newline, once one has arrived. -/
def firstLine? (bytes : ByteArray) : Option String :=
  let rec newlineAt (index : Nat) : Option Nat :=
    if index ≥ bytes.size then none
    else if bytes.get! index == 10 then some index
    else newlineAt (index + 1)
  match newlineAt 0 with
  | some position => String.fromUTF8? (bytes.extract 0 position)
  | none => none

/-- The subject a peer's report line carries, when the line is its `client-subject=` form. -/
def parseClientSubject (line : String) : Option String :=
  if line.startsWith "client-subject=" then
    some ((line.drop 15).toString)
  else
    none

/-- Collect the peer's one newline-terminated plaintext report from the public carrier, bounded in
both bytes and reads so a missing report fails the case instead of waiting. -/
def readCarrierLine (carrier : Http.H2.Carrier) : IO String := do
  let mut received : ByteArray := .empty
  let mut finished : Option String := none
  let mut closed := false
  let mut reads : Nat := 0
  while finished.isNone && !closed && reads < 16 do
    match firstLine? received with
    | some line => finished := some line
    | none => do
        reads := reads + 1
        match ← carrier.read 4096 with
        | .error error =>
            throw (IO.userError s!"the carrier read refused the report: {reprStr error}")
        | .ok bytes =>
            if bytes.isEmpty then closed := true
            else received := received ++ bytes
  match finished with
  | some line => pure line
  | none =>
      throw (IO.userError
        (if closed then "the peer's report ended before its newline"
         else s!"the peer's report did not end with a newline after {reads} reads"))

/-- The public h2 carrier presents the exact configured certificate: the strict TLS 1.3 peer
requires the generated authority, selects h2, and reports the subject of the certificate it
verified, which the caller reads over the public carrier and compares with the subject of the
certificate assigned to the config. -/
def caseH2CarrierClientSubject (env : TlsEnv) : IO Bool :=
  runCase "tls: the h2 carrier presents the configured client certificate" do
    let peer ← startStrictTlsPeer env "report-subject" none (some "h2")
    try
      match ← H2Carrier.connect
          { tlsCaFile := some env.ca.toString,
            tlsClientCertFile := some env.client.cert.toString,
            tlsClientKeyFile := some env.client.key.toString }
          { method := .get, url := tlsUrl peer.port "/h2" } with
      | .error error =>
          throw (IO.userError s!"the h2 carrier was refused: {toString error}")
      | .ok carrier => do
          let line ← readCarrierLine (H2Carrier.carrier carrier)
          match parseClientSubject line with
          | none =>
              throw (IO.userError
                s!"the peer's report carried no client subject: {reprStr line}")
          | some observed =>
              expectEq env.client.subject observed
                "the reported subject is the configured certificate's subject"
    finally
      peer.stop

/-! ## TLS 1.3 post-handshake authentication -/

/-- The label of the configured-identity post-handshake authentication case. -/
def phaAfterDataIdentityLabel : String :=
  "tls: a configured identity completes post-handshake authentication after the request bytes"

/-- The label of the missing-identity post-handshake authentication case. -/
def phaAfterDataNoIdentityLabel : String :=
  "tls: omitting the client identity reports the post-handshake missing-identity refusal"

/-- The label of the paired enabled/default-off post-handshake status control. -/
def phaStatusControlLabel : String :=
  "tls: the h2 carrier advertises post-handshake authentication only when it is enabled"

/-- The one request both after-data cases send. The peer compares these exact bytes before it
requests the post-handshake identity, so both cases derive their `--plaintext` from this value. -/
def phaAfterDataRequest (port : Nat) : Request :=
  { method := .get, url := tlsUrl port "/pha-after-data" }

/-- The exact complete serialized request the one-shot `exchange` writes for `request`: the same
renderer and connection mode the exchange uses, so the peer's expected bytes cannot drift from
the bytes the caller sends. -/
def renderRequestPlaintext (request : Request) : IO String := do
  match renderRequestHead request .closing with
  | .error error =>
      throw (IO.userError s!"the request head was refused: {reprStr error}")
  | .ok bytes =>
      match String.fromUTF8? bytes with
      | some text => pure text
      | none => throw (IO.userError "the serialized request is not valid UTF-8")

/-- A loopback port that was free a moment ago: the pinned peer binds an ephemeral port, reports
it, and is reaped so the port is released for the after-data peer that must already know its
port when it is started. The pinned API exposes no listener close, so the peer itself is the
probe. -/
def chooseFreePort (env : TlsEnv) : IO Nat := do
  let probe ← startPeer env.peer.toString #[
    "--port", "0",
    "--cert", env.cert.toString,
    "--key", env.key.toString,
    "--mode", "echo"] parseTlsReadiness
  probe.stop
  pure probe.port

/-- Start the pinned peer in `pha-after-data` mode at exactly `port`, with the exact request bytes
as its expected plaintext. It requires TLS 1.3 and a client certificate issued by the generated
authority, and selects no ALPN, matching the one-shot `exchange`. -/
def startPhaAfterDataPeer (env : TlsEnv) (port : Nat) (plaintext : String) : IO Peer :=
  startPeer env.peer.toString #[
    "--port", toString port,
    "--cert", env.cert.toString,
    "--key", env.key.toString,
    "--mode", "pha-after-data",
    "--min-proto", "tls1.3",
    "--max-proto", "tls1.3",
    "--require-client-cert", env.ca.toString,
    "--plaintext", plaintext] parseTlsReadiness

/-- Start the after-data peer on a freshly chosen free port, rebuilding the exact request bytes
for that port on every attempt. A peer that lost the bind race exits without a readiness line;
`startPeer` reaps it, and the next attempt chooses another port and rebuilds the bytes. -/
partial def startPhaAfterDataPeerAtFreePort (env : TlsEnv) (attempts : Nat) :
    IO (Peer × Request) := do
  if attempts == 0 then
    throw (IO.userError "the pinned peer could not bind a freshly chosen loopback port")
  let port ← chooseFreePort env
  let request := phaAfterDataRequest port
  let plaintext ← renderRequestPlaintext request
  try
    let peer ← startPhaAfterDataPeer env port plaintext
    pure (peer, request)
  catch error =>
    if attempts == 1 then throw error
    else startPhaAfterDataPeerAtFreePort env (attempts - 1)

/-- The configured client identity services a TLS 1.3 CertificateRequest after the peer has read
and compared the exact request bytes. The peer then sends its raw `request-hex` and
`client-subject` report as plaintext; the HTTP engine refuses that non-HTTP input, so the first
public event result is exactly the typed protocol failure. The peer is only required to terminate;
its exit status is not identity evidence. -/
def casePhaAfterDataIdentity (env : TlsEnv) : IO Bool :=
  runCase phaAfterDataIdentityLabel do
    let (peer, request) ← startPhaAfterDataPeerAtFreePort env 5
    try
      match ← exchange
          { tlsCaFile := some env.ca.toString,
            tlsClientCertFile := some env.client.cert.toString,
            tlsClientKeyFile := some env.client.key.toString,
            tlsPostHandshakeAuth := true,
            deadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
          request with
      | .error error =>
          throw (IO.userError
            s!"the exchange reported {error} at its call boundary instead of a stream")
      | .ok stream =>
          let first ← withWatchdog 10000
            "the first response pull after post-handshake authentication" (nextEvent stream)
          match first with
          | .error (.protocolFailed _) => pure ()
          | .error error =>
              throw (IO.userError
                s!"the first response pull reported {error} instead of the protocol failure")
          | .ok none =>
              throw (IO.userError
                "the first response pull ended without the raw report's protocol failure")
          | .ok (some event) =>
              throw (IO.userError
                s!"the first response pull produced {describeEvent event} instead of the protocol failure")
      match ← peer.waitExit 5000 with
      | some _ => pure ()
      | none =>
          throw (IO.userError "the pha-after-data peer did not terminate after its report")
    finally
      peer.stop

/-- The same request, peer mode and chosen-port procedure as the configured-identity case, but
with neither client identity field set. The client advertises post-handshake authentication, the
peer requests an identity after comparing the exact request bytes, and the first public event
result is exactly the typed missing-identity refusal from the peer's `certificate_required` alert.
The peer sends no report, is only required to terminate, and its exit status is not evidence. -/
def casePhaAfterDataNoIdentity (env : TlsEnv) : IO Bool :=
  runCase phaAfterDataNoIdentityLabel do
    let (peer, request) ← startPhaAfterDataPeerAtFreePort env 5
    try
      match ← exchange
          { tlsCaFile := some env.ca.toString,
            tlsPostHandshakeAuth := true,
            deadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
          request with
      | .error error =>
          throw (IO.userError
            s!"the exchange reported {error} at its call boundary instead of a stream")
      | .ok stream =>
          let first ← withWatchdog 10000
            "the first response pull after the post-handshake identity request" (nextEvent stream)
          match first with
          | .error error =>
              expectEq (Error.tls Tls.Error.clientIdentityRequired) error
                "the first response pull reports the post-handshake missing-identity alert"
          | .ok none =>
              throw (IO.userError
                "the first response pull ended without the missing-identity refusal")
          | .ok (some event) =>
              throw (IO.userError
                s!"the first response pull produced {describeEvent event} instead of the refusal")
      match ← peer.waitExit 5000 with
      | some _ => pure ()
      | none =>
          throw (IO.userError "the pha-after-data peer did not terminate after its refusal")
    finally
      peer.stop

/-- Split one newline-terminated line off the front of `bytes`, with the bytes after its newline. -/
def takeLine? (bytes : ByteArray) : Option (String × ByteArray) :=
  let rec newlineAt (index : Nat) : Option Nat :=
    if index ≥ bytes.size then none
    else if bytes.get! index == 10 then some index
    else newlineAt (index + 1)
  match newlineAt 0 with
  | some position =>
      some (String.fromUTF8? (bytes.extract 0 position) |>.getD "",
        bytes.extract (position + 1) bytes.size)
  | none => none

/-- One `key=value` report field, split at the first `=`. -/
def reportField? (line : String) : Option (String × String) :=
  match line.splitOn "=" with
  | [] => none
  | [_] => none
  | key :: value :: rest => some (key, String.intercalate "=" (value :: rest))

/-- Read report lines from the public carrier until every requested key has arrived, keeping only
those keyed fields and stopping as soon as they are in hand. A later field is neither waited for
nor inspected. -/
partial def readCarrierFields (carrier : Http.H2.Carrier) (wanted : Array String)
    (found : Array (String × String)) (pending : ByteArray) (reads : Nat) :
    IO (Array (String × String)) := do
  if wanted.all (fun key => found.any (fun field => field.1 == key)) then
    return found
  else
    match takeLine? pending with
    | some (line, rest) =>
        let found :=
          match reportField? line with
          | some field => if wanted.contains field.1 then found.push field else found
          | none => found
        readCarrierFields carrier wanted found rest reads
    | none =>
        if reads == 0 then
          throw (IO.userError
            "the peer's status report ended before every requested field arrived")
        else
          match ← carrier.read 4096 with
          | .error error =>
              throw (IO.userError
                s!"the carrier read refused the status report: {reprStr error}")
          | .ok bytes =>
              if bytes.isEmpty then
                throw (IO.userError
                  "the peer's status report ended before every requested field arrived")
              else
                readCarrierFields carrier wanted found (pending ++ bytes) (reads - 1)

/-- Assert one keyed field of the report the same carrier invocation produced. -/
def expectReportField (fields : Array (String × String)) (key expected detail : String) :
    IO Unit :=
  match fields.find? (fun field => field.1 == key) with
  | some field => expectEq expected field.2 detail
  | none =>
      throw (IO.userError s!"{detail}: the peer's report carried no {key} field")

/-- Run one `pha-status` dialog over the public h2 carrier: the strict TLS 1.3 peer requires the
generated authority, selects h2, and reports the ClientHello's post-handshake extension and the
result of its own post-handshake identity request. `enabled` is the only config difference
between the paired invocations. Only the two named fields are read; the peer is required to
terminate, and its exit status is not used as evidence. -/
def phaStatusFields (env : TlsEnv) (enabled : Bool) : IO (Array (String × String)) := do
  let peer ← startStrictTlsPeer env "pha-status" none (some "h2")
  try
    match ← H2Carrier.connect
        { tlsCaFile := some env.ca.toString,
          tlsClientCertFile := some env.client.cert.toString,
          tlsClientKeyFile := some env.client.key.toString,
          tlsAlpn := #["h2"],
          tlsPostHandshakeAuth := enabled,
          deadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
        { method := .get, url := tlsUrl peer.port "/pha-status" } with
    | .error error =>
        throw (IO.userError s!"the h2 carrier was refused: {toString error}")
    | .ok carrier => do
        let fields ← readCarrierFields (H2Carrier.carrier carrier)
          #["extension", "pha-result"] #[] .empty 16
        match ← peer.waitExit 5000 with
        | some _ => pure ()
        | none =>
            throw (IO.userError "the pha-status peer did not terminate after its report")
        pure fields
  finally
    peer.stop

/-- One run presents the paired status dialogs from the same detector: the enabled invocation's
ClientHello must advertise post-handshake authentication and its identity request must succeed,
and the default-false invocation's ClientHello must omit the extension and its request must be
refused as exactly the missing extension. The raw fields are the whole assertion; the peer's
`client-subject` line is neither read as a field nor asserted. -/
def casePhaStatusControl (env : TlsEnv) : IO Bool :=
  runCase phaStatusControlLabel do
    let enabled ← phaStatusFields env true
    expectReportField enabled "extension" "present"
      "the enabled invocation's ClientHello advertises post_handshake_auth"
    expectReportField enabled "pha-result" "ok"
      "the enabled invocation's post-handshake identity request succeeds"
    let disabled ← phaStatusFields env false
    expectReportField disabled "extension" "absent"
      "the default-false invocation's ClientHello omits post_handshake_auth"
    expectReportField disabled "pha-result" "SSL_R_EXTENSION_NOT_RECEIVED"
      "the default-false invocation's request is refused as the missing extension"

/-- A request body source that yields `pieceSize`-byte pieces until `total` bytes. Only the piece
being written is allocated, so the 64 MiB body is produced incrementally. -/
def generatedBodySource (total pieceSize : Nat) : BodySource :=
  { length := some total
    openReader := do
      let sent ← IO.mkRef (0 : Nat)
      let full := ByteArray.mk (Array.replicate pieceSize (0x78 : UInt8))
      pure {
        next := do
          let already ← sent.get
          if already ≥ total then
            pure .end
          else do
            let remaining := total - already
            let count := min pieceSize remaining
            sent.set (already + count)
            if count == pieceSize then
              pure (.piece full)
            else
              pure (.piece (ByteArray.mk (Array.replicate count (0x78 : UInt8)))) } }

/-- The labels of the two bounded missing-identity controls. -/
def tlsDeliveredAlertLabel : String :=
  "tls: a readable missing-identity alert is refused on the first response pull"

def tlsResetNoReadableAlertLabel : String :=
  "tls: a reset during request writing with no readable TLS alert preserves the call-boundary send failure"

/-- A strict TLS 1.3 peer that requires a client certificate refuses a session that presents no
identity, sends the fatal `certificate_required` alert, and keeps the connection open. The
one-shot exchange therefore completes its request write and returns a stream, whose first public
response pull observes exactly the typed missing-identity refusal and no response event. -/
def caseDeliveredIdentityAlert (env : TlsEnv) (peerExecutable : System.FilePath) : IO Bool :=
  runCase tlsDeliveredAlertLabel do
    let peer ← startMtlsRefusalPeer env peerExecutable "delivered-alert"
    try
      match ← exchange
          { tlsCaFile := some env.ca.toString,
            deadline := some (Std.Time.Millisecond.Offset.ofNat 5000) }
          { method := .get, url := tlsUrl peer.port "/mtls" } with
      | .error error =>
          throw (IO.userError
            s!"the exchange reported {error} at its call boundary instead of a stream")
      | .ok stream =>
          let first ← withWatchdog 5000 "the first response pull after a readable alert"
            (nextEvent stream)
          match first with
          | .error error =>
              expectEq (Error.tls Tls.Error.clientIdentityRequired) error
                "the first response pull reports the readable missing-identity alert"
          | .ok none =>
              throw (IO.userError
                "the first response pull ended without the missing-identity refusal")
          | .ok (some event) =>
              throw (IO.userError
                s!"the first response pull produced {describeEvent event} instead of the refusal")
    finally
      peer.stop

/-- A peer that completes TLS 1.3 without requesting a client identity, reads positive request
ciphertext, and then resets the connection during request writing leaves no readable TLS alert.
The one-shot exchange reports the existing call-boundary `Error.sendFailed` and returns no stream,
and the peer exits 0 only after it read at least one request-ciphertext byte before issuing the
abortive reset. This demonstrates the fallback for that reset condition; it does not demonstrate
a `certificate_required` identity alert being emitted and then lost. -/
def caseResetNoReadableAlert (env : TlsEnv) (peerExecutable : System.FilePath) : IO Bool :=
  runCase tlsResetNoReadableAlertLabel do
    let peer ← startMtlsRefusalPeer env peerExecutable "reset-during-write"
    try
      let request : Request := {
        method := .post,
        url := tlsUrl peer.port "/mtls",
        bodySource := some (generatedBodySource (64 * 1024 * 1024) 65536) }
      let outcome ← withWatchdog 20000 "the reset-during-write exchange" do
        exchange
          { tlsCaFile := some env.ca.toString,
            deadline := some (Std.Time.Millisecond.Offset.ofNat 10000) }
          request
      match outcome with
      | .error (.sendFailed _) => pure ()
      | .error error =>
          throw (IO.userError
            s!"the exchange reported {error} instead of the call-boundary send failure")
      | .ok _ =>
          throw (IO.userError
            "the exchange returned a stream instead of the call-boundary send failure")
      -- The peer exits 0 only after it read request ciphertext and issued the abortive reset, so
      -- this binds the send failure to a request write that was actually in flight.
      match ← peer.waitExit 5000 with
      | some status =>
          expectEq (0 : UInt32) status "the reset-during-write peer's exit status"
      | none =>
          throw (IO.userError
            "the reset-during-write peer did not exit after the request write failed")
    finally
      peer.stop

/-- A valid client certificate paired with a different valid private key is refused during TLS
session setup: the call returns exactly the typed key-check refusal and no stream, so no HTTP
request byte is written. -/
def caseMismatchedClientKey (env : TlsEnv) : IO Bool :=
  runCase "tls: a client key that does not match the certificate is refused" do
    let peer ← startStrictTlsPeer env "close-notify" (some emptyResponse) none
    try
      match ← exchange
          { tlsCaFile := some env.ca.toString,
            tlsClientCertFile := some env.client.cert.toString,
            tlsClientKeyFile := some env.client.mismatchedKey.toString }
          { method := .get, url := tlsUrl peer.port "/mtls" } with
      | .error error =>
          expectEq (Error.tls Tls.Error.clientKeyCheck) error
            "the mismatched key is refused as clientKeyCheck"
      | .ok _ =>
          throw (IO.userError
            "the exchange returned a live stream instead of refusing the mismatched key")
    finally
      peer.stop

/-- Exactly one member of the identity pair is refused during TLS session setup: each orientation
is a public `exchange` call against its own strict peer, and each returns exactly the typed setup
refusal and no stream, before the handshake or any HTTP request byte. -/
def caseIncompleteClientIdentity (env : TlsEnv) : IO Bool :=
  runCase "tls: an incomplete client identity pair is refused during setup" do
    let attempt (cert key : Option String) (detail : String) : IO Unit := do
      let peer ← startStrictTlsPeer env "close-notify" (some emptyResponse) none
      try
        match ← exchange
            { tlsCaFile := some env.ca.toString,
              tlsClientCertFile := cert,
              tlsClientKeyFile := key }
            { method := .get, url := tlsUrl peer.port "/mtls" } with
        | .error error => expectEq (Error.tls Tls.Error.setup) error detail
        | .ok _ =>
            throw (IO.userError s!"{detail}: the exchange returned a live stream")
      finally
        peer.stop
    attempt (some env.client.cert.toString) none "certificate path only"
    attempt none (some env.client.key.toString) "key path only"

/-- The clean tuple the strict no-read peer prints after the client's `close_notify` reached it:
a zero read, `SSL_ERROR_ZERO_RETURN` (6), and `SSL_RECEIVED_SHUTDOWN` set. This is the exact tuple
observed by both the explicit-close control and the released stall target, each with exit 0. -/
def tlsCleanCloseResult : String :=
  "RESULT read=0 ssl_error=6 received_shutdown=1"

/-- Start one strict no-read TLS peer compiled from `check/TlsStallPeer.c`. -/
def startTlsStallPeer (env : TlsEnv) (executable : String) : IO ProbePeer :=
  startProbePeer executable
    #["--port", "0", "--cert", env.cert.toString, "--key", env.key.toString]
    parseHttpReadiness

/-- Run one bounded body against a fresh strict no-read peer, then reap it. A body failure is
reported after the peer is stopped; a successful body still fails if the peer was not reaped
within its bound. -/
def withTlsStallPeer (env : TlsEnv) (executable : System.FilePath)
    (body : ProbePeer → IO Unit) : IO Unit := do
  let peer ← startTlsStallPeer env executable.toString
  let bodyError ←
    try
      body peer
      pure (none : Option IO.Error)
    catch e => pure (some e)
  match bodyError with
  | some error => do
      let _ ← peer.stop
      throw error
  | none => expect (← peer.stop) "the TLS stall peer was reaped within its bound"

/-- The affirmative control for the stall case's strict detector: explicitly closing an unpulled
TLS exchange sends the client's `close_notify`, after which the same no-read peer drains to the
clean tuple and exits 0. The exchange, the explicit close, its peer drain and the peer reap each
have their own real-clock bound. -/
def runTlsCloseControl (env : TlsEnv) (executable : System.FilePath) : IO Unit :=
  withTlsStallPeer env executable fun peer => do
    let stream ← withWatchdog 3000 "the explicit-close control exchange" do
      match ← exchange { tlsCaFile := some env.ca.toString }
          { method := .get, url := tlsUrl peer.port "/control" } with
      | .error error =>
          throw (IO.userError
            s!"the explicit-close control exchange failed before returning: {error}")
      | .ok stream => pure stream
    let _ ← readLineWithin peer.stdout 3000 "the control peer's READY line"
    let _ ← readLineWithin peer.stdout 3000 "the control peer's DATA line"
    withWatchdog 3000 "the control's Exchange.close" do
      match ← Exchange.close stream with
      | .error error =>
          throw (IO.userError s!"the explicit close was refused: {error}")
      | .ok none => pure ()
      | .ok (some error) =>
          throw (IO.userError s!"the explicit close reported {error}")
    peer.stdin.putStr "RELEASE\n"
    peer.stdin.flush
    let result ← readLineWithin peer.stdout 3000 "the control peer's result line"
    expectEq tlsCleanCloseResult result
      "the same strict detector observed the client's close_notify"
    match ← peer.waitExit 3000 with
    | some status =>
        expectEq (0 : UInt32) status "the clean-close control peer's exit status"
    | none =>
        throw (IO.userError "the clean-close control peer did not exit within 3000 ms")

/-- The target: a streamed 64 MiB request write must keep the exchange task pending past its 1 s
deadline, and after the peer is released the exchange must report the typed `Error.deadlineExpired`
within 15 s while the strict peer reports the exact clean-close tuple and exits 0. The deadline is
observed at the next phase boundary after the blocked native write returns; the error path closes
the carrier through `Tls.Session.shutdown`, which queues and sends `close_notify` on the at-rest
session. READY, DATA, the deadline observation, the released result and the peer reap each have
their own real-clock bound. -/
def runTlsWriteStallTarget (env : TlsEnv) (executable : System.FilePath) : IO Unit :=
  withTlsStallPeer env executable fun peer => do
    let total := 64 * 1024 * 1024
    let request : Request := {
      method := .post,
      url := tlsUrl peer.port "/stall",
      bodySource := some (generatedBodySource total 65536) }
    let started ← IO.monoMsNow
    let task ← IO.asTask (exchange
      { tlsCaFile := some env.ca.toString,
        deadline := some (Std.Time.Millisecond.Offset.ofNat 1000) }
      request)
    let _ ← readLineWithin peer.stdout 3000 "the TLS stall peer's READY line"
    let dataDeadline := started + 3000
    let dataBudget ← do
      let now ← IO.monoMsNow
      pure (if now < dataDeadline then dataDeadline - now else 0)
    let _ ← readLineWithin peer.stdout dataBudget "the TLS stall peer's DATA line"
    -- The exchange started before the peer could observe request ciphertext, so waiting past
    -- `dataAt + 1200` is past the exchange's own 1 s deadline even when the task began a
    -- little after `started`.
    let dataAt ← IO.monoMsNow
    let pastDeadline := dataAt + 1200
    withWatchdog 3000 "the deadline observation" do
      let now ← IO.monoMsNow
      if now < pastDeadline then IO.sleep (UInt32.ofNat (pastDeadline - now))
    match ← IO.getTaskState task with
    | .finished => do
        let outcome ← IO.wait task
        let detail ←
          match outcome with
          | .error error => pure s!"the exchange task failed: {error}"
          | .ok (.error error) => pure s!"the exchange returned {error}"
          | .ok (.ok _) => pure "the exchange returned a live exchange"
        throw (IO.userError
          s!"the exchange finished before the peer was released: {detail}")
    | _ => pure ()
    peer.stdin.putStr "RELEASE\n"
    peer.stdin.flush
    let released ← withWatchdog 15000 "the released exchange result" (do
      match ← IO.wait task with
      | .error error => throw error
      | .ok result => pure result)
    match released with
    | .error error =>
        expectEq Error.deadlineExpired error
          "the released exchange reports the expired deadline"
    | .ok _ =>
        throw (IO.userError
          "the released exchange returned a live exchange instead of the typed deadline")
    let result ← readLineWithin peer.stdout 3000 "the stalled peer's result line"
    expectEq tlsCleanCloseResult result
      "the strict peer observed the exact clean client shutdown after the deadline"
    match ← peer.waitExit 3000 with
    | some status =>
        expectEq (0 : UInt32) status
          "the stalled peer's exit status (accepted only with the exact clean tuple)"
    | none =>
        throw (IO.userError "the TLS stall peer did not exit within 3000 ms")

/-- The label of the strict-peer explicit-close control. -/
def tlsCloseControlLabel : String :=
  "tls: an explicit Exchange.close delivers close_notify to the strict peer"

/-- The label of the stalled-write target and its exact clean-close result. -/
def tlsStallTargetLabel : String :=
  "tls: a stalled request write outlasts the deadline and the released exchange reports the typed deadline"

/-- Compile the tracked strict no-read peer once for this run's control and target, or report why
it could not be prepared. -/
def prepareTlsStallPeer (dir : System.FilePath) : IO (Except String System.FilePath) := do
  let source := "check/TlsStallPeer.c"
  if !(← System.FilePath.pathExists source) then
    return .error s!"the TLS stall peer source is missing at {source}"
  let executable := dir / "tls-stall-peer"
  try
    runTool "cc" #["-O2", "-Wall", "-Wextra", "-o", executable.toString, source,
      "-lssl", "-lcrypto"]
    pure (.ok executable)
  catch e =>
    pure (.error s!"the TLS stall peer did not build: {e}")

/-- A TLS peer that completes the handshake and then does not read, compiled once and driven twice
through the same strict detector. The explicit-close control must deliver the client's
`close_notify` and observe the clean tuple with exit 0. The streamed 64 MiB write target must stay
pending past the 1 s deadline, then report the typed `Error.deadlineExpired` within 15 s while the
peer observes the same clean tuple and exits 0; the exit is accepted only with that tuple, never
as a generic nonzero status. The documented limit is that an in-flight native write cannot be
cancelled, so the exchange remains pending past the deadline until the peer releases the read
side; the next phase boundary then observes the deadline, and the error close calls
`Tls.Session.shutdown` on the at-rest session, which queues and sends `close_notify` before the
socket write-side shutdown. Each phase has its own real-clock bound, and a missed bound is a
failure, never a pass. -/
def caseTlsWriteStall (dir : System.FilePath) (env : TlsEnv) : IO Bool := do
  match ← prepareTlsStallPeer dir with
  | .error detail => do
      let control ← failCase tlsCloseControlLabel detail
      let target ← failCase tlsStallTargetLabel detail
      pure (control && target)
  | .ok executable => do
      let control ← runCase tlsCloseControlLabel do
        runTlsCloseControl env executable
      let target ← runCase tlsStallTargetLabel do
        runTlsWriteStallTarget env executable
      pure (control && target)

def tlsCaseLabels : Array String := #[
  "tls: a chunked response with a trailer completes and the shared peer exits 0",
  "tls: a close-delimited response completes at the peer's close_notify",
  "tls: the echoed request is refused as a protocol failure",
  "tls: a short Content-Length body is truncated after its partial bytes",
  "tls: an untrusted certificate is refused before a response",
  tlsCloseControlLabel,
  tlsStallTargetLabel,
  "tls: a configured client identity is accepted on openExchange",
  "tls: a one-shot exchange presents the configured client identity",
  tlsConnectStartIdentityLabel,
  tlsOneShotH2IdentityLabel,
  "tls: the h2 carrier presents the configured client certificate",
  tlsDeliveredAlertLabel,
  tlsResetNoReadableAlertLabel,
  "tls: a client key that does not match the certificate is refused",
  "tls: an incomplete client identity pair is refused during setup",
  phaAfterDataIdentityLabel,
  phaAfterDataNoIdentityLabel,
  phaStatusControlLabel]

def abandonmentCaseLabels : Array String := #[
  "retention: an unpulled retained exchange keeps the peer read side OPEN",
  "retention: an explicit Exchange.close makes the same peer detector report EOF"]

/-- Compile the tracked abandonment peer into `dir` and run the retention target and its explicit
close control. A missing source or a failed compile is reported as a failure of both cases. -/
def runAbandonmentCases (dir : System.FilePath) : IO Bool := do
  let source := "check/abandonment-peer.c"
  if !(← System.FilePath.pathExists source) then do
    let detail := s!"the abandonment peer source is missing at {source}"
    let mut ok := true
    for label in abandonmentCaseLabels do
      ok := (← failCase label detail) && ok
    pure ok
  else
    try
      let executable := dir / "abandonment-peer"
      runTool "cc" #["-O2", "-std=c11", "-Wall", "-Wextra", "-o",
        executable.toString, source]
      let mut ok := true
      ok := (← caseRetainedOpen executable.toString) && ok
      ok := (← caseExplicitCloseEof executable.toString) && ok
      pure ok
    catch e => do
      let detail := s!"abandonment peer setup failed: {e}"
      let mut ok := true
      for label in abandonmentCaseLabels do
        ok := (← failCase label detail) && ok
      pure ok

/-- The labels reported when setup fails under a selector. -/
def selectorLabels (selector : Option String) : Array String :=
  match selector with
  | none => tlsCaseLabels
  | some "c5-delivered-alert" => #[tlsDeliveredAlertLabel]
  | some "c5-reset-no-readable-alert" => #[tlsResetNoReadableAlertLabel]
  | some "c11-connect-start-identity" => #[tlsConnectStartIdentityLabel]
  | some "c12-one-shot-h2-identity" => #[tlsOneShotH2IdentityLabel]
  | some "pha-after-data-identity" => #[phaAfterDataIdentityLabel]
  | some "pha-after-data-no-identity" => #[phaAfterDataNoIdentityLabel]
  | some "pha-status-control" => #[phaStatusControlLabel]
  | some name => #[s!"runtime case {name}"]

/-- Whether the optional selector admits the named control. -/
def selectorAdmits (selector : Option String) (name : String) : Bool :=
  match selector with
  | none => true
  | some selected => selected == name

/-- Set up the shared peer once, then run the TLS cases. A missing fixture or a failed setup is
reported as a failure of every TLS case that depends on it. The third peer executable is the
mTLS refusal peer's own binary; when it is absent, the tracked source is compiled into
`dir`. The selector runs one named control only. -/
def runTlsCases (dir : System.FilePath) (source : String)
    (mtlsPeer? : Option System.FilePath) (selector : Option String) : IO Bool := do
  if !(← System.FilePath.pathExists source) then do
    let detail := s!"the shared TLS peer source is missing at {source}"
    let mut ok := true
    for label in selectorLabels selector do
      ok := (← failCase label detail) && ok
    pure ok
  else
    try
      let env ← setupTls dir source
      let mtlsPeer ←
        match mtlsPeer? with
        | some executable => pure executable
        | none => do
            let peerSource := "check/MtlsRefusalPeer.c"
            if !(← System.FilePath.pathExists peerSource) then
              throw (IO.userError
                s!"the mTLS refusal peer source is missing at {peerSource}")
            let executable := dir / "mtls-refusal-peer"
            runTool "cc" #["-O2", "-std=c11", "-Wall", "-Wextra", "-o",
              executable.toString, peerSource, "-lssl", "-lcrypto"]
            pure executable
      let mut ok := true
      if selectorAdmits selector "all" then do
        ok := (← caseHttpsChunked env) && ok
        ok := (← caseHttpsCloseDelimited env) && ok
        ok := (← caseHttpsEchoRequest env) && ok
        ok := (← caseHttpsTruncated env) && ok
        ok := (← caseHttpsUntrustedCa env) && ok
        ok := (← caseTlsWriteStall dir env) && ok
        ok := (← caseOpenExchangeMtls env) && ok
        ok := (← caseExchangeMtls env) && ok
        ok := (← caseH2CarrierClientSubject env) && ok
        ok := (← casePhaAfterDataIdentity env) && ok
        ok := (← casePhaAfterDataNoIdentity env) && ok
        ok := (← casePhaStatusControl env) && ok
        ok := (← caseMismatchedClientKey env) && ok
        ok := (← caseIncompleteClientIdentity env) && ok
      if selectorAdmits selector "c5-delivered-alert" then
        ok := (← caseDeliveredIdentityAlert env mtlsPeer) && ok
      if selectorAdmits selector "c5-reset-no-readable-alert" then
        ok := (← caseResetNoReadableAlert env mtlsPeer) && ok
      if selectorAdmits selector "c11-connect-start-identity" then
        ok := (← caseConnectStartMtls env) && ok
      if selectorAdmits selector "c12-one-shot-h2-identity" then
        ok := (← caseOneShotH2Identity env) && ok
      if selectorAdmits selector "pha-after-data-identity" then
        ok := (← casePhaAfterDataIdentity env) && ok
      if selectorAdmits selector "pha-after-data-no-identity" then
        ok := (← casePhaAfterDataNoIdentity env) && ok
      if selectorAdmits selector "pha-status-control" then
        ok := (← casePhaStatusControl env) && ok
      pure ok
    catch e => do
      let detail := s!"TLS setup failed: {e}"
      let mut ok := true
      for label in selectorLabels selector do
        ok := (← failCase label detail) && ok
      pure ok

/-! ## Entry point -/

def withTempDir (body : System.FilePath → IO Bool) : IO Bool := do
  let dir ← IO.FS.createTempDir
  let ok ←
    try
      body dir
    catch e => do
      IO.println s!"FAIL runtime: {e}"
      pure false
  try IO.FS.removeDirAll dir catch _ => pure ()
  pure ok

/-- Split an optional `--case <name>` selector out of the argument list, keeping the positional
paths in order. -/
def splitSelector (args : List String) : Except String (Option String × List String) :=
  let rec go (remaining positional : List String) (selected : Option String) :
      Except String (Option String × List String) :=
    match remaining with
    | [] => .ok (selected, positional.reverse)
    | "--case" :: [] => .error "the --case option needs a value"
    | "--case" :: name :: tail => go tail positional (some name)
    | flag :: tail =>
        if flag.startsWith "--" then .error s!"unknown option {flag}"
        else go tail (flag :: positional) selected
  go args [] none

/-- Whether the named selector exists. -/
def caseSelectorKnown : Option String → Bool
  | none => true
  | some "c5-delivered-alert" => true
  | some "c5-reset-no-readable-alert" => true
  | some "c11-connect-start-identity" => true
  | some "c12-one-shot-h2-identity" => true
  | some "pha-after-data-identity" => true
  | some "pha-after-data-no-identity" => true
  | some "pha-status-control" => true
  | some _ => false

def runCases (selector : Option String) (positional : List String) : IO UInt32 := do
  let peerExecutable ←
    match positional with
    | executable :: _ => pure executable
    | [] =>
        match ← IO.getEnv "TRANSPORT_STD_RUNTIME_PEER" with
        | some executable => pure executable
        | none => pure "peer/transport-std-runtime-peer"
  let tlsSource ←
    match positional with
    | _ :: source :: _ => pure source
    | _ =>
        match ← IO.getEnv "SC_TLS_BRIDGE_PEER_C" with
        | some source => pure source
        | none => pure ".lake/packages/sc_tls/fixtures/bridge/peer.c"
  let mtlsPeer? ←
    match positional with
    | _ :: _ :: executable :: _ => pure (some executable)
    | _ => pure none
  let mut ok := true
  if selector.isNone then do
    if !(← System.FilePath.pathExists peerExecutable) then do
      IO.println
        s!"FAIL runtime: the loopback peer executable is missing at {peerExecutable}"
      IO.println
        s!"     build it with: cc -O2 -std=c11 -Wall -Wextra -o {peerExecutable} peer/runtime-peer.c"
      ok := false
    else do
      ok := (← caseDeadlineParked peerExecutable) && ok
      ok := (← caseDeadlineMidBody peerExecutable) && ok
      ok := (← caseCancelParked peerExecutable) && ok
      ok := (← caseCancelBoundary peerExecutable) && ok
      ok := (← caseControl peerExecutable) && ok
    ok := (← withTempDir fun dir => runAbandonmentCases dir) && ok
    ok := (← caseConnectContinuation) && ok
  ok := (← withTempDir fun dir => runTlsCases dir tlsSource mtlsPeer? selector) && ok
  IO.println (if ok then
    "PASS transport-std-runtime: all cases passed"
  else
    "FAIL transport-std-runtime: one or more cases failed")
  pure (if ok then 0 else 1)

def run (args : List String) : IO UInt32 := do
  match splitSelector args with
  | .error detail => do
      IO.println s!"FAIL runtime: {detail}"
      pure 1
  | .ok (selector, positional) =>
      if caseSelectorKnown selector then
        runCases selector positional
      else do
        IO.println "FAIL runtime: unknown --case selector"
        pure 1

end RuntimeCheck

def main (args : List String) : IO UInt32 := RuntimeCheck.run args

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

  The TLS cases drive the pinned dependency's own peer fixture
  (`.lake/packages/sc_tls/fixtures/bridge/peer.c`) with credentials generated under a temporary
  directory by the OpenSSL recipe the dependency's harness uses. The shared peer source is an
  external input: it is compiled under the temporary directory and never copied into this package.

  The parked-read cases exercise the read race only. The phase-boundary case observes the same
  signal where no read is parked yet. These cases do not exercise the carrier-setup bound:
  `exchange` and `connect` bound how long the caller waits for name resolution and connect, but
  the native operation is not interrupted, and a write already in flight is still not
  preemptible, so no case claims those can be interrupted; the adapter documents that limit. The
  HTTPS exchange sends a 2 MiB POST body, above the pinned bridge's 1 MiB per-call write clamp,
  so the adapter's offset loop is exercised; the accepted count is not observable through the
  HTTP API, so the check claims only that the whole request was written before `exchange` returned.

  Build the HTTP peer, then run from this package's directory:
    cc -O2 -std=c11 -Wall -Wextra -o peer/transport-std-runtime-peer peer/runtime-peer.c
    lake build
    lake exe transport-std-runtime-check
  The HTTP peer path may be overridden by the first argument or by
  `TRANSPORT_STD_RUNTIME_PEER`; the shared TLS peer source by the second argument or
  `SC_TLS_BRIDGE_PEER_C`. `openssl` and a C compiler must be on `PATH`.
-/
import TransportStd
import Std.Async

open Http
open Http.Wire
open TransportStd
open Std.Async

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

/-! ## Verified TLS against the pinned shared peer -/

structure TlsEnv where
  peer : System.FilePath
  cert : System.FilePath
  key : System.FilePath
  ca : System.FilePath
  /-- A valid but unrelated authority the peer's chain does not terminate in. -/
  unrelatedCa : System.FilePath

def runTool (cmd : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := cmd, args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{cmd} exited {output.exitCode}: {output.stderr.trimAscii.toString}")

/-- Compile the shared peer fixture and generate fresh trust material under `dir`, following the
recipe the pinned dependency's own harness uses. Nothing is written outside `dir`. -/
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
  let peer := dir / "tls-peer"
  runTool "cc" #[
    "-O2", "-Wall", "-Wextra", "-o", peer.toString, source, "-lssl", "-lcrypto"]
  pure { peer, cert := serverCert, key := serverKey, ca := caCert, unrelatedCa }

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

def tlsCaseLabels : Array String := #[
  "tls: a chunked response with a trailer completes and the shared peer exits 0",
  "tls: a close-delimited response completes at the peer's close_notify",
  "tls: the echoed request is refused as a protocol failure",
  "tls: a short Content-Length body is truncated after its partial bytes",
  "tls: an untrusted certificate is refused before a response"]

/-- Set up the shared peer once, then run the five TLS cases. A missing fixture or a failed
setup is reported as a failure of every TLS case that depends on it. -/
def runTlsCases (dir : System.FilePath) (source : String) : IO Bool := do
  if !(← System.FilePath.pathExists source) then do
    let detail := s!"the shared TLS peer source is missing at {source}"
    let mut ok := true
    for label in tlsCaseLabels do
      ok := (← failCase label detail) && ok
    pure ok
  else
    try
      let env ← setupTls dir source
      let mut ok := true
      ok := (← caseHttpsChunked env) && ok
      ok := (← caseHttpsCloseDelimited env) && ok
      ok := (← caseHttpsEchoRequest env) && ok
      ok := (← caseHttpsTruncated env) && ok
      ok := (← caseHttpsUntrustedCa env) && ok
      pure ok
    catch e => do
      let detail := s!"TLS setup failed: {e}"
      let mut ok := true
      for label in tlsCaseLabels do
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

def run (args : List String) : IO UInt32 := do
  let peerExecutable ←
    match args.head? with
    | some executable => pure executable
    | none =>
        match ← IO.getEnv "TRANSPORT_STD_RUNTIME_PEER" with
        | some executable => pure executable
        | none => pure "peer/transport-std-runtime-peer"
  let tlsSource ←
    match args with
    | _ :: source :: _ => pure source
    | _ =>
        match ← IO.getEnv "SC_TLS_BRIDGE_PEER_C" with
        | some source => pure source
        | none => pure ".lake/packages/sc_tls/fixtures/bridge/peer.c"
  let mut ok := true
  if !(← System.FilePath.pathExists peerExecutable) then do
    IO.println s!"FAIL runtime: the loopback peer executable is missing at {peerExecutable}"
    IO.println
      s!"     build it with: cc -O2 -std=c11 -Wall -Wextra -o {peerExecutable} peer/runtime-peer.c"
    ok := false
  else do
    ok := (← caseDeadlineParked peerExecutable) && ok
    ok := (← caseDeadlineMidBody peerExecutable) && ok
    ok := (← caseCancelParked peerExecutable) && ok
    ok := (← caseCancelBoundary peerExecutable) && ok
    ok := (← caseControl peerExecutable) && ok
  ok := (← withTempDir fun dir => runTlsCases dir tlsSource) && ok
  IO.println (if ok then
    "PASS transport-std-runtime: all cases passed"
  else
    "FAIL transport-std-runtime: one or more cases failed")
  pure (if ok then 0 else 1)

end RuntimeCheck

def main (args : List String) : IO UInt32 := RuntimeCheck.run args

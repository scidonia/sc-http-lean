/-
  Behavior checks for the `TransportLeanin` public API.

  Actor: a caller of the package holding an `Http.Request` and the package's `Config` and `Controls`.
  Boundary: the public `openStream`/`Stream.response`/`Stream.read?`/`Stream.close` surface, exercised
  against the package-local loopback peer over `127.0.0.1` and, for the TLS cases, the same peer behind
  the shared `Tls.Session`. No public network, no host HTTP tool, no language model.

  Each case is a promise of the API, named as such:

  * a fixed-length response delivers its header, binary body, and completion;
  * a chunked response returns exactly one `.data "hello"`, then exactly one `.trailers` carrying
    `X-Trailer: yes`, then completion — every returned piece is kept and the order is asserted;
  * a close-delimited response completes at the peer's clean close while the caller's stop is unset
    and the read bound has not fired;
  * a live stream returns its first body byte, then two sequential `Stream.close` calls complete
    successfully — the first completion is the release observation, because the call awaits the
    carrier's close — while the peer's observed-close note is telemetry only;
  * an expired read bound is the engine's typed deadline failure, while a bounded exchange that
    answers in time completes (the deadline control);
  * a set stop token is the engine's typed cancellation, distinct from a deadline, while a stop token
    that is never set leaves an exchange to complete (the cancellation control);
  * a TLS response under a trusted anchor delivers its fixed body and completes;
  * a close-delimited TLS response completed by the peer's `close_notify` delivers its body and
    completes;
  * a TLS stream that ends without `close_notify` is the session's truncation, never completion;
  * a TLS exchange under an untrusted anchor is a typed TLS failure, never a silent downgrade;
  * a TLS exchange that offers only `h2` and whose peer selects it is exactly
    `unsupportedAlpn "h2"` and the peer's decrypted HTTP-request detector reports no request, while
    the same detector affirmatively reports the request when the peer selects `http/1.1`;
  * a TLS peer that selects the first supported protocol in the caller's offer order makes an offer
    of `h2` before `http/1.1` exactly `unsupportedAlpn "h2"` with no decrypted request, while the
    reversed offer selects `http/1.1` and carries the request, the body, and completion;
  * a TLS exchange configured with a zero `recvChunkSize` is exactly `invalidRecvChunkSize` and is
    refused before any TCP connection is accepted: the peer's append-only accept log is empty,
    while the ordinary verified HTTPS case ahead of it, through the same peer executable and the
    same log reader, records exactly one accepted connection.

  Every case uses the caller's injected `LeanIn.Runtime.Clock`: the check composes
  `HarnessClock.clockWithWake` with the executor's wake, so no case reads wall time and no carrier
  read is bounded by wall time. The deadline and cancellation cases wrap that clock so arming a
  read's relative bound signals readiness. The stalled peer prints `READY`
  after it has fully read the request, and the hold peer prints it after sending the head and its one
  body byte. The deadline and cancellation cases wait for both `READY` and the armed bound before
  advancing the clock or setting the stop token, so the signal targets a registered, parked read
  rather than racing timer registration. The peer then blocks on the socket until the client closes;
  no `IO.sleep` or polling runs in the peer or the check, and the hold peer's observed-close note is
  telemetry only. The peer is released only after `runEA` has returned and the client has been
  closed, so a socket end cannot race a scripted deadline or cancellation.

  The TLS material is fixed test-only fixture data under `peer/fixtures/`; it is copied into a temp
  artifact directory and passed as paths. The check never reads generated material from the package
  tree, and the peer binary is built into that same temp directory. A case whose promise is about
  accepted connections starts the peer with `--accept-log <path>` in that same artifact directory;
  the peer appends one `ACCEPT` line per accepted connection and closes the file at accept time, so
  the driver reads a settled count after stopping and reaping the peer, and a stale log is removed
  before that peer starts.

  Run the root dev shell from the repository root, then change into this package inside it before
  compiling the peer and running Lake:

    artifacts=$(mktemp -d /tmp/transport-leanin-check.XXXXXX)
    trap 'rm -rf "$artifacts"' EXIT
    mkdir -p "$artifacts/certificates"
    cp packages/transport-leanin/peer/fixtures/ca.crt \
       packages/transport-leanin/peer/fixtures/server.crt \
       packages/transport-leanin/peer/fixtures/server.key \
       packages/transport-leanin/peer/fixtures/untrusted.crt "$artifacts/certificates/"
    export ARTIFACTS="$artifacts"
    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      cc -O2 -std=c11 -Wall -Wextra -o "$ARTIFACTS/transport-leanin-peer" peer/peer.c -lssl -lcrypto &&
      lake build transport-leanin-check &&
      lake exe transport-leanin-check "$ARTIFACTS/transport-leanin-peer" "$ARTIFACTS/certificates"'

  The peer executable and certificate directory are required as the first two arguments, or through
  `TRANSPORT_LEANIN_PEER` / `TRANSPORT_LEANIN_CERTIFICATES`; both must name the temp artifact copies,
  never a generated path in the package tree.
-/
import TransportLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex

open Http
open TransportLeanin

namespace TransportLeaninCheck

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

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

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance, so byte
comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- Assert that a drained exchange completed. `.ok ()` is what the drain reports only when the engine
delivered completion; any typed ending is reported at this assertion by its constructor. -/
def checkCompleted (label : String) (outcome : Except Error Unit) : IO Bool :=
  match outcome with
  | .ok () => do
    IO.println s!"PASS {label}"
    pure true
  | .error error => do
    reportFailure label s!"the exchange ended as {reprStr error}"
    pure false

/-! ## Exchanges and returned pieces -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (e : CheckExecutor) {α : Type} (program : LeanIn.Task.EAsync Error α) :
    IO (Except Error α) :=
  LeanIn.Runtime.run e program

/-- Every piece the stream returned, in order, and how it ended. Nothing is flattened here: the
cases decide which sequence they assert. -/
structure Drained where
  pieces : Array Http.StreamPiece
  outcome : Except Error Unit

/-- Pull every returned piece until completion or a typed failure. -/
partial def drain (e : CheckExecutor) (stream : Stream) (pieces : Array Http.StreamPiece) :
    IO Drained := do
  match ← runEA e (Stream.read? stream) with
  | .ok none => pure { pieces := pieces, outcome := .ok () }
  | .ok (some piece) => drain e stream (pieces.push piece)
  | .error error => pure { pieces := pieces, outcome := .error error }

def describePiece : Http.StreamPiece → String
  | .data bytes => s!"data {describeBytes bytes}"
  | .trailers fields =>
    let rendered := fields.toList.map fun field => s!"{field.name}: {field.value}"
    s!"trailers [{String.intercalate ", " rendered}]"

def piecesText (pieces : Array Http.StreamPiece) : String :=
  "[" ++ String.intercalate ", " (pieces.toList.map describePiece) ++ "]"

/-- The body bytes across the returned data pieces, for a case that only binds the body. -/
def dataBytes (pieces : Array Http.StreamPiece) : ByteArray :=
  pieces.foldl (fun acc piece =>
    match piece with
    | .data bytes => acc ++ bytes
    | .trailers _ => acc) ByteArray.empty

def headerOf? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def utf8 (text : String) : ByteArray := text.toUTF8

/-- The peer's fixed `normal`/`tls` body: NUL, SOH, `0xFF`, `ok`. -/
def fixedBody : ByteArray := ByteArray.mk #[0x00, 0x01, 0xFF, 0x6F, 0x6B]

/-- The peer's close-delimited body. -/
def closeBody : ByteArray := utf8 "close-delimited"

/-- The `hold` peer's one body byte, delivered under a larger declared `Content-Length`. -/
def holdBody : ByteArray := ByteArray.mk #[0x5A]

def plainUrl (port : Nat) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path := "/ok" }

/-- The certificate's leaf name is `localhost`, so a TLS exchange uses that as the URL host. -/
def tlsUrl (port : Nat) : Url :=
  { scheme := "https", host := "localhost", port := some port, path := "/ok" }

def getRequest (url : Url) : Request := { method := .get, url := url }

/-- The connection timeout is effectively disabled: a one-hour bound cannot interfere with a read
bound the case scripts on the harness clock. -/
def exchangeConfig (caFile : Option String) : Config :=
  { caFile := caFile
    connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000 }

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  /-- Consume the `READY` line the peer prints once it is synchronized with the check: after it has
  read the request in the stall modes, and after it has sent the head and body byte in `hold`. -/
  ready : IO Unit
  /-- Read one further trimmed line from the peer's stdout. The ALPN detector modes report their
  verdict — `REQUEST` or `NO_REQUEST` — as one line here; the other modes print nothing the check
  reads after their `READY` line. -/
  nextLine : IO String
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

/-- Start the peer in one mode and read the port it binds. The stalled modes print one further
`READY` line after reading the request, and `hold` prints one after sending the head and its one body
byte; both are consumed by `Peer.ready`. `hold` reports the observed client close as telemetry when
its blocking read sees the FIN; the check does not read or wait for it, and `Peer.stop` reaps the
process. A requested accept log is passed as `--accept-log` after any stale file at that path is
removed, so the lines the peer appends are this process's own accepted connections. -/
def startPeer (executable mode : String) (tlsMaterial : Option (String × String))
    (acceptLog : Option String) : IO Peer := do
  match acceptLog with
  | some path => if ← System.FilePath.pathExists path then IO.FS.removeFile path
  | none => pure ()
  let extra : Array String :=
    (match tlsMaterial with
     | none => #[]
     | some (cert, key) => #["--cert", cert, "--key", key]) ++
    (match acceptLog with
     | none => #[]
     | some path => #["--accept-log", path])
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode] ++ extra
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let line ← readLineFrom child.stdout 128
  let text := line.trimAscii.toString
  let port? : Option Nat :=
    if text.startsWith "PORT " then
      (text.drop 5).toString.toNat?
    else
      none
  match port? with
  | some port =>
    let stopped ← Std.Mutex.new false
    let nextLine : IO String := do
      let line ← readLineFrom child.stdout 128
      pure line.trimAscii.toString
    let ready : IO Unit := do
      let line ← nextLine
      unless line == "READY" do
        throw (IO.userError s!"the peer printed {reprStr line} instead of READY")
    let stop : IO Unit := do
      let first ← stopped.atomically do
        let already ← get
        if already then
          return false
        else do
          set true
          return true
      if first then do
        try child.kill catch _ => pure ()
        try
          let _ ← child.wait
          pure ()
        catch _ => pure ()
    pure { port := port, ready := ready, nextLine := nextLine, stop := stop }
  | none => do
    try child.kill catch _ => pure ()
    throw (IO.userError s!"the peer printed {reprStr text} instead of a port line")

/-- Run one case against a peer the check starts and stops, so a failed case still reaps it. The
accept log, when present, is the file the peer appends one `ACCEPT` line to per accepted TCP
connection. -/
def withPeerUsing (executable mode : String) (tlsMaterial : Option (String × String))
    (acceptLog : Option String) (body : Peer → IO Bool) : IO Bool := do
  try
    let peer ← startPeer executable mode tlsMaterial acceptLog
    let result ←
      try body peer
      catch error => do
        IO.println s!"FAIL peer {mode}: {error}"
        pure false
    peer.stop
    pure result
  catch error => do
    IO.println s!"FAIL peer {mode}: {error}"
    pure false

/-- Run one case against a peer whose promise is about the served exchange alone. -/
def withPeer (executable mode : String) (tlsMaterial : Option (String × String))
    (body : Peer → IO Bool) : IO Bool :=
  withPeerUsing executable mode tlsMaterial none body

/-- Run one case against a peer that records every accepted TCP connection in `acceptLog`, an
append-only file the case places under the artifact directory. -/
def withLoggedPeer (executable mode : String) (tlsMaterial : Option (String × String))
    (acceptLog : String) (body : Peer → IO Bool) : IO Bool :=
  withPeerUsing executable mode tlsMaterial (some acceptLog) body

/-- The artifact-directory path of one peer's accept log. The peer executable's directory is the
artifact directory the driver was given. -/
def acceptLogPath (executable name : String) : String :=
  let directory :=
    match (executable.splitOn "/").reverse with
    | _ :: parents =>
        match parents with
        | [] => "."
        | _ => String.intercalate "/" parents.reverse
    | [] => "."
  directory ++ "/accept-" ++ name ++ ".log"

/-- Read the accept-log marker: one `ACCEPT` line per connection the peer accepted, written and
closed at accept time. An absent file means the peer accepted nothing. -/
def readAcceptLog (path : String) : IO (Array String) := do
  if ← System.FilePath.pathExists path then do
    let text ← IO.FS.readFile path
    pure ((text.splitOn "\n").filter (fun line => !line.isEmpty)).toArray
  else
    pure #[]

/-! ## Readiness barrier and the harness clock -/

/-- The readiness barrier's state: `0` waiting, `1` the read bound is armed, `2` the exchange
finished before a bound was armed. A mutex and a condition variable let the non-carrier orchestrator
block on it without polling or sleeping. -/
structure Armed where
  state : Std.Mutex Nat
  cv : Std.Condvar

def Armed.new : IO Armed := do
  let state ← Std.Mutex.new 0
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

/-- Announce that a read's relative bound is armed. A barrier the exchange already finished stays
finished, so a late arm never asks for a scripted signal. -/
def Armed.signal (armed : Armed) : IO Unit :=
  armed.state.atomically do
    if (← get) = 0 then do
      set 1
      armed.cv.notifyAll
    else
      pure ()

/-- Announce that the exchange finished before arming a bound, so an orchestrator waiting on the
barrier returns and sends no scripted signal. -/
def Armed.finish (armed : Armed) : IO Unit :=
  armed.state.atomically do
    if (← get) = 0 then do
      set 2
      armed.cv.notifyAll
    else
      pure ()

/-- Block until the bound is armed or the exchange finishes. `true` means the bound is armed and the
scripted signal is due; `false` means the exchange finished first and no signal is owed. -/
def Armed.wait (armed : Armed) : IO Bool :=
  armed.state.atomicallyOnce armed.cv
    (pred := do return (← get) != 0)
    (k := do return (← get) == 1)

/-- A clock whose bound-arming step signals `armed`: both a `sleep` bound (the carrier's read
deadline path) and a scheduled fire announce themselves after they are registered. -/
def armedClock (base : LeanIn.Runtime.Clock) (armed : Armed) : LeanIn.Runtime.Clock :=
  { base with
    sleep := fun d => ⟨fun k ctx => do
      (base.sleep d).step k ctx
      armed.signal⟩
    schedule := fun d cancel fire => do
      base.schedule d cancel fire
      armed.signal
    scheduleCancel := fun d cancel fire onCancel => do
      let retire ← base.scheduleCancel d cancel fire onCancel
      armed.signal
      pure retire }

/-- Finish the barrier when the exchange ends, so an orchestrator waiting for an arm returns instead
of outliving a failed or early-finished exchange. -/
def resolveOnFinish {α : Type} (armed : Armed) (program : LeanIn.Task.EAsync Error α) :
    LeanIn.Task.EAsync Error α :=
  ⟨fun k ctx => program.step (fun result ctx' => do
    armed.finish
    k result ctx') ctx⟩

/-- Wait for the peer's READY and for the read bound to be armed, then perform the scripted signal.
The peer is not released here: the exchange's own typed ending closes the client, and
`runScriptedExchange` stops the peer only after `runEA` returns, so a socket end cannot race the
scripted deadline or cancellation. A readiness failure releases the peer early because no scripted
signal was sent and the parked exchange would otherwise wait forever. -/
def orchestrate (peer : Peer) (armed : Armed) (signal : IO Unit) : IO Unit := do
  try
    peer.ready
  catch error => do
    peer.stop
    throw error
  if ← armed.wait then
    signal
  else
    pure ()

/-- Run one scripted exchange: the exchange runs on the given executor while the orchestrator waits
for READY and the armed bound before advancing the clock or setting the stop token. The peer is
released only after `runEA` returns, so the exchange observes the scripted signal rather than a
socket end. `none` means the readiness barrier itself failed. -/
def runScriptedExchange (e : CheckExecutor) (peer : Peer) (armed : Armed) (controls : Controls)
    (signal : IO Unit) : IO (Option (Except Error Stream)) := do
  let orchestrator ← IO.asTask (orchestrate peer armed signal) _root_.Task.Priority.dedicated
  let exchange := resolveOnFinish armed
    (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls)
  let result ← runEA e exchange
  match result with
  | .ok stream => do
      let _ ← runEA e (Stream.close stream)
      pure ()
  | .error _ => pure ()
  peer.stop
  let orchestratorResult ← IO.wait orchestrator
  match orchestratorResult with
  | .error error => do
    reportFailure "scripted exchange: the readiness barrier failed" (toString error)
    pure none
  | .ok () => pure (some result)

/-- Controls over a harness clock composed with the executor's wake, with the caller's stop token
and relative read bound. The harness never reads wall time. -/
def harnessControlsOf (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock)
    (stop : LeanIn.Task.Task Unit)
    (readDeadline : Option Std.Time.Millisecond.Offset) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  pure {
    hooks := hooks
    clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    stop := stop
    readDeadline := readDeadline }

def neverSetStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

/-- Controls over an unadvanced harness clock for a case with no scripted time: the peer answers
before any read bound could fire, and the caller's stop is never set. -/
def unscriptedControls (e : CheckExecutor) : IO Controls := do
  let hc ← LeanIn.Runtime.HarnessClock.new
  harnessControlsOf e hc (← neverSetStop) none

/-- Controls over an unadvanced harness clock with a relative read bound armed but never fired: the
positive control for a bounded read that does not expire. -/
def boundedHarnessControls (e : CheckExecutor) (ms : Nat) : IO Controls := do
  let hc ← LeanIn.Runtime.HarnessClock.new
  harnessControlsOf e hc (← neverSetStop)
    (some (Std.Time.Millisecond.Offset.ofNat ms))

/-- Controls for one scripted exchange: the harness clock composed with the executor's wake and
wrapped so arming the read bound signals the orchestrator. -/
def harnessControls (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock) (armed : Armed)
    (stop : LeanIn.Task.Task Unit) (readDeadline : Std.Time.Millisecond.Offset) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let base := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure {
    hooks := hooks
    clock := armedClock base armed
    stop := stop
    readDeadline := some readDeadline }

/-! ## Response shapes -/

def checkFixedLength (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "normal" none fun peer => do
    let controls ← unscriptedControls e
    match ← runEA e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "fixed-length exchange: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      let status ← checkEq "fixed-length exchange: the status is 200"
        200 stream.response.status.code
      let length ← checkEq "fixed-length exchange: Content-Length is 5 octets"
        (some "5") (headerOf? stream.response.headers "content-length")
      let drained ← drain e stream #[]
      let body ← checkEqBytes "fixed-length exchange: the binary body arrives whole"
        fixedBody (dataBytes drained.pieces)
      let oneEmptyTrailer :=
        match drained.pieces.toList.reverse with
        | .trailers fields :: earlier =>
            fields.size == 0 &&
              earlier.all (fun piece =>
                match piece with
                | .data _ => true
                | .trailers _ => false)
        | _ => false
      let trailers ← checkThat
        "fixed-length exchange: exactly one empty trailer section follows the body"
        s!"got {piecesText drained.pieces}"
        oneEmptyTrailer
      let complete ← checkCompleted "fixed-length exchange: the exchange completes after the body"
        drained.outcome
      pure (status && length && body && trailers && complete)

def checkChunked (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "chunked" none fun peer => do
    let controls ← unscriptedControls e
    match ← runEA e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "chunked exchange: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      let status ← checkEq "chunked exchange: the status is 200" 200 stream.response.status.code
      let encoding ← checkEq "chunked exchange: Transfer-Encoding is chunked"
        (some "chunked") (headerOf? stream.response.headers "transfer-encoding")
      let drained ← drain e stream #[]
      match drained.pieces.toList with
      | [.data bytes, .trailers fields] => do
        let body ← checkEqBytes
          "chunked exchange: the first returned piece is exactly one data piece reading hello"
          (utf8 "hello") bytes
        let fieldCount ← checkEq
          "chunked exchange: the second returned piece is one trailer section with one field"
          1 fields.size
        let trailer ← checkEq
          "chunked exchange: the only trailer field is X-Trailer: yes"
          (some "yes") (headerOf? fields "x-trailer")
        let complete ← checkCompleted
          "chunked exchange: completion follows the trailer section" drained.outcome
        pure (status && encoding && body && fieldCount && trailer && complete)
      | _ => do
        reportFailure
          "chunked exchange: the returned pieces are exactly one data piece then one trailer section"
          s!"got {piecesText drained.pieces}"
        pure false

/-- A close-delimited response owes its completion to the peer's clean close. The stop is unset and
the read bound is not armed. -/
def checkCloseDelimited (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "close" none fun peer => do
    let controls ← unscriptedControls e
    match ← runEA e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "close-delimited exchange: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      let status ← checkEq "close-delimited exchange: the status is 200"
        200 stream.response.status.code
      let drained ← drain e stream #[]
      let body ← checkEqBytes "close-delimited exchange: the body arrives before the peer's close"
        closeBody (dataBytes drained.pieces)
      let complete ← checkCompleted
        "close-delimited exchange: the peer's clean close completes the body, it is not a deadline"
        drained.outcome
      pure (status && body && complete)

/-- A live stream carries its first body byte before the caller releases it: that public
`Stream.read?` yields one `.data` piece, then two sequential `Stream.close` calls complete
successfully. The first completion is the release observation, because `Stream.close` awaits the
carrier's close; the second is idempotency. The `hold` peer sends the head and one body byte under a
larger declared `Content-Length`, then blocks on the connection and reports the observed client
close as telemetry; the check neither reads nor asserts that note. -/
def checkStreamClose (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "hold" none fun peer => do
    let controls ← unscriptedControls e
    match ← runEA e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "stream close: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      peer.ready
      let first ← runEA e (Stream.read? stream)
      let body ←
        match first with
        | .ok (some (.data bytes)) =>
          checkEqBytes
            "stream close: the body byte arrives before the caller releases"
            holdBody bytes
        | .ok (some (.trailers _)) => do
          reportFailure "stream close: the body byte arrives before the caller releases"
            "a trailer section arrived instead"
          pure false
        | .ok none => do
          reportFailure "stream close: the body byte arrives before the caller releases"
            "the stream completed before the body byte"
          pure false
        | .error error => do
          reportFailure "stream close: the body byte arrives before the caller releases"
            s!"the pull ended as {reprStr error}"
          pure false
      let firstClose ← runEA e (Stream.close stream)
      let secondClose ← runEA e (Stream.close stream)
      let firstOk ← checkCompleted
        "stream close: the first close completes the carrier release" firstClose
      let secondOk ← checkCompleted
        "stream close: a second close is idempotent" secondClose
      pure (body && firstOk && secondOk)

/-! ## Scripted deadline and cancellation -/

def checkDeadline (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "stall" none fun peer => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let armed ← Armed.new
    let stop ← neverSetStop
    let controls ← harnessControls e hc armed stop (Std.Time.Millisecond.Offset.ofNat 2000)
    let signal : IO Unit := do
      let _ ← LeanIn.Runtime.HarnessClock.advance hc
      pure ()
    let result? ← runScriptedExchange e peer armed controls signal
    match result? with
    | none => pure false
    | some (.ok _) => do
      reportFailure "deadline exchange: the stalled exchange was expected to expire"
        "a response head arrived"
      pure false
    | some (.error error) =>
      checkTrue
        "deadline exchange: an expired read bound is the engine's deadline, not a cancellation"
        (error.isDeadlineExpired && !error.isCancelled)

def checkDeadlineControl (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "normal" none fun peer => do
    let controls ← boundedHarnessControls e 5000
    match ← runEA e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "deadline control: an exchange that answers before its bound was expected"
        (toString error)
      pure false
    | .ok stream => do
      let drained ← drain e stream #[]
      let body ← checkEqBytes "deadline control: the body arrives before any bound fires"
        fixedBody (dataBytes drained.pieces)
      let complete ← checkCompleted
        "deadline control: an exchange that answers before its bound completes normally"
        drained.outcome
      pure (body && complete)

def checkCancellation (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "stall" none fun peer => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let armed ← Armed.new
    let stopCell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
    let stopToken ← LeanIn.Task.Cancel.new
    let stop : LeanIn.Task.Task Unit := { cell := stopCell, token := stopToken }
    let controls ← harnessControls e hc armed stop (Std.Time.Millisecond.Offset.ofNat 5000)
    let signal : IO Unit := do
      stopToken.set
      LeanIn.Task.Join.resolveFirst stopCell (LeanIn.Runtime.sharedPush e) ()
    let result? ← runScriptedExchange e peer armed controls signal
    match result? with
    | none => pure false
    | some (.ok _) => do
      reportFailure "cancellation exchange: a typed cancellation was expected"
        "a response head arrived"
      pure false
    | some (.error error) =>
      checkTrue
        "cancellation exchange: a set stop token cancels the parked read, not a deadline"
        (error.isCancelled && !error.isDeadlineExpired)

def checkCancellationControl (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "normal" none fun peer => do
    let controls ← boundedHarnessControls e 5000
    match ← runEA e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "cancellation control: a fixed-length response was expected" (toString error)
      pure false
    | .ok stream => do
      let drained ← drain e stream #[]
      let body ← checkEqBytes "cancellation control: the never-set stop leaves the body intact"
        fixedBody (dataBytes drained.pieces)
      let complete ← checkCompleted
        "cancellation control: a stop token that is never set leaves the exchange to complete"
        drained.outcome
      pure (body && complete)

/-! ## TLS -/

def tlsMaterial (certsDir : String) : Option (String × String) :=
  some (certsDir ++ "/server.crt", certsDir ++ "/server.key")

/-- A verified HTTPS response delivers its fixed body and completes, and the peer records exactly
one accepted TCP connection: this is the affirmative control for the accept-log marker the
zero-chunk case reads as empty. The same peer executable and the same log reader are used. -/
def checkTlsVerified (e : CheckExecutor) (executable certsDir : String) : IO Bool := do
  let logPath := acceptLogPath executable "tls-verified"
  withLoggedPeer executable "tls" (tlsMaterial certsDir) logPath fun peer => do
    let controls ← unscriptedControls e
    let config : Config := exchangeConfig (some (certsDir ++ "/ca.crt"))
    match ← runEA e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .error error => do
      reportFailure "TLS verified exchange: a verified response was expected" (toString error)
      pure false
    | .ok stream => do
      let status ← checkEq "TLS verified exchange: the status is 200"
        200 stream.response.status.code
      let length ← checkEq "TLS verified exchange: Content-Length is 5 octets"
        (some "5") (headerOf? stream.response.headers "content-length")
      let drained ← drain e stream #[]
      let body ← checkEqBytes "TLS verified exchange: the binary body arrives whole"
        fixedBody (dataBytes drained.pieces)
      let complete ← checkCompleted "TLS verified exchange: the verified exchange completes"
        drained.outcome
      let accepted ← readAcceptLog logPath
      let connections ← checkEq
        "TLS verified exchange: the peer accepts exactly one TCP connection"
        #["ACCEPT"] accepted
      pure (status && length && body && complete && connections)

/-- A close-delimited TLS response completed by the peer's `close_notify` is a whole message. -/
def checkTlsClose (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-close" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config := exchangeConfig (some (certsDir ++ "/ca.crt"))
    match ← runEA e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .error error => do
      reportFailure "TLS close-delimited exchange: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      let drained ← drain e stream #[]
      let body ← checkEqBytes
        "TLS close-delimited exchange: the body arrives before the peer's close_notify"
        closeBody (dataBytes drained.pieces)
      let complete ← checkCompleted
        "TLS close-delimited exchange: the peer's close_notify completes the body"
        drained.outcome
      pure (body && complete)

/-- A raw transport end without `close_notify` is the session's truncation. A check that accepted
completion here would hide a truncated message as a whole one. -/
def checkTlsTruncation (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-truncated" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config := exchangeConfig (some (certsDir ++ "/ca.crt"))
    match ← runEA e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .error error => do
      reportFailure "TLS truncation: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      let drained ← drain e stream #[]
      let body ← checkEqBytes "TLS truncation: the body before the transport end arrives"
        closeBody (dataBytes drained.pieces)
      let truncated ← checkTrue
        "TLS truncation: a transport end without close_notify is the session's truncation, not completion"
        (match drained.outcome with
         | .error error => error.isTlsTruncated
         | .ok () => false)
      pure (body && truncated)

/-- An untrusted anchor refuses the exchange with a typed TLS failure; it never downgrades to
plaintext or accepts an unverified peer. -/
def checkTlsTrustRefusal (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config := exchangeConfig (some (certsDir ++ "/untrusted.crt"))
    match ← runEA e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .ok _ => do
      reportFailure "TLS trust refusal: an untrusted anchor must refuse the exchange"
        "the exchange produced a stream"
      pure false
    | .error error =>
      checkTrue
        "TLS trust refusal: an untrusted anchor is a typed TLS failure, not a downgrade"
        (match error with
         | .tlsFailed _ => true
         | _ => false)

/-! ## TLS ALPN and read geometry -/

/-- A TLS exchange that offers only `h2` and whose peer selects it is exactly `unsupportedAlpn`:
the adapter must refuse the negotiated protocol before it writes an HTTP/1.1 request. The peer
reports what its decrypted channel saw, so the assertion binds the refusal to the absence of a
request rather than to the error value alone. -/
def checkAlpnRefusal (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-alpn-h2" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with tlsAlpn := #["h2"] }
    let result ← runEA e (openStream config (getRequest (tlsUrl peer.port)) controls)
    let observed ← peer.nextLine
    match result with
    | .ok stream => do
        let _ ← runEA e (Stream.close stream)
        reportFailure
          "ALPN refusal: a peer that selects h2 is exactly unsupportedAlpn h2"
          "the exchange produced a stream"
        pure false
    | .error error => do
        let exact ← checkEq
          "ALPN refusal: a peer that selects h2 is exactly unsupportedAlpn h2"
          (Error.unsupportedAlpn "h2") error
        let absent ← checkEq
          "ALPN refusal: the peer's decrypted HTTP-request detector reports no request"
          "NO_REQUEST" observed
        pure (exact && absent)

/-- The positive control for the same detector: when the peer selects `http/1.1`, it must
affirmatively report the request, so the absence assertion above cannot pass on a detector that
never reports anything. -/
def checkAlpnControl (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-alpn-h1" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with tlsAlpn := #["http/1.1"] }
    match ← runEA e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .error error => do
        reportFailure "ALPN control: an http/1.1 selection carries the exchange" (toString error)
        pure false
    | .ok stream => do
        let observed ← peer.nextLine
        let request ← checkEq
          "ALPN control: the peer's decrypted HTTP-request detector reports the request"
          "REQUEST" observed
        let drained ← drain e stream #[]
        let body ← checkEqBytes
          "ALPN control: the body arrives under the selected protocol"
          fixedBody (dataBytes drained.pieces)
        let complete ← checkCompleted
          "ALPN control: the exchange completes" drained.outcome
        pure (request && body && complete)

/-- A peer that selects the first supported protocol in the caller's offer makes an offer of `h2`
before `http/1.1` an `h2` exchange. The adapter must refuse the negotiated protocol before it
writes an HTTP/1.1 request, so the peer's decrypted-channel verdict binds the exact refusal to the
absence of a request rather than to the error value alone. -/
def checkAlpnOrderH2First (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-alpn-first" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with tlsAlpn := #["h2", "http/1.1"] }
    let result ← runEA e (openStream config (getRequest (tlsUrl peer.port)) controls)
    let observed ← peer.nextLine
    match result with
    | .ok stream => do
        let _ ← runEA e (Stream.close stream)
        reportFailure
          "ALPN order: offering h2 first is exactly unsupportedAlpn h2"
          "the exchange produced a stream"
        pure false
    | .error error => do
        let exact ← checkEq
          "ALPN order: offering h2 first is exactly unsupportedAlpn h2"
          (Error.unsupportedAlpn "h2") error
        let absent ← checkEq
          "ALPN order: the peer's decrypted HTTP-request detector reports no request"
          "NO_REQUEST" observed
        pure (exact && absent)

/-- The control that binds the selection to the caller's offer order: the same peer, offered
`http/1.1` before `h2`, selects `http/1.1`, so the exchange carries its request, body, and
completion rather than the `h2` refusal above. -/
def checkAlpnOrderH1First (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-alpn-first" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with tlsAlpn := #["http/1.1", "h2"] }
    match ← runEA e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .error error => do
        reportFailure "ALPN order: offering http/1.1 first carries the exchange" (toString error)
        pure false
    | .ok stream => do
        let observed ← peer.nextLine
        let request ← checkEq
          "ALPN order: the peer's decrypted HTTP-request detector reports the request"
          "REQUEST" observed
        let drained ← drain e stream #[]
        let body ← checkEqBytes
          "ALPN order: the body arrives under the selected protocol"
          fixedBody (dataBytes drained.pieces)
        let complete ← checkCompleted
          "ALPN order: the exchange completes" drained.outcome
        pure (request && body && complete)

/-- The scripted-signal gate for a TLS exchange: every read bound the exchange arms bumps a
counter, and the exchange's end sets `done`, both under one mutex and condition variable. A TLS
exchange arms read bounds during its handshake too, so the orchestrator waits for the peer's
`READY` and then advances only a bound that is actually pending; an implementation that returns
before it connects ends the exchange without `READY`, and `done` releases the orchestrator
instead of leaving it on a line that will never arrive. -/
structure BoundGate where
  state : Std.Mutex (Nat × Bool)
  cv : Std.Condvar

def BoundGate.new : IO BoundGate := do
  let state ← Std.Mutex.new (0, false)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

/-- Record one armed read bound. -/
def BoundGate.arm (gate : BoundGate) : IO Unit :=
  gate.state.atomically do
    let (arms, done) ← get
    set (arms + 1, done)
    gate.cv.notifyAll

/-- Record that the exchange ended, so an orchestrator waiting on a signal returns. -/
def BoundGate.finish (gate : BoundGate) : IO Unit :=
  gate.state.atomically do
    let (arms, _) ← get
    set (arms, true)
    gate.cv.notifyAll

def BoundGate.isDone (gate : BoundGate) : IO Bool :=
  gate.state.atomically do return (← get).2

/-- Block until the arm counter moves past `seen` or the exchange finishes. -/
def BoundGate.waitChange (gate : BoundGate) (seen : Nat) : IO (Nat × Bool) :=
  gate.state.atomicallyOnce gate.cv
    (pred := do
      let state ← get
      return state.1 != seen || state.2)
    (k := do return (← get))

/-- A clock whose bound-arming step bumps `gate`: every read bound the carrier arms is one event
the orchestrator can wait for. -/
def boundGateClock (base : LeanIn.Runtime.Clock) (gate : BoundGate) : LeanIn.Runtime.Clock :=
  { base with
    sleep := fun d => ⟨fun k ctx => do
      (base.sleep d).step k ctx
      gate.arm⟩
    schedule := fun d cancel fire => do
      base.schedule d cancel fire
      gate.arm
    scheduleCancel := fun d cancel fire onCancel => do
      let retire ← base.scheduleCancel d cancel fire onCancel
      gate.arm
      pure retire }

/-- Mark the exchange finished when it ends, so the orchestrator's pump stops even when an earlier
handshake bound already armed the gate. -/
def finishOnEnd {α : Type} (gate : BoundGate) (program : LeanIn.Task.EAsync Error α) :
    LeanIn.Task.EAsync Error α :=
  ⟨fun k ctx => program.step (fun result ctx' => do
    gate.finish
    k result ctx') ctx⟩

/-- Controls for the zero-chunk TLS case: the caller's hooks, a never-set stop, the scripted read
bound, and a clock that bumps the gate whenever a bound arms. -/
def gatedHarnessControls (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock)
    (gate : BoundGate) (stop : LeanIn.Task.Task Unit)
    (readDeadline : Std.Time.Millisecond.Offset) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let base := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure {
    hooks := hooks
    clock := boundGateClock base gate
    stop := stop
    readDeadline := some readDeadline }

/-- Advance the harness clock until the exchange ends, waking only on an armed bound. The pump
never spins: it advances while a timer is pending, and otherwise blocks on the gate for the next
arm or the exchange's end. -/
private partial def pumpBound (gate : BoundGate) (hc : LeanIn.Runtime.HarnessClock)
    (seen : Nat) : IO Unit := do
  if ← gate.isDone then
    return
  let pending ← LeanIn.Runtime.HarnessClock.pending hc
  if pending > 0 then do
    let _ ← LeanIn.Runtime.HarnessClock.advance hc
    pumpBound gate hc seen
  else do
    let (arms, done) ← gate.waitChange seen
    if done then
      return
    else
      pumpBound gate hc arms

/-- Wait for the peer's `READY`, then drive the harness clock for the parked response read. An
exchange that ends before the request reaches the peer, because the caller refuses the configuration
before it connects, releases the gate, so the orchestrator returns without waiting for a line that
will never arrive. -/
private def orchestrateTlsBound (peer : Peer) (gate : BoundGate)
    (hc : LeanIn.Runtime.HarnessClock) : IO Unit := do
  try
    peer.ready
  catch error => do
    if ← gate.isDone then
      return
    else
      throw error
  pumpBound gate hc 0

/-- Run one zero-chunk TLS exchange: the exchange runs on the executor while the orchestrator
drives the harness clock. The peer is released only after `runEA` returns. -/
private def runTlsBoundExchange (e : CheckExecutor) (peer : Peer) (config : Config)
    (gate : BoundGate) (hc : LeanIn.Runtime.HarnessClock)
    (controls : Controls) : IO (Option (Except Error Stream)) := do
  let orchestrator ← IO.asTask (orchestrateTlsBound peer gate hc)
    _root_.Task.Priority.dedicated
  let exchange := finishOnEnd gate
    (openStream config (getRequest (tlsUrl peer.port)) controls)
  let result ← runEA e exchange
  match result with
  | .ok stream => do
      let _ ← runEA e (Stream.close stream)
      pure ()
  | .error _ => pure ()
  peer.stop
  let orchestratorResult ← IO.wait orchestrator
  match orchestratorResult with
  | .error error => do
      reportFailure "zero-chunk TLS exchange: the clock orchestrator failed" (toString error)
      pure none
  | .ok () => pure (some result)

/-- A zero `recvChunkSize` is exactly `invalidRecvChunkSize`, and the refusal happens before the
exchange opens a TCP connection: the caller's configuration is refused, not sent. The stalled peer
and the scripted read bound make a response read that reaches the bound end on the clock's expiry
rather than hang, so an outcome other than the refusal is reported at this case's exact-error
assertion. The peer records every accepted connection in `logPath`; after the typed result the check
stops and reaps the peer, then reads that log, so no accept can land after the assertion. The
ordinary verified HTTPS case runs through the same peer executable and the same reader and accepts
exactly one connection, so an empty log is the refusal and not a broken marker. -/
def checkTlsZeroChunk (e : CheckExecutor) (executable certsDir : String) : IO Bool := do
  let logPath := acceptLogPath executable "tls-zero"
  withLoggedPeer executable "tls-stall" (tlsMaterial certsDir) logPath fun peer => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let gate ← BoundGate.new
    let stop ← neverSetStop
    let controls ← gatedHarnessControls e hc gate stop
      (Std.Time.Millisecond.Offset.ofNat 2000)
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with recvChunkSize := 0 }
    let outcome ←
      match ← runTlsBoundExchange e peer config gate hc controls with
      | none => pure false
      | some (.ok stream) => do
          let _ ← runEA e (Stream.close stream)
          reportFailure
            "zero-chunk TLS exchange: recvChunkSize 0 is exactly invalidRecvChunkSize"
            "the exchange produced a stream"
          pure false
      | some (.error error) =>
          let exact ← checkEq
            "zero-chunk TLS exchange: recvChunkSize 0 is exactly invalidRecvChunkSize"
            Error.invalidRecvChunkSize error
          let message ← checkEq
            "zero-chunk TLS exchange: recvChunkSize 0 is reported with the invalidRecvChunkSize message"
            "invalid TLS configuration: recvChunkSize must be greater than zero"
            (toString error)
          pure (exact && message)
    peer.stop
    let accepted ← readAcceptLog logPath
    let noConnection ← checkEq
      "zero-chunk TLS exchange: the refusal accepts no TCP connection"
      (#[] : Array String) accepted
    pure (outcome && noConnection)

/-! ## Entry point -/

def credentialsPresent (certsDir : String) : IO Bool := do
  let paths := [certsDir ++ "/ca.crt", certsDir ++ "/server.crt",
    certsDir ++ "/server.key", certsDir ++ "/untrusted.crt"]
  let mut ready := true
  for path in paths do
    unless ← System.FilePath.pathExists path do
      IO.println s!"FAIL TLS: the credential {path} is missing from the artifact directory"
      ready := false
  unless ready do
    IO.println
      "     copy peer/fixtures/{ca.crt,server.crt,server.key,untrusted.crt} into the artifact directory"
  pure ready

def runCases (executable certsDir : String) : IO UInt32 := do
  if !(← System.FilePath.pathExists executable) then do
    IO.println s!"FAIL peer: the loopback peer executable is missing at {executable}"
    IO.println
      s!"     build it with: cc -O2 -std=c11 -Wall -Wextra -o {executable} peer/peer.c -lssl -lcrypto"
    pure 1
  else do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let mut ok := true
    ok := (← checkFixedLength e executable) && ok
    ok := (← checkChunked e executable) && ok
    ok := (← checkCloseDelimited e executable) && ok
    ok := (← checkStreamClose e executable) && ok
    ok := (← checkDeadline e executable) && ok
    ok := (← checkDeadlineControl e executable) && ok
    ok := (← checkCancellation e executable) && ok
    ok := (← checkCancellationControl e executable) && ok
    if ← credentialsPresent certsDir then do
      ok := (← checkTlsVerified e executable certsDir) && ok
      ok := (← checkTlsClose e executable certsDir) && ok
      ok := (← checkTlsTruncation e executable certsDir) && ok
      ok := (← checkTlsTrustRefusal e executable certsDir) && ok
      ok := (← checkTlsZeroChunk e executable certsDir) && ok
      ok := (← checkAlpnRefusal e executable certsDir) && ok
      ok := (← checkAlpnControl e executable certsDir) && ok
      ok := (← checkAlpnOrderH2First e executable certsDir) && ok
      ok := (← checkAlpnOrderH1First e executable certsDir) && ok
    else
      ok := false
    LeanIn.Runtime.Io.stop
    IO.println (if ok then
      "PASS transport-leanin: all cases passed"
    else
      "FAIL transport-leanin: one or more cases failed")
    pure (if ok then 0 else 1)

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  let certsDir? ←
    match args with
    | _ :: dir :: _ => pure (some dir)
    | _ => IO.getEnv "TRANSPORT_LEANIN_CERTIFICATES"
  match executable?, certsDir? with
  | some executable, some certsDir => runCases executable certsDir
  | _, _ => do
    IO.println
      "FAIL artifacts: pass the temp peer executable and certificate directory as the first two arguments"
    IO.println
      "     copy peer/fixtures/{ca.crt,server.crt,server.key,untrusted.crt} into a temp directory and compile peer/peer.c into it"
    pure 1

end TransportLeaninCheck

def main (args : List String) : IO UInt32 := TransportLeaninCheck.run args

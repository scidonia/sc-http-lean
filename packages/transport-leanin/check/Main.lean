/-
  Behavior checks for the `TransportLeanin` public API.

  Actor: a caller of the package holding an `Http.Request` and the package's `Config` and `Controls`.
  Boundary: the public `openStream`/`Stream.response`/`Stream.read?`/`Stream.close` surface, exercised
  against the package-local loopback peer over `127.0.0.1` and, for the TLS cases, the same peer behind
  the shared `Tls.Session`. The completion-close and close-note cases inject an inline
  callback-backed `Link` instead of the peer, because no real peer can deterministically fail the
  client's local close. The transport-record case injects an in-memory `Transport` built from
  `IO.Ref` state instead of a pinned TCP client, and compares its outcome sequence against the
  pinned loopback route serving the same scripted response bytes. No public network, no host HTTP
  tool, no language model.

  Each case is a promise of the API, named as such:

  * a fixed-length response delivers its header, binary body, and completion;
  * a complete exchange over an in-memory `Transport` record built from `IO.Ref` state — no socket
    and no pinned TCP client — delivers the same outcome sequence (head status, body pieces,
    trailer section, completion) as the pinned loopback route for the same scripted response bytes,
    writes the engine's rendered request head into the record's sink, and releases the carrier;
  * a known-length request source that supplies three bytes under a declaration of five is refused
    at the carrier: the peer reads the actual request head's five-byte `Content-Length` and exactly
    the three bytes the source yielded, reaches EOF, and observes no excess, while the exchange
    returns the typed body-length refusal;
  * a known-length request source that supplies seven bytes under a declaration of five is refused
    before the second whole piece is written: a raw loopback control request with the same
    declaration and a seven-byte body first proves the peer's through-EOF excess detector positive,
    then the actual request's peer reads exactly the five declared bytes and observes no excess,
    while the source's counter shows all seven yielded and the exchange returns the typed
    body-length refusal;
  * a chunked response returns exactly one `.data "hello"`, then exactly one `.trailers` carrying
    `X-Trailer: yes`, then completion — every returned piece is kept and the order is asserted;
  * a close-delimited response completes at the peer's clean close while the caller's stop is unset
    and the read bound has not fired;
  * a live stream returns its first body byte, then two sequential `Stream.close` calls complete
    successfully — the first completion is the release observation, because the call awaits the
    carrier's close — while the peer's observed-close note is telemetry only;
  * an expired read bound is the engine's typed deadline failure, while a bounded exchange that
    answers in time completes (the deadline control);
  * an absolute exchange deadline fails a response body that arrives inside every per-read bound:
    the caller's clock releases four body bytes at scripted instants and the fifth pending pull is
    the typed deadline at exactly the absolute instant, with only the four bytes delivered and each
    of them inside the retained relative bound;
  * an absolute exchange deadline that falls between whole milliseconds still fails a body that
    arrives inside every per-read bound: the caller's clock releases four body bytes at scripted
    instants and then leaves the peer blocked, so the fifth pending pull's own bound is the only
    timer, and it is the typed deadline no later than the absolute instant, with only the four
    bytes delivered;
  * an exchange whose absolute deadline is already reached refuses the TCP connection before it is
    accepted, so the caller sees a connection failure and the peer's accept log stays empty; the
    same case first serves an ordinary logged exchange and asserts the same log reader observes its
    `ACCEPT`, so an empty refusal log is a refusal rather than a broken marker;
  * a start whose absolute deadline is already reached on an open carrier is exactly the engine's
    typed deadline before any request byte, so the peer records one accepted carrier with no request
    head and a received byte count of zero;
  * a stalled verified HTTPS response head fails at the absolute instant rather than at the longer
    per-read bound;
  * a set stop token is the engine's typed cancellation, distinct from a deadline, while a stop token
    that is never set leaves an exchange to complete (the cancellation control);
  * a TLS response under a trusted anchor delivers its fixed body and completes;
  * a verified HTTPS exchange that answers after a bounded request-body prefix delivers its final
    head while the gated second source pull is still being sent, completes the chunked tail, and
    then reports one typed refusal followed by terminal pulls from both routes;
  * a close-delimited TLS response completed by the peer's `close_notify` delivers its body and
    completes;
  * a TLS stream that ends without `close_notify` is the session's truncation, never completion,
    and a close that succeeds on that carrier exposes the unsent TLS close notice as a TLS failure;
  * a TLS exchange under an untrusted anchor is a typed TLS failure, never a silent downgrade,
    and a trusted anchor with a certificate name mismatch is refused before a response;
  * a TLS exchange that offers only `h2` and whose peer selects it is exactly
    `unsupportedAlpn "h2"` and the peer's decrypted HTTP-request detector reports no request, while
    the same detector affirmatively reports the request when the peer selects `http/1.1`;
  * a TLS peer that selects the first supported protocol in the caller's offer order makes an offer
    of `h2` before `http/1.1` exactly `unsupportedAlpn "h2"` with no decrypted request, while the
    reversed offer selects `http/1.1` and carries the request, the body, and completion;
  * an HTTPS exchange configured with a valid client certificate and its key completes against a
    strict TLS 1.3 peer that requires a client certificate, returns that peer's exact five body
    bytes, and the peer reports the configured certificate's subject; the same peer with no
    identity yields exactly `clientIdentityRequired` when its alert is readable, with the exchange's
    harness read bound advanced only after the peer reports that it sent the alert, so a client that
    never consumes the alert fails its own assertion as the engine's deadline instead of parking; a
    certificate without its key or a key without its certificate is exactly `setup`, an unloadable
    certificate or key is exactly `clientCertificate` or `clientKey`, and a valid certificate with a
    different valid key is exactly `clientKeyCheck`;
  * a TLS exchange configured with a zero `recvChunkSize` is exactly `invalidRecvChunkSize` and is
    refused before any TCP connection is accepted: the peer's append-only accept log is empty,
    while the ordinary verified HTTPS case ahead of it, through the same peer executable and the
    same log reader, records exactly one accepted connection;
  * the one-shot `openStream` route replaces a caller-supplied `Connection: keep-alive`, so the
    request head the peer actually received carries exactly one `Connection: close` (the
    request-field detector's positive control);
  * `Connection.start` starts two sequential same-origin exchanges on one accepted carrier once the
    first completes reusable, and the peer binds both actual request heads to accept 1 with no
    `Connection` field and a byte total equal to their lengths;
  * a fixed-length response carrying `Connection: close`, and separately a header-free
    close-delimited response, leave the carrier non-reusable: the next start on it is refused and
    the later request arrives on a second accept;
  * a request naming another origin is refused before any request byte reaches the peer, and the
    accepted carrier's all-byte count through EOF is zero; and
  * while a first stream is live, a second start is `.busy` before writing, and closing that stream
    ends the carrier with exactly its one request on one accept;
  * a closing-mode exchange whose completion close fails surfaces that failure from one
    `Stream.read?` without retrying the close for the same generation, while a later explicit
    `Connection.close` retries the release and advances the same counter;
  * a fresh carrier whose first `Connection.close` fails reports the typed carrier failure, and the
    retried close that succeeds exposes exactly that pending notice;
  * an owner-local control sends the same two path-distinct requests through `sharedPooledPool` on
    the thread that owns the loop and passes the same result, body and peer-row detector, and then
    two non-carrier OS-thread callers, which record distinct thread ids and stay alive on a release
    gate, send `/caller-a` and `/caller-b` one after the other through that same public boundary
    while the owner drives worker `0` and worker `1` of the registered two-worker executor is
    observed running: the peer selects a distinct five-byte body for each request path, so each
    caller's typed result body must be the one its own path selects and its request row must arrive
    on the one shared accepted carrier, at ordinals 1 and 2, and the owner lane closes that
    carrier.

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

  The strict TLS 1.3 peer prints `PORT`, then one `LISTENING` line after its listener is ready; the
  check consumes both before it lets the caller connect, so a case never races the peer's startup.
  Its refusal reports `ALERT_SENT` only after the certificate_required alert is on the socket, and
  its verified handshake reports `SUBJECT` without an intervening line, so neither report shifts.
  The strict case's own read deadline is armed on the harness clock; the check adds no wall-clock
  timer, and the bound over the whole run is what ends a body that parks, so the peer is never
  killed mid-exchange and its ephemeral port is not freed under a still-connecting client.

  The TLS material is fixed test-only fixture data under `peer/fixtures/`; it is copied into a temp
  artifact directory and passed as paths. The check never reads generated material from the package
  tree, and both peer binaries are built into that same temp directory. The client-identity cases
  generate their authority, certificate, matching key, second valid key and two unloadable PEM files
  under that directory at run time, so no private key is tracked. A case whose promise is about
  accepted connections starts the peer with `--accept-log <path>` in that same artifact directory;
  the peer appends one `ACCEPT` line per accepted connection and closes the file at accept time, so
  the driver reads a settled count after stopping and reaping the peer, and a stale log is removed
  before that peer starts.

  Run the root dev shell from the repository root, then change into this package inside it before
  compiling the peers and running Lake:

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
      cc -O2 -std=c11 -Wall -Wextra -o "$ARTIFACTS/transport-leanin-mtls-peer" check/MtlsPeer.c -lssl -lcrypto &&
      lake build transport-leanin-check &&
      lake exe transport-leanin-check "$ARTIFACTS/transport-leanin-peer" "$ARTIFACTS/certificates" "$ARTIFACTS/transport-leanin-mtls-peer"'

  The peer executable and certificate directory are required as the first two arguments, or through
  `TRANSPORT_LEANIN_PEER` / `TRANSPORT_LEANIN_CERTIFICATES`; both must name the temp artifact copies,
  never a generated path in the package tree. The optional third argument is the strict TLS 1.3 peer
  executable compiled from `check/MtlsPeer.c`; without it the client-identity cases against that
  peer do not run.
-/
import TransportLeanin
import TransportLeanin.Pool
import Http.Wire.Coding
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Net.Tcp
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

def describeBytesArray (pieces : Array ByteArray) : String :=
  "[" ++ String.intercalate "; " (pieces.toList.map describeBytes) ++ "]"

def checkEqBytesArray (label : String) (expected actual : Array ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"expected {describeBytesArray expected}, got {describeBytesArray actual}"
    pure false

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

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync Error α) :
    IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

/-- Every piece the stream returned, in order, and how it ended. Nothing is flattened here: the
cases decide which sequence they assert. -/
structure Drained where
  pieces : Array Http.StreamPiece
  outcome : Except Error Unit

/-- Pull every returned piece until completion or a typed failure. -/
partial def drain (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (stream : Stream) (pieces : Array Http.StreamPiece) :
    IO Drained := do
  match ← runEA lp e (Stream.read? stream) with
  | .ok none => pure { pieces := pieces, outcome := .ok () }
  | .ok (some piece) => drain lp e stream (pieces.push piece)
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

/-- Three distinct 2048-byte upload pieces, so the 6144-byte total exceeds 4 KiB while each
piece stays within 4 KiB and an unknown-length source must frame one wire chunk per piece. -/
def uploadPieces : Array ByteArray :=
  #[ByteArray.mk (Array.ofFn (fun (_ : Fin 2048) => (0x11 : UInt8))),
    ByteArray.mk (Array.ofFn (fun (_ : Fin 2048) => (0x22 : UInt8))),
    ByteArray.mk (Array.ofFn (fun (_ : Fin 2048) => (0x33 : UInt8)))]

/-- An unknown-length source that starts a fresh cursor at piece zero each time it is opened. -/
def uploadSource : BodySource :=
  { length := none
    openReader := do
      let cursor ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← cursor.get
        match uploadPieces[index]? with
        | some piece =>
            cursor.set (index + 1)
            pure (.piece piece)
        | none => pure .end } }

def uploadRequest (port : Nat) : Request :=
  { method := .post
    url := { plainUrl port with path := "/upload" }
    bodySource := some uploadSource }

/-- A source over fixed pieces with a declared length, starting a fresh cursor at piece zero on
every open. -/
def fixedBodySource (length : Nat) (pieces : Array ByteArray) : BodySource :=
  { length := some length
    openReader := do
      let cursor ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← cursor.get
        match pieces[index]? with
        | some piece =>
            cursor.set (index + 1)
            pure (.piece piece)
        | none => pure .end } }

/-- The short body source: five declared bytes supplied as two pieces totalling three. -/
def shortBodyPieces : Array ByteArray :=
  #[ByteArray.mk #[0x41, 0x00], ByteArray.mk #[0xFF]]

/-- The short source's actual bytes, which are all the carrier may carry under its declaration. -/
def shortBody : ByteArray := ByteArray.mk #[0x41, 0x00, 0xFF]

/-- The short source's declared `Content-Length`: more than the three bytes it supplies. -/
def shortBodyDeclared : Nat := 5

/-- The overlong body source: five declared bytes supplied as two pieces totalling seven. Its first
piece fills the declaration exactly, so the adapter must refuse the second piece whole. -/
def overlongBodyPieces : Array ByteArray :=
  #[ByteArray.mk #[0x41, 0x00, 0xFF, 0x42, 0x43], ByteArray.mk #[0xDE, 0xAD]]

/-- The overlong source's first piece, which is exactly what the carrier may receive under its
declaration. -/
def overlongBody : ByteArray := ByteArray.mk #[0x41, 0x00, 0xFF, 0x42, 0x43]

/-- The overlong source's declared `Content-Length`: less than the seven bytes it supplies. -/
def overlongBodyDeclared : Nat := 5

/-- The raw control request's seven body bytes, declared as five by the control client. -/
def controlBody : ByteArray := ByteArray.mk #[0x43, 0x54, 0x4C, 0x30, 0x31, 0x32, 0x33]

/-- A source over fixed pieces that counts every byte it actually yields. The counter binds the
carrier's received body to the source rather than to the request value. -/
def countedBodySource (length : Nat) (pieces : Array ByteArray) :
    IO (BodySource × IO.Ref Nat) := do
  let yielded ← IO.mkRef (0 : Nat)
  let source : BodySource :=
    { length := some length
      openReader := do
        let cursor ← IO.mkRef (0 : Nat)
        pure { next := do
          let index ← cursor.get
          match pieces[index]? with
          | some piece =>
              cursor.set (index + 1)
              yielded.set ((← yielded.get) + piece.size)
              pure (.piece piece)
          | none => pure .end } }
  pure (source, yielded)

/-- A request-body source that supplies exactly `prefix` on its first pull, then announces the
second pull and blocks on `release` before supplying `remainder`. A third pull reports the end.
`pulls` counts every `next` call, and `ended` resolves only when a pull reached the end, which a
client that never adopts the released remainder never does. -/
structure GatedBodySource where
  source : BodySource
  pulls : IO.Ref Nat
  secondEntered : IO.Promise Unit
  secondReturned : IO.Promise Unit
  ended : IO.Promise Unit
  release : IO.Promise Unit
  firstSize : Nat

def gatedBodySource (firstPiece restPiece : ByteArray) : IO GatedBodySource := do
  let pulls ← IO.mkRef (0 : Nat)
  let secondEntered ← (IO.Promise.new : IO (IO.Promise Unit))
  let secondReturned ← (IO.Promise.new : IO (IO.Promise Unit))
  let ended ← (IO.Promise.new : IO (IO.Promise Unit))
  let release ← (IO.Promise.new : IO (IO.Promise Unit))
  let source : BodySource :=
    { length := some (firstPiece.size + restPiece.size)
      openReader := do
        let cursor ← IO.mkRef (0 : Nat)
        pure { next := do
          let index ← cursor.get
          cursor.set (index + 1)
          pulls.modify (· + 1)
          if index == 0 then
            pure (.piece firstPiece)
          else if index == 1 then do
            secondEntered.resolve ()
            let _ ← IO.wait release.result?
            secondReturned.resolve ()
            pure (.piece restPiece)
          else do
            ended.resolve ()
            pure .end } }
  pure {
    source, pulls, secondEntered, secondReturned, ended, release
    firstSize := firstPiece.size }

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
  /-- Write one line to the peer's standard input. `trickle` releases one body byte per line; the
  other modes never read their input, so a line they do not expect is buffered and ignored. -/
  sendLine : String → IO Unit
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
removed, so the lines the peer appends are this process's own accepted connections. The peer's
standard input is a pipe the check owns: `trickle` releases one body byte per line, and every other
mode ignores input, so the pipe is inert outside that mode. -/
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
    stdin := .piped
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
    let sendLine : String → IO Unit := fun text => do
      child.stdin.putStr (text ++ "\n")
      child.stdin.flush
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
    pure { port := port, ready := ready, nextLine := nextLine, sendLine := sendLine,
           stop := stop }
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

/-! ## The structured loopback report

The carrier cases read the rows the package-local peer prints on its standard output: one
`ACCEPT <id>` row per accepted carrier, one `REQUEST <accept> <ordinal> <bytes> <hex head>` row
per complete request head, one `BODY <accept> <declared> <received> <excess> <hex body>` row from
the declared-body detector, one `BYTES <accept> <count>` row with every byte read through EOF, and
a `DONE` row once the peer completed its script. Parsing the rows into carrier, request, body and
byte records before asserting binds each actual head and body row to the carrier it arrived on and
proves the carrier's received body total; the head and body bytes are the peer's own copy, not a
rendering of the request value. -/

structure PeerRequest where
  /-- The accepted carrier the request arrived on. -/
  accept : Nat
  /-- The request's ordinal on that carrier, counting from one. -/
  ordinal : Nat
  /-- The complete request head exactly as the peer received it. -/
  head : ByteArray

/-- One request-body chunk the peer parsed: its carrier, its chunk ordinal, and its payload. -/
structure PeerChunk where
  accept : Nat
  ordinal : Nat
  bytes : ByteArray

/-- One declared-body report row: the carrier, the request head's declared count, every body byte
the peer read through EOF, the bytes beyond the declaration, and the body bytes themselves. -/
structure PeerBody where
  accept : Nat
  declared : Nat
  received : Nat
  excess : Nat
  payload : ByteArray

structure PeerReport where
  /-- The accepted carriers, in accept order. -/
  accepts : Array Nat
  /-- The complete request heads the peer received, in arrival order. -/
  requests : Array PeerRequest
  /-- The request-body chunks the peer parsed, in arrival order. -/
  chunks : Array PeerChunk
  /-- The declared-body rows the peer reported, in arrival order. -/
  bodies : Array PeerBody
  /-- Every byte count the peer reported, keyed by accepted carrier. -/
  bytes : Array (Nat × Nat)
  /-- Whether the peer reported that it completed its script. -/
  settled : Bool

def hexNibble? (character : Char) : Option Nat :=
  if '0' ≤ character && character ≤ '9' then
    some (character.toNat - '0'.toNat)
  else if 'a' ≤ character && character ≤ 'f' then
    some (10 + character.toNat - 'a'.toNat)
  else if 'A' ≤ character && character ≤ 'F' then
    some (10 + character.toNat - 'A'.toNat)
  else
    none

def parseHex (text : String) : Option ByteArray :=
  let rec go : List Char → Array UInt8 → Option (Array UInt8)
    | [], bytes => some bytes
    | high :: low :: rest, bytes =>
        match hexNibble? high, hexNibble? low with
        | some high, some low => go rest (bytes.push (UInt8.ofNat (high * 16 + low)))
        | _, _ => none
    | _, _ => none
  (go text.toList #[]).map ByteArray.mk

/-- One parsed report row. -/
inductive PeerRow where
  | accept (id : Nat)
  | request (request : PeerRequest)
  | chunk (chunk : PeerChunk)
  | body (body : PeerBody)
  | bytes (accept : Nat) (count : Nat)
  | settled
  | malformed (row : String)

def parsePeerRow (row : String) : PeerRow :=
  match row.splitOn " " with
  | ["ACCEPT", id] =>
      match id.toNat? with
      | some id => .accept id
      | none => .malformed row
  | ["REQUEST", accept, ordinal, byteCount, hex] =>
      match accept.toNat?, ordinal.toNat?, byteCount.toNat?, parseHex hex with
      | some accept, some ordinal, some byteCount, some head =>
          if head.size == byteCount && !head.isEmpty then
            .request { accept, ordinal, head }
          else
            .malformed row
      | _, _, _, _ => .malformed row
  | ["CHUNK", accept, ordinal, byteCount, hex] =>
      match accept.toNat?, ordinal.toNat?, byteCount.toNat?, parseHex hex with
      | some accept, some ordinal, some byteCount, some bytes =>
          if bytes.size == byteCount then
            .chunk { accept, ordinal, bytes }
          else
            .malformed row
      | _, _, _, _ => .malformed row
  | ["BODY", accept, declared, received, excess, hex] =>
      match accept.toNat?, declared.toNat?, received.toNat?, excess.toNat?, parseHex hex with
      | some accept, some declared, some received, some excess, some payload =>
          if payload.size == received then
            .body { accept, declared, received, excess, payload }
          else
            .malformed row
      | _, _, _, _, _ => .malformed row
  | ["BYTES", accept, count] =>
      match accept.toNat?, count.toNat? with
      | some accept, some count => .bytes accept count
      | _, _ => .malformed row
  | ["DONE"] => .settled
  | _ => .malformed row

/-- Split the peer's output rows into accepted carriers, request records, declared-body records,
per-carrier byte counts, the settle row, and any row the check could not parse. A request row whose
byte count disagrees with its head bytes is malformed, and so is a declared-body row whose received
count disagrees with its payload bytes, so a truncated report is never read as a complete head or a
complete body. -/
def parseReport (rows : Array String) : PeerReport × Array String :=
  let accepts := rows.filterMap fun row =>
    match parsePeerRow row with
    | .accept id => some id
    | _ => none
  let requests := rows.filterMap fun row =>
    match parsePeerRow row with
    | .request request => some request
    | _ => none
  let chunks := rows.filterMap fun row =>
    match parsePeerRow row with
    | .chunk chunk => some chunk
    | _ => none
  let bodies := rows.filterMap fun row =>
    match parsePeerRow row with
    | .body body => some body
    | _ => none
  let bytes := rows.filterMap fun row =>
    match parsePeerRow row with
    | .bytes accept count => some (accept, count)
    | _ => none
  let settled := rows.any fun row =>
    match parsePeerRow row with
    | .settled => true
    | _ => false
  let malformed := rows.filter fun row =>
    match parsePeerRow row with
    | .malformed _ => true
    | _ => false
  ({ accepts, requests, chunks, bodies, bytes, settled }, malformed)

structure ReportPeer where
  port : Nat
  child : IO.Process.Child { stdin := .null, stdout := .piped, stderr := .inherit }

/-- Start the peer in one structured report mode and read the port it binds. The peer prints its
report rows after the port line; the check reads them once the carrier path it drives has ended. -/
def startReportPeer (executable mode : String) : IO ReportPeer := do
  let child : IO.Process.Child { stdin := .null, stdout := .piped, stderr := .inherit } ←
    IO.Process.spawn {
      cmd := executable
      args := #[mode]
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
  | some port => pure { port, child }
  | none => do
      try child.kill catch _ => pure ()
      throw (IO.userError s!"the peer printed {reprStr text} instead of a port line")

/-- Read the peer's settled report: every row it printed, its exit status, and the parsed records.
The peer exits after the carrier reaches EOF, so reading to the end of its standard output is the
same observation as its completion. -/
def finishReportPeer (peer : ReportPeer) : IO (PeerReport × Array String × UInt32) := do
  let text ← peer.child.stdout.readToEnd
  let exitCode ← peer.child.wait
  let rows := ((text.splitOn "\n").filter (fun row => !row.isEmpty)).toArray
  let (report, malformed) := parseReport rows
  pure (report, malformed, exitCode)

/-- Run one report case against a peer the check starts. A case that throws before its carrier
reached the peer leaves the report unread; the peer is then killed so the run cannot wait for a
request that is never sent. -/
def withReportPeer (executable mode : String) (body : ReportPeer → IO Bool) : IO Bool := do
  try
    let peer ← startReportPeer executable mode
    let result ←
      try body peer
      catch error => do
        reportFailure s!"peer {mode}: the report case completes" (toString error)
        try peer.child.kill catch _ => pure ()
        pure false
    pure result
  catch error => do
    reportFailure s!"peer {mode}: the report peer starts" (toString error)
    pure false

/-- Abandon a report case before its carrier reached the peer, because the peer's report would
otherwise wait for a request this run never sends. The recorded failures carry the reason. -/
def abandonCarrierCase : IO Bool :=
  throw (IO.userError "the carrier never reached the peer")

/-- Every value of one response field, so a repeated field is not hidden by the first. -/
def headerValues (headers : Array Header) (name : String) : Array String :=
  headers.filterMap fun header =>
    if header.nameEq name then some header.value else none

def reportedHeadText (request : PeerRequest) : String :=
  (String.fromUTF8? request.head).getD ""

/-- Every value of one field in an actual request head the peer received. This is the detector the
one-shot case affirms with exactly one `Connection: close` before the reusable case asserts the
field's absence. -/
def requestHeadValues (head name : String) : List String :=
  (head.splitOn "\r\n").filterMap fun line =>
    match line.splitOn ":" with
    | field :: value :: rest =>
        if field.trimAscii.toString.toLower == name.toLower then
          some (String.intercalate ":" (value :: rest)).trimAscii.toString
        else
          none
    | _ => none

/-- The `Connection` values of one actual request head the peer reported. -/
def reportedConnectionValues (request : PeerRequest) : List String :=
  requestHeadValues (reportedHeadText request) "connection"

/-- The request line of one actual request head the peer reported. -/
def reportedRequestLine (request : PeerRequest) : String :=
  match (reportedHeadText request).splitOn "\r\n" with
  | line :: _ => line
  | [] => ""

/-- The decimal `Content-Length` the peer parsed from one actual request head. -/
def reportedContentLength? (request : PeerRequest) : Option Nat :=
  match requestHeadValues (reportedHeadText request) "content-length" with
  | [value] => value.toNat?
  | _ => none

/-- The one declared-body row of a settled report, or `none` when the peer reported another
count. -/
def onlyBody? (report : PeerReport) : Option PeerBody :=
  match report.bodies with
  | #[body] => some body
  | _ => none

/-- Assert one declared-body row against the request head the peer parsed: the row belongs to that
head's carrier, its declaration is that head's `Content-Length`, and its received body, excess and
payload are the expected ones. -/
def checkDeclaredBody (label : String) (report : PeerReport) (declaredCount : Nat)
    (expected : ByteArray) (expectedExcess : Nat) : IO Bool :=
  match report.requests, onlyBody? report with
  | #[head], some body => do
      let carrier ← checkEq s!"{label}: the body row belongs to the request's carrier"
        head.accept body.accept
      let declaration ← checkEq
        s!"{label}: the body row's declaration is the head's Content-Length"
        (reportedContentLength? head) (some body.declared)
      let declared ← checkEq s!"{label}: the peer read the declared {declaredCount} bytes"
        declaredCount body.declared
      let received ← checkEq s!"{label}: the peer received every body byte through EOF"
        expected.size body.received
      let excess ← checkEq s!"{label}: the peer reported the bytes beyond the declaration"
        expectedExcess body.excess
      let payload ← checkEqBytes s!"{label}: the received body bytes are the source's bytes"
        expected body.payload
      pure (carrier && declaration && declared && received && excess && payload)
  | _, _ => do
      reportFailure s!"{label}: the peer reported one request head and one body row"
        s!"got {report.requests.size} request rows and {report.bodies.size} body rows"
      pure false

/-- Run the peer executable as the raw control client for one declared-body port and return its
exit status. The client is the same program's own loopback socket path, so the detector's positive
control uses no shell utility and no public network. -/
def runPeerControl (executable : String) (port : Nat) : IO UInt32 := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #["declared-body-client", toString port]
    stdin := .null
    stdout := .inherit
    stderr := .inherit }
  child.wait

/-- Assert the settled peer report: the peer exited successfully, every row parsed, the peer
completed its script, and the accept ids and `(accept, ordinal)` request bindings are exactly the
expected ones. -/
def checkPeerReport (label : String) (report : PeerReport) (malformed : Array String)
    (exitCode : UInt32) (accepts : Array Nat) (bindings : Array (Nat × Nat)) : IO Bool := do
  let exited ← checkEq s!"{label}: the peer exits successfully" 0 exitCode
  let parsed ← checkTrue s!"{label}: every peer report row is well formed" malformed.isEmpty
  let settled ← checkTrue s!"{label}: the peer completed its script" report.settled
  let accepted ← checkEq s!"{label}: the accepted carriers" accepts report.accepts
  let bound ← checkEq s!"{label}: each request is bound to the carrier it arrived on"
    bindings (report.requests.map fun request => (request.accept, request.ordinal))
  pure (exited && parsed && settled && accepted && bound)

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
def runScriptedExchange (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (peer : Peer) (armed : Armed) (controls : Controls)
    (signal : IO Unit) : IO (Option (Except Error Stream)) := do
  let orchestrator ← IO.asTask (orchestrate peer armed signal) _root_.Task.Priority.dedicated
  let exchange := resolveOnFinish armed
    (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls)
  let result ← runEA lp e exchange
  match result with
  | .ok stream => do
      let _ ← runEA lp e (Stream.close stream)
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

def checkFixedLength (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "normal" none fun peer => do
    let controls ← unscriptedControls e
    match ← runEA lp e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "fixed-length exchange: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      let status ← checkEq "fixed-length exchange: the status is 200"
        200 stream.response.status.code
      let length ← checkEq "fixed-length exchange: Content-Length is 5 octets"
        (some "5") (headerOf? stream.response.headers "content-length")
      let drained ← drain lp e stream #[]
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

/-- An unknown-length body source larger than 4 KiB is written as one HTTP chunk per nonempty
source piece. The peer parses the request's chunked framing and reports each payload, so the check
binds the actual wire chunk boundaries to the source's pieces rather than to the request value. -/
def checkStreamingUpload (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withReportPeer executable "stream-upload" fun peer => do
    let controls ← unscriptedControls e
    let request := uploadRequest peer.port
    match ← runEA lp e (openStream (exchangeConfig none) request controls) with
    | .error error => do
        reportFailure "streaming upload: the exchange returns a stream" (toString error)
        abandonCarrierCase
    | .ok stream => do
        let status ← checkEq "streaming upload: the status is 200"
          200 stream.response.status.code
        let drained ← drain lp e stream #[]
        let body ← checkEqBytes "streaming upload: the response body arrives whole"
          fixedBody (dataBytes drained.pieces)
        let complete ← checkCompleted "streaming upload: the exchange completes"
          drained.outcome
        let closed ← checkCompleted "streaming upload: the stream closes explicitly"
          (← runEA lp e (Stream.close stream))
        let (report, malformed, exitCode) ← finishReportPeer peer
        let exited ← checkEq "streaming upload: the peer exits successfully" 0 exitCode
        let parsed ← checkTrue "streaming upload: every peer report row is well formed"
          malformed.isEmpty
        let settled ← checkTrue "streaming upload: the peer completed its report"
          report.settled
        let oneRequest ← checkEq "streaming upload: the peer saw one request"
          1 report.requests.size
        let count ← checkEq "streaming upload: one chunk per nonempty source piece"
          uploadPieces.size report.chunks.size
        let payloads ← checkEqBytesArray
          "streaming upload: the chunk payloads are the source pieces exactly and in order"
          uploadPieces (report.chunks.map (fun chunk => chunk.bytes))
        let bindings ← checkEq "streaming upload: each chunk belongs to the one carrier, in order"
          ((List.range uploadPieces.size).toArray.map (fun index => (1, index + 1)))
          (report.chunks.map (fun chunk => (chunk.accept, chunk.ordinal)))
        pure (status && body && complete && closed && exited && parsed && settled
          && oneRequest && count && payloads && bindings)

/-- A short known-length source supplies three bytes under a declared five. The peer reads the
actual request head and the body through EOF, reports the partial body without waiting for more,
and exits successfully; the exchange returns the typed body-length refusal, and the source's own
counter confirms the three bytes it yielded. -/
def checkShortBodySource (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withReportPeer executable "declared-body" fun peer => do
    let controls ← unscriptedControls e
    let (source, yielded) ← countedBodySource shortBodyDeclared shortBodyPieces
    let request : Request :=
      { method := .post
        url := { plainUrl peer.port with path := "/body" }
        bodySource := some source }
    match ← runEA lp e (openStream (exchangeConfig none) request controls) with
    | .ok stream => do
        reportFailure
          "short body source: the exchange returns the typed body-length refusal"
          "the exchange returned a stream instead"
        let _ ← runEA lp e (Stream.close stream)
        let _ ← finishReportPeer peer
        pure false
    | .error error => do
        let refused ←
          match error with
          | .sendFailed _ =>
              checkTrue "short body source: the exchange returns the typed body-length refusal" true
          | other =>
              checkThat "short body source: the exchange returns the typed body-length refusal"
                s!"the exchange ended as {reprStr other}" false
        let (report, malformed, exitCode) ← finishReportPeer peer
        let reportOk ← checkPeerReport "short body source" report malformed exitCode #[1] #[(1, 1)]
        let headOk ←
          match report.requests with
          | #[head] =>
              checkEq "short body source: the request head declares five bytes"
                (some shortBodyDeclared) (reportedContentLength? head)
          | _ => do
              reportFailure "short body source: the peer reported one request head"
                s!"got {report.requests.size} request rows"
              pure false
        let bodyOk ← checkDeclaredBody "short body source" report shortBodyDeclared shortBody 0
        let shorter ←
          match onlyBody? report with
          | some body =>
              checkTrue "short body source: the received body is shorter than its declaration"
                (body.received < body.declared)
          | none => pure false
        let got ← yielded.get
        let sourceOk ←
          match onlyBody? report with
          | some body =>
              checkEq "short body source: the received body equals the source's yielded total"
                got body.received
          | none => pure false
        let counted ← checkEq "short body source: the source yielded exactly three bytes"
          shortBody.size got
        pure (refused && reportOk && headOk && bodyOk && shorter && sourceOk && counted)

/-- An overlong known-length source supplies seven bytes under a declared five. Before the actual
adapter request, the same peer mode receives a raw loopback control request declaring five bytes
with a seven-byte body; its through-EOF detector reports seven received with two excess, which is
the positive control for the no-excess report on the adapter's request. The adapter refuses the
second whole piece before writing: the peer reads exactly the declared five bytes with no excess,
the source's counter shows all seven yielded, and the exchange returns the typed body-length
refusal. -/
def checkOverlongBodySource (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool := do
  let controlOk ← withReportPeer executable "declared-body" fun peer => do
    let clientExit ← runPeerControl executable peer.port
    let clientExited ← checkEq
      "overlong body source control: the raw client exits successfully" 0 clientExit
    let (report, malformed, exitCode) ← finishReportPeer peer
    let reportOk ← checkPeerReport "overlong body source control" report malformed exitCode
      #[1] #[(1, 1)]
    let headOk ←
      match report.requests with
      | #[head] =>
          checkEq "overlong body source control: the request head declares five bytes"
            (some overlongBodyDeclared) (reportedContentLength? head)
      | _ => do
          reportFailure "overlong body source control: the peer reported one request head"
            s!"got {report.requests.size} request rows"
          pure false
    let positive ←
      match onlyBody? report with
      | some body =>
          checkTrue "overlong body source control: the detector reports the body beyond its declaration"
            (body.received > body.declared &&
              body.excess == body.received - body.declared)
      | none => pure false
    let bodyOk ← checkDeclaredBody "overlong body source control" report overlongBodyDeclared
      controlBody (controlBody.size - overlongBodyDeclared)
    pure (clientExited && reportOk && headOk && positive && bodyOk)
  let sourceOk ← withReportPeer executable "declared-body" fun peer => do
    let controls ← unscriptedControls e
    let (source, yielded) ← countedBodySource overlongBodyDeclared overlongBodyPieces
    let request : Request :=
      { method := .post
        url := { plainUrl peer.port with path := "/body" }
        bodySource := some source }
    match ← runEA lp e (openStream (exchangeConfig none) request controls) with
    | .ok stream => do
        reportFailure
          "overlong body source: the exchange returns the typed body-length refusal"
          "the exchange returned a stream instead"
        let _ ← runEA lp e (Stream.close stream)
        let _ ← finishReportPeer peer
        pure false
    | .error error => do
        let refused ←
          match error with
          | .sendFailed _ =>
              checkTrue "overlong body source: the exchange returns the typed body-length refusal" true
          | other =>
              checkThat "overlong body source: the exchange returns the typed body-length refusal"
                s!"the exchange ended as {reprStr other}" false
        let (report, malformed, exitCode) ← finishReportPeer peer
        let reportOk ← checkPeerReport "overlong body source" report malformed exitCode
          #[1] #[(1, 1)]
        let headOk ←
          match report.requests with
          | #[head] =>
              checkEq "overlong body source: the request head declares five bytes"
                (some overlongBodyDeclared) (reportedContentLength? head)
          | _ => do
              reportFailure "overlong body source: the peer reported one request head"
                s!"got {report.requests.size} request rows"
              pure false
        let bodyOk ← checkDeclaredBody "overlong body source" report overlongBodyDeclared
          overlongBody 0
        let noExcess ←
          match onlyBody? report with
          | some body =>
              checkEq "overlong body source: the peer observed no body excess"
                0 body.excess
          | none => pure false
        let refusedWhole ←
          match onlyBody? report with
          | some body =>
              checkTrue "overlong body source: the refused second piece never reached the carrier"
                (body.payload == overlongBody)
          | none => pure false
        let got ← yielded.get
        let counted ← checkEq
          "overlong body source: the source yielded all seven bytes"
          (overlongBodyPieces.foldl (fun total piece => total + piece.size) 0) got
        pure (refused && reportOk && headOk && bodyOk && noExcess && refusedWhole && counted)
  pure (controlOk && sourceOk)

def checkChunked (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "chunked" none fun peer => do
    let controls ← unscriptedControls e
    match ← runEA lp e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "chunked exchange: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      let status ← checkEq "chunked exchange: the status is 200" 200 stream.response.status.code
      let encoding ← checkEq "chunked exchange: Transfer-Encoding is chunked"
        (some "chunked") (headerOf? stream.response.headers "transfer-encoding")
      let drained ← drain lp e stream #[]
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
def checkCloseDelimited (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "close" none fun peer => do
    let controls ← unscriptedControls e
    match ← runEA lp e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "close-delimited exchange: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      let status ← checkEq "close-delimited exchange: the status is 200"
        200 stream.response.status.code
      let drained ← drain lp e stream #[]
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
def checkStreamClose (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "hold" none fun peer => do
    let controls ← unscriptedControls e
    match ← runEA lp e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "stream close: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      peer.ready
      let first ← runEA lp e (Stream.read? stream)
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
      let firstClose ← runEA lp e (Stream.close stream)
      let secondClose ← runEA lp e (Stream.close stream)
      let firstOk ← checkCompleted
        "stream close: the first close completes the carrier release" firstClose
      let secondOk ← checkCompleted
        "stream close: a second close is idempotent" secondClose
      pure (body && firstOk && secondOk)

/-! ## Scripted deadline and cancellation -/

def checkDeadline (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "stall" none fun peer => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let armed ← Armed.new
    let stop ← neverSetStop
    let controls ← harnessControls e hc armed stop (Std.Time.Millisecond.Offset.ofNat 2000)
    let signal : IO Unit := do
      let _ ← LeanIn.Runtime.HarnessClock.advance hc
      pure ()
    let result? ← runScriptedExchange lp e peer armed controls signal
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

def checkDeadlineControl (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "normal" none fun peer => do
    let controls ← boundedHarnessControls e 5000
    match ← runEA lp e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "deadline control: an exchange that answers before its bound was expected"
        (toString error)
      pure false
    | .ok stream => do
      let drained ← drain lp e stream #[]
      let body ← checkEqBytes "deadline control: the body arrives before any bound fires"
        fixedBody (dataBytes drained.pieces)
      let complete ← checkCompleted
        "deadline control: an exchange that answers before its bound completes normally"
        drained.outcome
      pure (body && complete)

def checkCancellation (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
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
    let result? ← runScriptedExchange lp e peer armed controls signal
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

def checkCancellationControl (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "normal" none fun peer => do
    let controls ← boundedHarnessControls e 5000
    match ← runEA lp e (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
      reportFailure "cancellation control: a fixed-length response was expected" (toString error)
      pure false
    | .ok stream => do
      let drained ← drain lp e stream #[]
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
def checkTlsVerified (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool := do
  let logPath := acceptLogPath executable "tls-verified"
  withLoggedPeer executable "tls" (tlsMaterial certsDir) logPath fun peer => do
    let controls ← unscriptedControls e
    let config : Config := exchangeConfig (some (certsDir ++ "/ca.crt"))
    match ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .error error => do
      reportFailure "TLS verified exchange: a verified response was expected" (toString error)
      pure false
    | .ok stream => do
      let status ← checkEq "TLS verified exchange: the status is 200"
        200 stream.response.status.code
      let length ← checkEq "TLS verified exchange: Content-Length is 5 octets"
        (some "5") (headerOf? stream.response.headers "content-length")
      let drained ← drain lp e stream #[]
      let body ← checkEqBytes "TLS verified exchange: the binary body arrives whole"
        fixedBody (dataBytes drained.pieces)
      let complete ← checkCompleted "TLS verified exchange: the verified exchange completes"
        drained.outcome
      let accepted ← readAcceptLog logPath
      let connections ← checkEq
        "TLS verified exchange: the peer accepts exactly one TCP connection"
        #["ACCEPT"] accepted
      pure (status && length && body && complete && connections)

/-- Pull the public sending route until its terminal `none`. A typed failure is returned as an
error; the events before the terminal `none` are returned in order. -/
private partial def drainSendingExchange (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (exchange : Exchange)
    (events : Array ExchangeEvent) (fuel : Nat) : IO (Except Error (Array ExchangeEvent)) := do
  if fuel == 0 then
    pure (.ok events)
  else
    match ← runEA lp e (Exchange.nextEventWhileSending exchange) with
    | .error error => pure (.error error)
    | .ok none => pure (.ok events)
    | .ok (some event) => drainSendingExchange lp e exchange (events.push event) (fuel - 1)

/-- Run the peer executable as the raw TLS control client for one bounded-prefix port and return
its exit status. The client verifies the peer against the artifact directory's trusted root at the
`localhost` name, so the drain's positive control uses the same program and the same credentials as
the target exchange, with no shell utility and no public network. -/
def runTlsPrefixControl (executable : String) (port : Nat) (caFile : String) : IO UInt32 := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #["tls-prefix-client", toString port, "--ca", caFile, "--host", "localhost"]
    stdin := .null
    stdout := .inherit
    stderr := .inherit }
  child.wait

/-- The affirmative control for the bounded-prefix drain, run before the gated exchange against the
same peer mode in the same invocation: the control client sends four request-body bytes with the
head, waits for the peer's 200 head, and only then sends four known application bytes and its
close_notify. The peer reports the prefix it read, the response it wrote, and the four-byte suffix
it drained, so a drain that always reported zero cannot satisfy this case. -/
def checkTlsPrefixDrainControl (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-prefix-response" (tlsMaterial certsDir) fun peer => do
    let clientExit ← runTlsPrefixControl executable peer.port (certsDir ++ "/ca.crt")
    let clientExited ← checkEq
      "TLS prefix drain control: the control client exits successfully" 0 clientExit
    if !clientExited then
      pure false
    else do
      let prefixOk ← checkEq
        "TLS prefix drain control: the peer reads exactly the request-body prefix"
        "PREFIX 4" (← peer.nextLine)
      let wroteOk ← checkEq
        "TLS prefix drain control: the peer wrote the response before the suffix"
        "WROTE 4" (← peer.nextLine)
      let suffixOk ← checkEq
        "TLS prefix drain control: the same drain reports the post-head suffix"
        "SUFFIX 4" (← peer.nextLine)
      pure (prefixOk && wroteOk && suffixOk)

/-- A verified HTTPS exchange over the peer's bounded-prefix mode: the peer reads a defined
request-body prefix and confirms it wrote the response before the gated second source pull is
released, so the public final head arrives while the source is unexhausted and the pull count is
two; the parsed tail then completes, and completion is followed by one typed `sendFailed` refusal
and terminal pulls from both routes. -/
def checkTlsPrefixResponseWhileSending (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) :
    IO Bool :=
  withPeer executable "tls-prefix-response" (tlsMaterial certsDir) fun peer => do
    let firstPiece := utf8 "abcd"
    let restPiece := utf8 "efgh"
    let source ← gatedBodySource firstPiece restPiece
    let controls ← unscriptedControls e
    let config := exchangeConfig (some (certsDir ++ "/ca.crt"))
    let request : Request :=
      { method := .post
        url := { tlsUrl peer.port with path := "/prefix-response" }
        bodySource := some source.source }
    match ← runEA lp e (openExchange config request controls) with
    | .error error => do
        reportFailure "tls-prefix-response-while-sending: the route opens" (toString error)
        pure false
    | .ok exchange => do
        let stepOutcome ← runEA lp e (Exchange.nextEventWhileSending exchange)
        try
          let _ ← IO.wait source.secondEntered.result?
          let prefixLine ← peer.nextLine
          let wroteLine ← peer.nextLine
          let prefixOk ← checkEq
            "tls-prefix-response-while-sending: the peer reads exactly the request-body prefix before answering"
            "PREFIX 4" prefixLine
          let wroteOk ← checkEq
            "tls-prefix-response-while-sending: the peer wrote the response before the callback is released"
            "WROTE 4" wroteLine
          let outcome := stepOutcome
          let result : Except Error (Option ExchangeEvent) ←
            match outcome with
            | .error error => do
                reportFailure "tls-prefix-response-while-sending: the step completes"
                  (toString error)
                pure (.ok none)
            | .ok value => pure (.ok value)
          let head? ←
            match result with
            | .ok (some (.head head)) => pure (some head)
            | .error error => do
                reportFailure
                  "tls-prefix-response-while-sending: the step returns a response head"
                  (toString error)
                pure none
            | .ok none => do
                reportFailure
                  "tls-prefix-response-while-sending: the step returns a response head"
                  "the exchange ended without a head"
                pure none
            | .ok (some (.piece _)) => do
                reportFailure
                  "tls-prefix-response-while-sending: the step returns a response head"
                  "a non-head event arrived first"
                pure none
          let delivered ← checkTrue
            "tls-prefix-response-while-sending: the step returns the final 200 head"
            head?.isSome
          let statusOk ←
            match head? with
            | some head =>
                checkEq "tls-prefix-response-while-sending: the status is 200"
                  200 head.status.code
            | none => pure false
          let gated ← checkTrue
            "tls-prefix-response-while-sending: the second source pull is still gated when the head arrives"
            (!(← source.secondReturned.isResolved))
          let pulls ← source.pulls.get
          let ended ← source.ended.isResolved
          let thenOk ← checkThat
            "tls-prefix-response-while-sending: the public head arrives before the source end resolves with the pull count still two"
            s!"source ended {ended}, pulls {pulls}"
            (delivered && !ended && pulls == 2)
          IO.Promise.resolve () source.release
          let _ ← IO.wait source.secondReturned.result?
          let expected? ←
            match Header.of? "X-Trailer" "yes" with
            | .error error => do
                reportFailure "tls-prefix-response-while-sending: expected trailer" (reprStr error)
                pure none
            | .ok header => pure (some header)
          let tailOk ←
            match expected? with
            | none => pure false
            | some expected => do
                let drained ← drainSendingExchange lp e exchange #[] 32
                match drained with
                | .error error => do
                    reportFailure
                      "tls-prefix-response-while-sending: the response stream completes"
                      (toString error)
                    pure false
                | .ok events =>
                    match events.toList with
                    | [.piece (.data bytes), .piece (.trailers fields)] => do
                        let body ← checkEqBytes
                          "tls-prefix-response-while-sending: the tail body is exactly hello"
                          (utf8 "hello") bytes
                        let oneSection ← checkEq
                          "tls-prefix-response-while-sending: the tail is one trailer section"
                          1 fields.size
                        let trailer ← checkEq
                          "tls-prefix-response-while-sending: the trailer section is exactly X-Trailer: yes"
                          #[expected] fields
                        pure (body && oneSection && trailer)
                    | _ => do
                        reportFailure
                          "tls-prefix-response-while-sending: the tail is one data piece then one matching trailer section"
                          s!"got {events.size} events"
                        pure false
          let refused ←
            match ← runEA lp e (Exchange.nextEventWhileSending exchange) with
            | .error (.sendFailed _) => pure true
            | .error error => do
                reportFailure
                  "tls-prefix-response-while-sending: the first pull after completion is the typed send refusal"
                  s!"expected a send failure, got {repr error}"
                pure false
            | .ok _ => do
                reportFailure
                  "tls-prefix-response-while-sending: the first pull after completion is the typed send refusal"
                  "an event or end arrived instead"
                pure false
          let terminalNext ←
            match ← runEA lp e (Exchange.nextEvent exchange) with
            | .ok none => pure true
            | .error error => do
                reportFailure
                  "tls-prefix-response-while-sending: the pull after the refusal is terminal"
                  (toString error)
                pure false
            | .ok (some _) => do
                reportFailure
                  "tls-prefix-response-while-sending: the pull after the refusal is terminal"
                  "another event arrived"
                pure false
          let terminalAgain ←
            match ← runEA lp e (Exchange.nextEventWhileSending exchange) with
            | .ok none => pure true
            | .error error => do
                reportFailure "tls-prefix-response-while-sending: later pulls stay terminal"
                  (toString error)
                pure false
            | .ok (some _) => do
                reportFailure "tls-prefix-response-while-sending: later pulls stay terminal"
                  "another event arrived"
                pure false
          let pullsAfter ← source.pulls.get
          let stable ← checkEq
            "tls-prefix-response-while-sending: no further source pull after the response"
            pulls pullsAfter
          let notAdopted ← checkTrue
            "tls-prefix-response-while-sending: the released remainder is never adopted"
            (!(← source.ended.isResolved))
          let closed ←
            match ← runEA lp e (Exchange.close exchange) with
            | .ok (.ok ()) => pure true
            | .ok (.error error) => do
                reportFailure
                  "tls-prefix-response-while-sending: the exchange closes" (reprStr error)
                pure false
            | .error error => do
                reportFailure
                  "tls-prefix-response-while-sending: the exchange closes" (toString error)
                pure false
          let suffix ←
            if closed then
              let suffixLine ← peer.nextLine
              checkEq
                "tls-prefix-response-while-sending: no post-head request-body byte reaches the peer"
                "SUFFIX 0" suffixLine
            else
              pure false
          pure (prefixOk && wroteOk && delivered && statusOk && gated && thenOk && tailOk
            && refused && terminalNext && terminalAgain && stable && notAdopted && closed
            && suffix)
        finally
          IO.Promise.resolve () source.release

/-- A close-delimited TLS response completed by the peer's `close_notify` is a whole message. -/
def checkTlsClose (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-close" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config := exchangeConfig (some (certsDir ++ "/ca.crt"))
    match ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .error error => do
      reportFailure "TLS close-delimited exchange: a response head was expected" (toString error)
      pure false
    | .ok stream => do
      let drained ← drain lp e stream #[]
      let body ← checkEqBytes
        "TLS close-delimited exchange: the body arrives before the peer's close_notify"
        closeBody (dataBytes drained.pieces)
      let complete ← checkCompleted
        "TLS close-delimited exchange: the peer's close_notify completes the body"
        drained.outcome
      pure (body && complete)

/-- A raw transport end without `close_notify` is the session's truncation. A check that accepted
completion here would hide a truncated message as a whole one. The same carrier is then closed
through the public API: the release succeeds, and only then does the carrier expose the TLS close
notice the session could not send. -/
def checkTlsTruncation (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-truncated" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config := exchangeConfig (some (certsDir ++ "/ca.crt"))
    let request := getRequest (tlsUrl peer.port)
    match ← runEA lp e (connect config request controls) with
    | .error error => do
      reportFailure "TLS truncation: the carrier opens for the request's origin"
        (toString error)
      pure false
    | .ok connection => do
      match ← runEA lp e (Connection.start connection request controls) with
      | .error error => do
        reportFailure "TLS truncation: a response head was expected" (toString error)
        let _ ← runEA lp e (Connection.close connection)
        pure false
      | .ok (.error error) => do
        reportFailure "TLS truncation: a response head was expected" (reprStr error)
        let _ ← runEA lp e (Connection.close connection)
        pure false
      | .ok (.ok stream) => do
        let drained ← drain lp e stream #[]
        let body ← checkEqBytes "TLS truncation: the body before the transport end arrives"
          closeBody (dataBytes drained.pieces)
        let truncated ← checkTrue
          "TLS truncation: a transport end without close_notify is the session's truncation, not completion"
          (match drained.outcome with
           | .error error => error.isTlsTruncated
           | .ok () => false)
        let closed ←
          match ← runEA lp e (Connection.close connection) with
          | .ok (.ok ()) =>
              checkTrue "TLS truncation: the carrier's close succeeds" true
          | .ok (.error error) => do
              reportFailure "TLS truncation: the carrier's close succeeds" (reprStr error)
              pure false
          | .error error => do
              reportFailure "TLS truncation: the carrier's close succeeds" (toString error)
              pure false
        if !closed then
          pure false
        else
          match ← runEA lp e (Connection.closeNote? connection) with
          | .error error => do
              reportFailure
                "TLS truncation: the successful close exposes the unsent TLS close notice"
                (toString error)
              pure false
          | .ok observed =>
              let noteOk ← checkThat
                "TLS truncation: the successful close exposes the unsent TLS close notice"
                s!"the close note was {reprStr observed}"
                (match observed with
                 | some (.tlsFailed _) => true
                 | _ => false)
              pure (body && truncated && closed && noteOk)

/-- An untrusted anchor refuses the exchange with a typed TLS failure; it never downgrades to
plaintext or accepts an unverified peer. -/
def checkTlsTrustRefusal (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config := exchangeConfig (some (certsDir ++ "/untrusted.crt"))
    match ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls) with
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

/-- A trusted anchor does not make a certificate valid for another URL hostname. The URL uses the
peer's loopback address, while the fixture certificate is valid for `localhost`; refusal at
`openStream` means no HTTP response stream was produced. -/
def checkTlsNameRefusal (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config := exchangeConfig (some (certsDir ++ "/ca.crt"))
    let url : Url := { tlsUrl peer.port with host := "127.0.0.1" }
    match ← runEA lp e (openStream config (getRequest url) controls) with
    | .ok stream => do
      let _ ← runEA lp e (Stream.close stream)
      reportFailure "TLS name refusal: a trusted certificate for another hostname must be refused"
        "the exchange produced a response stream"
      pure false
    | .error error =>
      checkEq
        "TLS name refusal: the trusted CA's certificate name mismatch is refused before a response"
        (Error.tlsFailed .hostnameMismatch) error


/-! ## TLS ALPN and read geometry -/

/-- A TLS exchange that offers only `h2` and whose peer selects it is exactly `unsupportedAlpn`:
the adapter must refuse the negotiated protocol before it writes an HTTP/1.1 request. The peer
reports what its decrypted channel saw, so the assertion binds the refusal to the absence of a
request rather than to the error value alone. -/
def checkAlpnRefusal (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-alpn-h2" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with tlsAlpn := #["h2"] }
    let result ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls)
    let observed ← peer.nextLine
    match result with
    | .ok stream => do
        let _ ← runEA lp e (Stream.close stream)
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
def checkAlpnControl (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-alpn-h1" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with tlsAlpn := #["http/1.1"] }
    match ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .error error => do
        reportFailure "ALPN control: an http/1.1 selection carries the exchange" (toString error)
        pure false
    | .ok stream => do
        let observed ← peer.nextLine
        let request ← checkEq
          "ALPN control: the peer's decrypted HTTP-request detector reports the request"
          "REQUEST" observed
        let drained ← drain lp e stream #[]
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
def checkAlpnOrderH2First (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-alpn-first" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with tlsAlpn := #["h2", "http/1.1"] }
    let result ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls)
    let observed ← peer.nextLine
    match result with
    | .ok stream => do
        let _ ← runEA lp e (Stream.close stream)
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
def checkAlpnOrderH1First (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-alpn-first" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with tlsAlpn := #["http/1.1", "h2"] }
    match ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .error error => do
        reportFailure "ALPN order: offering http/1.1 first carries the exchange" (toString error)
        pure false
    | .ok stream => do
        let observed ← peer.nextLine
        let request ← checkEq
          "ALPN order: the peer's decrypted HTTP-request detector reports the request"
          "REQUEST" observed
        let drained ← drain lp e stream #[]
        let body ← checkEqBytes
          "ALPN order: the body arrives under the selected protocol"
          fixedBody (dataBytes drained.pieces)
        let complete ← checkCompleted
          "ALPN order: the exchange completes" drained.outcome
        pure (request && body && complete)

/-- The scripted-signal gate for a TLS exchange: every read bound the exchange arms bumps a
counter, and the exchange's end sets `done`, both under one mutex and condition variable. A TLS
exchange arms read bounds during its handshake too, so the orchestrator waits for the peer's
`READY` and then advances only a bound whose waiting computation is still live; an implementation
that returns before it connects ends the exchange without `READY`, and `done` releases the
orchestrator instead of leaving it on a line that will never arrive. -/
structure BoundGateState where
  /-- Every armed bound, live or not. -/
  arms : Nat := 0
  done : Bool := false
  /-- The cancellation token of each computation that armed a sleep bound. A handshake read that
  won readiness leaves its timer behind but its token set, so the token tells a stale timer from
  the response read's live one. -/
  sleepTokens : List LeanIn.Task.Cancel := []

structure BoundGate where
  state : Std.Mutex BoundGateState
  cv : Std.Condvar

def BoundGate.new : IO BoundGate := do
  let state ← Std.Mutex.new ({} : BoundGateState)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

/-- Record one armed bound that is not a sleep. -/
def BoundGate.arm (gate : BoundGate) : IO Unit :=
  gate.state.atomically do
    let state ← get
    set { state with arms := state.arms + 1 }
    gate.cv.notifyAll

/-- Record one armed sleep together with the token of the computation that armed it, in one
critical section, so a snapshot never sees a count bumped without its token. -/
def BoundGate.armSleep (gate : BoundGate) (token : LeanIn.Task.Cancel) : IO Unit :=
  gate.state.atomically do
    let state ← get
    set { state with arms := state.arms + 1, sleepTokens := token :: state.sleepTokens }
    gate.cv.notifyAll

/-- Record that the exchange ended, so an orchestrator waiting on a signal returns. -/
def BoundGate.finish (gate : BoundGate) : IO Unit :=
  gate.state.atomically do
    let state ← get
    set { state with done := true }
    gate.cv.notifyAll

def BoundGate.isDone (gate : BoundGate) : IO Bool :=
  gate.state.atomically do return (← get).done

/-- The number of bounds armed so far. A driver reads it once the response head has been returned,
so the head read's own arm cannot stand in for the body read's. -/
def BoundGate.armCount (gate : BoundGate) : IO Nat :=
  gate.state.atomically do return (← get).arms

/-- Block until the arm counter moves past `seen` or the exchange finishes. -/
def BoundGate.waitChange (gate : BoundGate) (seen : Nat) : IO (Nat × Bool) :=
  gate.state.atomicallyOnce gate.cv
    (pred := do
      let state ← get
      return state.arms != seen || state.done)
    (k := do
      let state ← get
      return (state.arms, state.done))

/-- Whether a recorded sleep arm belongs to a computation that is still waiting. A cancelled
token means that read's readiness already won, so its harness timer is inert and must not move
the clock. -/
def BoundGate.hasLiveSleepArm (gate : BoundGate) : IO Bool := do
  let tokens ← gate.state.atomically do return (← get).sleepTokens
  let rec scan : List LeanIn.Task.Cancel → IO Bool
    | [] => pure false
    | token :: rest => do
        let cancelled ← BaseIO.toIO (LeanIn.Task.Cancel.isSet token)
        if cancelled then scan rest else pure true
  scan tokens

/-- A clock whose bound-arming step bumps `gate`: every read bound the carrier arms is one event
the orchestrator can wait for. A sleep records its computation's token, so the driver can tell
the response read's live wait from a handshake timer its read already won. -/
def boundGateClock (base : LeanIn.Runtime.Clock) (gate : BoundGate) : LeanIn.Runtime.Clock :=
  { base with
    sleep := fun d => ⟨fun k ctx => do
      (base.sleep d).step k ctx
      gate.armSleep ctx.cancel⟩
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
never spins and never advances on a stale timer: it advances while a timer is pending and a
recorded sleep's computation is still live, and otherwise blocks on the gate for the next arm or
the exchange's end. A cancelled handshake sleep's timer therefore cannot move the clock before the
response-head read has registered its own wait. -/
private partial def pumpBound (gate : BoundGate) (hc : LeanIn.Runtime.HarnessClock)
    (seen : Nat) : IO Unit := do
  if ← gate.isDone then
    return
  let pending ← LeanIn.Runtime.HarnessClock.pending hc
  if pending > 0 && (← gate.hasLiveSleepArm) then do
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

/-- Run one gated TLS exchange: the exchange runs on the executor while the orchestrator waits
for the peer's `READY` and drives the harness clock. The peer is released only after `runEA`
returns. `label` names the promise in an orchestrator-failure report and `url` is the exchange's
target. -/
private def runTlsBoundExchange (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (label : String) (peer : Peer)
    (config : Config) (gate : BoundGate) (hc : LeanIn.Runtime.HarnessClock)
    (controls : Controls) (url : Url) : IO (Option (Except Error Stream)) := do
  let orchestrator ← IO.asTask (orchestrateTlsBound peer gate hc)
    _root_.Task.Priority.dedicated
  let exchange := finishOnEnd gate
    (openStream config (getRequest url) controls)
  let result ← runEA lp e exchange
  match result with
  | .ok stream => do
      let _ ← runEA lp e (Stream.close stream)
      pure ()
  | .error _ => pure ()
  peer.stop
  let orchestratorResult ← IO.wait orchestrator
  match orchestratorResult with
  | .error error => do
      reportFailure s!"{label}: the clock orchestrator failed" (toString error)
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
def checkTlsZeroChunk (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool := do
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
      match ← runTlsBoundExchange lp e "zero-chunk TLS exchange" peer config gate hc controls
          (tlsUrl peer.port) with
      | none => pure false
      | some (.ok stream) => do
          let _ ← runEA lp e (Stream.close stream)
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

/-! ## Client identity

The identity material is generated at run time under the artifact certificate directory, so no
private key is tracked. The strict TLS 1.3 peer requires a certificate issued by the generated
client authority and reports the subject it verified; the expected subject is read from the same
certificate with the same RFC 2253 form, so the equality binds the configured identity to the
identity the peer observed. The option-refusal cases use the package's non-strict TLS peer because
the session refuses its configuration before a handshake. -/

/-- The client-identity material one run generates. Every path is under the artifact directory, and
`expectedSubject` is `openssl`'s RFC 2253 reading of the certificate at `cert`. -/
structure IdentityMaterial where
  cert : String
  key : String
  otherKey : String
  clientCa : String
  malformedCert : String
  malformedKey : String
  expectedSubject : String

/-- Run one `openssl` command against the generated material, reporting a failed step as the run's
setup error rather than as a behavior assertion. -/
def runOpenSsl (label : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := "openssl", args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii.toString}")

/-- Generate one client authority, a matching client certificate and key, a second valid private
key, and two nonempty unloadable PEM files. The certificate's subject is read back from the file
the caller will configure, so the comparison cannot drift from the generated identity. -/
def generateIdentityMaterial (certsDir : String) : IO IdentityMaterial := do
  let dir := certsDir ++ "/client-identity"
  IO.FS.createDirAll dir
  let clientCa := dir ++ "/client-ca.crt"
  let clientCaKey := dir ++ "/client-ca.key"
  let cert := dir ++ "/client.crt"
  let key := dir ++ "/client.key"
  let csr := dir ++ "/client.csr"
  let otherKey := dir ++ "/client-other.key"
  let malformedCert := dir ++ "/malformed.crt"
  let malformedKey := dir ++ "/malformed.key"
  runOpenSsl "client certificate authority" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", clientCaKey, "-out", clientCa, "-days", "2",
    "-subj", "/CN=transport-leanin check client CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  runOpenSsl "client identity key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", key, "-out", csr,
    "-subj", "/CN=transport-leanin check client identity"]
  IO.FS.writeFile (dir ++ "/client.ext")
    ("basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=clientAuth\n")
  runOpenSsl "client certificate signing" #[
    "x509", "-req", "-in", csr, "-CA", clientCa, "-CAkey", clientCaKey,
    "-CAcreateserial", "-out", cert, "-days", "2", "-sha256",
    "-extfile", dir ++ "/client.ext"]
  runOpenSsl "second client private key" #[
    "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", otherKey]
  IO.FS.writeFile malformedCert
    "-----BEGIN CERTIFICATE-----\nnot a certificate\n-----END CERTIFICATE-----\n"
  IO.FS.writeFile malformedKey
    "-----BEGIN PRIVATE KEY-----\nnot a private key\n-----END PRIVATE KEY-----\n"
  let subjectOutput ← IO.Process.output {
    cmd := "openssl"
    args := #["x509", "-in", cert, "-noout", "-subject", "-nameopt", "RFC2253"] }
  if subjectOutput.exitCode != 0 then
    throw (IO.userError
      s!"configured client certificate subject: openssl exited {subjectOutput.exitCode}: {subjectOutput.stderr.trimAscii.toString}")
  let text := subjectOutput.stdout.trimAscii.toString
  let expectedSubject ←
    match text.dropPrefix? "subject=" with
    | some subject => pure subject.toString
    | none => throw (IO.userError
        s!"openssl printed no subject= line for {cert}: {reprStr text}")
  pure { cert, key, otherKey, clientCa, malformedCert, malformedKey, expectedSubject }

/-- The line the strict peer prints once its listener is ready, before it accepts the connection.
The check consumes it in `startStrictPeer`; nothing else may report before `SUBJECT`/`ALERT_SENT`. -/
def strictListeningLine : String := "LISTENING"

/-- Start the strict TLS 1.3 peer, which requires a client certificate issued by the generated
client authority. The peer prints `PORT`, then `LISTENING` once the listener is ready; this function
consumes both, so the first line the case reads afterwards is the case's own report (`SUBJECT` after
a verified handshake or `ALERT_SENT` after a refusal). -/
def startStrictPeer (executable certsDir : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #["strict",
      "--cert", certsDir ++ "/server.crt",
      "--key", certsDir ++ "/server.key",
      "--client-ca", certsDir ++ "/client-identity/client-ca.crt"]
    stdin := .piped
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
  | some port => do
    let readyLine ← readLineFrom child.stdout 128
    let readyText := readyLine.trimAscii.toString
    unless readyText == strictListeningLine do
      try child.kill catch _ => pure ()
      try
        let _ ← child.wait
        pure ()
      catch _ => pure ()
      throw (IO.userError
        s!"the strict peer printed {reprStr readyText} instead of {strictListeningLine}")
    let stopped ← Std.Mutex.new false
    let nextLine : IO String := do
      let line ← readLineFrom child.stdout 128
      pure line.trimAscii.toString
    -- The strict peer prints `SUBJECT <subject>` after a verified handshake or `ALERT_SENT` after a
    -- refused one; the case reads that line through `nextLine`, so this never blocks on a line the
    -- peer does not print.
    let ready : IO Unit := pure ()
    let sendLine : String → IO Unit := fun text => do
      child.stdin.putStr (text ++ "\n")
      child.stdin.flush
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
    pure { port := port, ready := ready, nextLine := nextLine, sendLine := sendLine,
           stop := stop }
  | none => do
    try child.kill catch _ => pure ()
    throw (IO.userError s!"the strict peer printed {reprStr text} instead of a port line")

/-- The line the strict peer prints after a refused handshake: the TLS 1.3 alert has been sent and
the peer keeps the transport open and raw-drains it. -/
def strictAlertSentLine : String := "ALERT_SENT"

/-- The relative bound the missing-identity control arms on its read. The control does not wait it
out while the alert arrives: the orchestrator advances the harness clock only after the peer
reports that it sent the alert, so the bound fires only when the client cannot consume it. -/
def missingIdentityReadDeadlineMs : Nat := 2000

/-- Run one case against the strict peer the check starts and stops. A case's own deadline lives on
the harness clock; this function adds no wall-clock timer of its own. Termination for a body that
parks is the caller's bound over the whole check, which kills the process group, so the peer is
never torn down while the exchange is still using it and its ephemeral port is never freed for a
still-connecting client. An ordinary ending stops and reaps the peer before the next case. -/
def withStrictPeer (executable certsDir : String) (body : Peer → IO Bool) : IO Bool := do
  try
    let peer ← startStrictPeer executable certsDir
    let result ←
      try body peer
      catch error => do
        IO.println s!"FAIL strict peer: {error}"
        pure false
    peer.stop
    pure result
  catch error => do
    IO.println s!"FAIL strict peer: {error}"
    pure false

/-- Assert that a public call ended with exactly one TLS refusal; a stream instead of a refusal is
reported by the caller's own assertion. -/
def checkTlsError (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (label : String) (expected : Tls.Error)
    (outcome : Except Error Stream) : IO Bool :=
  match outcome with
  | .ok stream => do
    let _ ← runEA lp e (Stream.close stream)
    reportFailure label "the call returned a response stream instead of the typed refusal"
    pure false
  | .error error => checkEq label (Error.tlsFailed expected) error

/-- A configured valid identity completes against the strict TLS 1.3 peer: the peer serves its
exact five body bytes, and the subject it verified is the subject of the certificate the caller
configured. -/
def checkMtlsIdentity (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (strictExecutable certsDir : String)
    (material : IdentityMaterial) : IO Bool :=
  withStrictPeer strictExecutable certsDir fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with
        tlsClientCertFile := some material.cert
        tlsClientKeyFile := some material.key }
    match ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls) with
    | .error error => do
      reportFailure
        "mTLS identity: the strict peer answers the configured identity with the exact response bytes"
        s!"the exchange ended as {reprStr error}"
      pure false
    | .ok stream => do
      let status ← checkEq "mTLS identity: the strict peer's status is 200"
        200 stream.response.status.code
      let length ← checkEq "mTLS identity: Content-Length is 5 octets"
        (some "5") (headerOf? stream.response.headers "content-length")
      let drained ← drain lp e stream #[]
      let body ← checkEqBytes
        "mTLS identity: the response body is the strict peer's exact five bytes"
        fixedBody (dataBytes drained.pieces)
      let complete ← checkCompleted
        "mTLS identity: the identified exchange completes" drained.outcome
      let observed ← peer.nextLine
      let subject ←
        match observed.dropPrefix? "SUBJECT " with
        | some subject =>
            checkEq
              "mTLS identity: the peer-observed client certificate subject is the configured certificate's subject"
              material.expectedSubject subject.toString
        | none => do
            reportFailure
              "mTLS identity: the strict peer reports the accepted client certificate subject"
              s!"the peer printed {reprStr observed}"
            pure false
      pure (status && length && body && complete && subject)

/-- With no client identity configured, a strict TLS 1.3 peer whose alert is readable refuses the
public call with exactly the client-identity refusal. The peer prints `ALERT_SENT` after sending
the alert and then keeps the transport open and raw-drains it. The case's orchestrator waits for
that line and for the exchange's read bound to be armed, then advances the harness clock once, so a
client that cannot consume the alert fails its own assertion as the engine's typed deadline
instead of parking the run. When the alert is consumed the exchange finishes first, `armed` is
resolved as finished, and the clock is not advanced. -/
def checkMtlsMissingIdentity (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (strictExecutable certsDir : String) :
    IO Bool :=
  withStrictPeer strictExecutable certsDir fun peer => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let armed ← Armed.new
    let stop ← neverSetStop
    let controls ← harnessControls e hc armed stop
      (Std.Time.Millisecond.Offset.ofNat missingIdentityReadDeadlineMs)
    let _ ← IO.asTask (do
        try
          let line ← peer.nextLine
          if line == strictAlertSentLine then
            if ← armed.wait then
              let _ ← LeanIn.Runtime.HarnessClock.advance hc
          else if !line.isEmpty then
            IO.println
              s!"FAIL strict peer: the strict peer printed {reprStr line} instead of {strictAlertSentLine}"
        catch error => do
          IO.println s!"FAIL strict peer: {error}")
      _root_.Task.Priority.dedicated
    let outcome ← runEA lp e (resolveOnFinish armed
      (openStream (exchangeConfig (some (certsDir ++ "/ca.crt")))
        (getRequest (tlsUrl peer.port)) controls))
    checkTlsError lp e
      "mTLS missing identity: a strict peer's readable alert is exactly tlsFailed clientIdentityRequired"
      .clientIdentityRequired outcome

/-- A certificate without its key and a key without its certificate are each exactly the setup
refusal, before a handshake. -/
def checkTlsIncompleteIdentity (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String)
    (material : IdentityMaterial) : IO Bool := do
  let certificateOnly ← withPeer executable "tls" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with
        tlsClientCertFile := some material.cert }
    let outcome ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls)
    checkTlsError lp e
      "client identity pair: a certificate without its key is exactly tlsFailed setup"
      .setup outcome
  let keyOnly ← withPeer executable "tls" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with
        tlsClientKeyFile := some material.key }
    let outcome ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls)
    checkTlsError lp e
      "client identity pair: a key without its certificate is exactly tlsFailed setup"
      .setup outcome
  pure (certificateOnly && keyOnly)

/-- An existing but unloadable client certificate is exactly the certificate-load refusal, even
with a matching key configured. -/
def checkTlsClientCertificateLoad (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String)
    (material : IdentityMaterial) : IO Bool :=
  withPeer executable "tls" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with
        tlsClientCertFile := some material.malformedCert
        tlsClientKeyFile := some material.key }
    let outcome ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls)
    checkTlsError lp e
      "client certificate load: an unloadable certificate is exactly tlsFailed clientCertificate"
      .clientCertificate outcome

/-- An existing but unloadable client key is exactly the key-load refusal, even with a valid
certificate configured. -/
def checkTlsClientKeyLoad (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String)
    (material : IdentityMaterial) : IO Bool :=
  withPeer executable "tls" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with
        tlsClientCertFile := some material.cert
        tlsClientKeyFile := some material.malformedKey }
    let outcome ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls)
    checkTlsError lp e
      "client key load: an unloadable key is exactly tlsFailed clientKey"
      .clientKey outcome

/-- A valid certificate with a different valid private key is exactly the key-mismatch refusal. -/
def checkTlsClientKeyCheck (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String)
    (material : IdentityMaterial) : IO Bool :=
  withPeer executable "tls" (tlsMaterial certsDir) fun peer => do
    let controls ← unscriptedControls e
    let config : Config :=
      { exchangeConfig (some (certsDir ++ "/ca.crt")) with
        tlsClientCertFile := some material.cert
        tlsClientKeyFile := some material.otherKey }
    let outcome ← runEA lp e (openStream config (getRequest (tlsUrl peer.port)) controls)
    checkTlsError lp e
      "client key check: a valid certificate with a different valid key is exactly tlsFailed clientKeyCheck"
      .clientKeyCheck outcome

/-! ## The absolute exchange deadline -/

/-- Controls over an unadvanced harness clock with the caller's relative bound, no stop token
anyone sets, and an absolute exchange deadline in nanoseconds. -/
def absoluteControls (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock)
    (readDeadline : Option Std.Time.Millisecond.Offset) (deadlineAt : Nat) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let stop ← neverSetStop
  pure {
    hooks
    clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    stop
    readDeadline
    deadlineAt := some deadlineAt }

/-- Controls for a scripted exchange whose clock reports the harness instant in nanoseconds and
signals every bound it arms, so the orchestrator can wait for a read before releasing the byte
that read is waiting for. The stop token is the caller's and is never set. -/
def gatedAbsoluteControls (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock)
    (gate : BoundGate) (stop : LeanIn.Task.Task Unit)
    (readDeadline : Std.Time.Millisecond.Offset) (deadlineAt : Nat) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let base := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure {
    hooks
    clock := boundGateClock base gate
    stop
    readDeadline := some readDeadline
    deadlineAt := some deadlineAt }

/-- Whether every recorded arrival is within `bound` virtual milliseconds of the previous one,
with the first measured from the exchange's start at zero. -/
def arrivalsWithin (bound : Nat) (instants : Array Nat) : Bool :=
  let rec go (previous : Nat) (remaining : List Nat) : Bool :=
    match remaining with
    | [] => true
    | instant :: rest =>
        instant >= previous && instant - previous <= bound && go instant rest
  go 0 instants.toList

/-- Release one `trickle` body byte per scripted virtual instant. Each release is scheduled as a
harness timer at its instant and the clock is advanced until that release's fire has run, so the
inert timers a completed read left behind are passed over without changing when the next byte
arrives. The initial `seen` is the gate's arm count once the response head has been returned, so the
first wait is for a further arm rather than for the head read's own, and the next scripted instant is
scheduled only after the carrier has armed a further read: a release cannot overtake the read it is
meant to satisfy. The returned count is the arm the first release waited for, which the caller
asserts as the first body read arming before the first scripted release. With `awaitReadBound`, the
last release is followed by no further peer input: the driver waits for the next read's bound and
then advances only the timers already armed, so the clock stops at the instant that bound fires and
cannot move past the failure it reports. -/
private partial def driveTrickle (peer : Peer) (gate : BoundGate)
    (hc : LeanIn.Runtime.HarnessClock) (seen : Nat)
    (releases : List (Nat × String)) (awaitReadBound : Bool := false) : IO Nat := do
  match releases with
  | [] =>
      if awaitReadBound then do
        let (_, done) ← gate.waitChange seen
        if done then
          pure seen
        else do
          let mut advancing := true
          while advancing do
            advancing ← LeanIn.Runtime.HarnessClock.advance hc
          pure seen
      else
        pure seen
  | (instant, command) :: rest => do
      let (arms, done) ← gate.waitChange seen
      if done then
        pure arms
      else do
        let fired ← IO.mkRef false
        LeanIn.Runtime.HarnessClock.schedule hc (instant * 1000000) (do
          peer.sendLine command
          fired.set true)
        let mut advanced := true
        while advanced do
          let more ← LeanIn.Runtime.HarnessClock.advance hc
          advanced := more && !(← fired.get)
        let _ ← driveTrickle peer gate hc arms rest awaitReadBound
        pure arms

/-- The caller's absolute exchange deadline bounds a response body whose bytes each arrive inside
the retained per-read bound. The peer releases `a`, `b`, `c`, and `d` at 250, 500, 750, and 950
virtual milliseconds, the caller advances to the absolute instant of one second, and the pending
fifth pull fails there. Only `abcd` is delivered: the outcome does not depend on which race branch
wakes first, because the post-read and pre-delivery deadline checks prevent `e` from reaching the
caller. -/
def checkAbsoluteDeadlineBody (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "trickle" none fun peer => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let gate ← BoundGate.new
    let stop ← neverSetStop
    let controls ← gatedAbsoluteControls e hc gate stop
      (Std.Time.Millisecond.Offset.ofNat 500) 1000000000
    let releases : List (Nat × String) :=
      [(250, "a"), (500, "b"), (750, "c"), (950, "d"), (1000, "e")]
    match ← runEA lp e
        (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
        reportFailure
          "absolute deadline: the exchange delivers a response head before the instant"
          (toString error)
        peer.stop
        pure false
    | .ok stream => do
        -- The head is already delivered, so a released body byte cannot be consumed by the head
        -- read. The arm count is read after that delivery, so the head read's own arm cannot pass
        -- for the body read's: the driver starts only now, and each release is scheduled after a
        -- further response read has armed.
        let headArms ← gate.armCount
        let orchestrator ← IO.asTask (do
            try peer.ready
            catch error => do
              if ← gate.isDone then pure () else throw error
            driveTrickle peer gate hc headArms releases) _root_.Task.Priority.dedicated
        let mut pieces : Array Http.StreamPiece := #[]
        let mut instants : Array Nat := #[]
        let mut outcome : Except Error Unit := .ok ()
        let mut pulling := true
        while pulling do
          match ← runEA lp e (Stream.read? stream) with
          | .ok none => pulling := false
          | .ok (some piece) => do
              pieces := pieces.push piece
              -- Only a body byte is a scheduled arrival; the trailer section that follows a
              -- fixed-length body is not one of them.
              match piece with
              | .data _ =>
                  instants := instants.push ((← LeanIn.Runtime.HarnessClock.now hc) / 1000000)
              | .trailers _ => pure ()
          | .error error => do
              outcome := .error error
              pulling := false
        gate.finish
        let orchestratorResult ← IO.wait orchestrator
        peer.stop
        let mut ok := true
        let mut firstReleaseArms := headArms
        match orchestratorResult with
        | .error error => do
            reportFailure "absolute deadline: the harness clock driver completes"
              (toString error)
            ok := false
        | .ok arms => firstReleaseArms := arms
        ok := (← checkThat
          "absolute deadline: the first body read arms before the first scripted release"
          s!"the head was returned with {headArms} armed bound(s); the first release waited for {firstReleaseArms}"
          (headArms < firstReleaseArms)) && ok
        let typed ←
          match outcome with
          | .error error =>
              checkEq
                "absolute deadline: the pending pull fails as the engine's typed deadline"
                (.protocolFailed .deadlineExpired) error
          | .ok () => do
              reportFailure
                "absolute deadline: the pending pull fails as the engine's typed deadline"
                "the exchange completed normally"
              pure false
        ok := typed && ok
        let instant ← controls.clock.now
        ok := (← checkEq
          "absolute deadline: the failure is observed at exactly the caller's instant"
          1000000000 instant) && ok
        ok := (← checkEqBytes
          "absolute deadline: only the four released body bytes are delivered"
          (utf8 "abcd") (dataBytes pieces)) && ok
        ok := (← checkEq
          "absolute deadline: the first four bytes arrive at their scripted instants"
          #[250, 500, 750, 950] instants) && ok
        ok := (← checkTrue
          "absolute deadline: every released byte arrives within the retained 500 ms read bound"
          (arrivalsWithin 500 instants)) && ok
        pure ok

/-- The caller's absolute exchange deadline is one nanosecond past a whole virtual millisecond. A
response body whose bytes each arrive inside the retained per-read bound must still stop before the
instant: the read's remaining time is taken at whole-millisecond resolution, so the fifth pull fails
at the floor instant one thousand virtual milliseconds after the exchange starts, before the
deadline at 1,000,000,001 nanoseconds. The peer releases `a`, `b`, `c`, and `d` at 250, 500, 750,
and 950 virtual milliseconds and is then left blocked, so no peer input competes with the fifth
read's bound: the pending pull fails there and the clock stops at that same instant. An
implementation that rounds the remaining time up fires the bound at 1,001 virtual milliseconds,
past the deadline; one that keeps the caller's 500 ms per-read bound fires it at 1,450. -/
def checkSubMillisecondDeadlineBody (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "trickle" none fun peer => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let gate ← BoundGate.new
    let stop ← neverSetStop
    let deadlineAt := 1000000001
    let controls ← gatedAbsoluteControls e hc gate stop
      (Std.Time.Millisecond.Offset.ofNat 500) deadlineAt
    let releases : List (Nat × String) :=
      [(250, "a"), (500, "b"), (750, "c"), (950, "d")]
    match ← runEA lp e
        (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
        reportFailure
          "sub-millisecond deadline: the exchange delivers a response head before the instant"
          (toString error)
        peer.stop
        pure false
    | .ok stream => do
        -- The head is already delivered, so a released body byte cannot be consumed by the head
        -- read. The arm count is read after that delivery, so the head read's own arm cannot pass
        -- for the body read's: the driver starts only now, and each release is scheduled after a
        -- further response read has armed. Nothing follows `d`, so the driver's last advance is the
        -- fifth read's own bound and the clock stops there.
        let headArms ← gate.armCount
        let orchestrator ← IO.asTask (do
            try peer.ready
            catch error => do
              if ← gate.isDone then pure () else throw error
            driveTrickle peer gate hc headArms releases true) _root_.Task.Priority.dedicated
        let mut pieces : Array Http.StreamPiece := #[]
        let mut outcome : Except Error Unit := .ok ()
        let mut failureNow : Option Nat := none
        let mut pulling := true
        while pulling do
          match ← runEA lp e (Stream.read? stream) with
          | .ok none => pulling := false
          | .ok (some piece) => pieces := pieces.push piece
          | .error error => do
              -- Read the clock before anything else can advance it past the failure instant.
              failureNow := some (← controls.clock.now)
              outcome := .error error
              pulling := false
        gate.finish
        let orchestratorResult ← IO.wait orchestrator
        peer.stop
        let mut ok := true
        let mut firstReleaseArms := headArms
        match orchestratorResult with
        | .error error => do
            reportFailure "sub-millisecond deadline: the harness clock driver completes"
              (toString error)
            ok := false
        | .ok arms => firstReleaseArms := arms
        ok := (← checkThat
          "sub-millisecond deadline: the first body read arms before the first scripted release"
          s!"the head was returned with {headArms} armed bound(s); the first release waited for {firstReleaseArms}"
          (headArms < firstReleaseArms)) && ok
        let typed ←
          match outcome with
          | .error error =>
              checkEq
                "sub-millisecond deadline: the pending pull fails as the engine's typed deadline"
                (.protocolFailed .deadlineExpired) error
          | .ok () => do
              reportFailure
                "sub-millisecond deadline: the pending pull fails as the engine's typed deadline"
                "the exchange completed normally"
              pure false
        ok := typed && ok
        let noLate ←
          match failureNow with
          | some instant =>
              checkThat
                "sub-millisecond deadline: the failure is observed no later than the caller's instant"
                s!"observed at {instant} ns, deadline {deadlineAt} ns"
                (instant <= deadlineAt)
          | none => do
              reportFailure
                "sub-millisecond deadline: the failure is observed no later than the caller's instant"
                "the exchange did not fail at a read"
              pure false
        ok := noLate && ok
        ok := (← checkEqBytes
          "sub-millisecond deadline: only the four released body bytes are delivered"
          (utf8 "abcd") (dataBytes pieces)) && ok
        pure ok

/-- An exchange whose absolute deadline is already reached refuses the TCP connection before it
is accepted: the caller sees a connection failure and the peer's accept log stays empty. The same
case first serves an ordinary logged exchange through the same peer binary and log reader and
asserts that reader observes its `ACCEPT`, so the refusal's empty log is a refusal rather than a
broken marker. -/
def checkExpiredDeadlineRefusesConnect (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool := do
  let controlLogPath := acceptLogPath executable "absolute-deadline-connect-control"
  let control ← withLoggedPeer executable "normal" none controlLogPath fun peer => do
    let controls ← unscriptedControls e
    match ← runEA lp e
        (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error error => do
        reportFailure "expired exchange control: an ordinary logged exchange is served"
          (toString error)
        pure false
    | .ok stream => do
        let drained ← drain lp e stream #[]
        let body ← checkEqBytes
          "expired exchange control: the ordinary exchange delivers its body"
          fixedBody (dataBytes drained.pieces)
        let complete ← checkCompleted
          "expired exchange control: the ordinary exchange completes" drained.outcome
        pure (body && complete)
  let controlAccepted ← readAcceptLog controlLogPath
  let controlPositive ← checkEq
    "expired exchange control: the log reader observes the accepted connection"
    #["ACCEPT"] controlAccepted
  let logPath := acceptLogPath executable "absolute-deadline-connect"
  let outcome ← withLoggedPeer executable "normal" none logPath fun peer => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let controls ← absoluteControls e hc none 0
    match ← runEA lp e
        (openStream (exchangeConfig none) (getRequest (plainUrl peer.port)) controls) with
    | .error (.connectFailed _) =>
        checkTrue "expired exchange: the caller sees a refused connection" true
    | .error error => do
        reportFailure "expired exchange: the caller sees a refused connection"
          s!"the exchange ended as {reprStr error}"
        pure false
    | .ok stream => do
        let _ ← runEA lp e (Stream.close stream)
        reportFailure "expired exchange: the caller sees a refused connection"
          "the exchange opened a stream"
        pure false
  let accepted ← readAcceptLog logPath
  let noConnection ← checkEq
    "expired exchange: the refusal accepts no TCP connection" (#[] : Array String) accepted
  pure (control && controlPositive && outcome && noConnection)

/-- An exchange started on an already-open carrier under an absolute deadline that is already
reached is exactly the engine's typed deadline, before any request byte is written: the peer
records the one accepted carrier with no request head and a received byte count of zero. -/
def checkExpiredDeadlineRefusesExchange (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withReportPeer executable "guard" fun peer => do
    let controls ← unscriptedControls e
    let request := getRequest (plainUrl peer.port)
    match ← runEA lp e (connect (exchangeConfig none) request controls) with
    | .error error => do
        reportFailure "expired carrier: the carrier opens for the request's origin"
          (toString error)
        abandonCarrierCase
    | .ok connection => do
        let mut ok := true
        let start : Controls := { controls with deadlineAt := some 0 }
        match ← runEA lp e (Connection.start connection request start) with
        | .ok (.error (.exchange (.protocolFailed .deadlineExpired))) =>
            ok := (← checkTrue
              "expired carrier: the start is exactly the engine's typed deadline" true) && ok
        | .ok (.error error) => do
            reportFailure "expired carrier: the start is exactly the engine's typed deadline"
              s!"the start ended as {reprStr error}"
            ok := false
        | .ok (.ok stream) => do
            let _ ← runEA lp e (Stream.close stream)
            reportFailure "expired carrier: the start is exactly the engine's typed deadline"
              "the exchange started"
            ok := false
        | .error error => do
            reportFailure "expired carrier: the start is exactly the engine's typed deadline"
              (toString error)
            ok := false
        match ← runEA lp e (Connection.close connection) with
        | .ok (.ok ()) => pure ()
        | other => do
            reportFailure "expired carrier: the carrier closes after the refusal"
              (reprStr other)
            ok := false
        let (report, malformed, exitCode) ← finishReportPeer peer
        ok := (← checkPeerReport "expired carrier" report malformed exitCode #[1] #[]) && ok
        ok := (← checkEq "expired carrier: no request head reached the peer"
          (#[] : Array String) (report.requests.map reportedRequestLine)) && ok
        ok := (← checkEq "expired carrier: the carrier received no request byte"
          #[(1, 0)] report.bytes) && ok
        pure ok

/-- A stalled verified HTTPS response head is bounded by the absolute exchange instant rather
than by the longer per-read fallback: the reported failure is the engine's typed deadline, and the
harness instant observed after it is exactly the caller's stated instant. -/
def checkTlsAbsoluteDeadline (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  withPeer executable "tls-stall" (tlsMaterial certsDir) fun peer => do
    let hc ← LeanIn.Runtime.HarnessClock.new
    let gate ← BoundGate.new
    let stop ← neverSetStop
    let controls ← gatedAbsoluteControls e hc gate stop
      (Std.Time.Millisecond.Offset.ofNat 2000) 1000000000
    let config : Config := exchangeConfig (some (certsDir ++ "/ca.crt"))
    let outcome ← runTlsBoundExchange lp e "stalled TLS head" peer config gate hc controls
      (tlsUrl peer.port)
    let instant ← controls.clock.now
    match outcome with
    | none => pure false
    | some (.ok stream) => do
        let _ ← runEA lp e (Stream.close stream)
        reportFailure "stalled TLS head: the response head was expected to expire"
          "a response head arrived"
        pure false
    | some (.error error) => do
        let typed ← checkEq
          "stalled TLS head: the head read fails as the engine's typed deadline"
          (.protocolFailed .deadlineExpired) error
        let atInstant ← checkEq
          "stalled TLS head: the failure is observed at exactly the caller's instant"
          1000000000 instant
        pure (typed && atInstant)

/-! ## One-shot closing default -/

/-- The one-shot `openStream` route keeps closing as its default: a caller-supplied
`Connection: keep-alive` is replaced, so the request head the peer actually received carries exactly
one `Connection: close`. This is the positive control for the request-head detector the reusable
case uses to assert the field's absence, and it is not two-exchange evidence. The returned stream is
closed explicitly, so the case does not depend on the carrier being left open. -/
def checkOneShotClosingDefault (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withReportPeer executable "request-head" fun peer => do
    let controls ← unscriptedControls e
    match Header.of? "Connection" "keep-alive" with
    | .error error => do
        reportFailure "one-shot closing default: the caller header is built" (reprStr error)
        abandonCarrierCase
    | .ok callerConnection => do
        let url : Url := { plainUrl peer.port with path := "/one-shot" }
        let request : Request := {
          method := .get, url, headers := #[callerConnection] }
        match ← runEA lp e (openStream (exchangeConfig none) request controls) with
        | .error error => do
            reportFailure "one-shot closing default: the exchange returns a stream"
              (toString error)
            abandonCarrierCase
        | .ok stream => do
            let mut ok := true
            ok := (← checkEq "one-shot closing default: the status is 200"
              200 stream.response.status.code) && ok
            let drained ← drain lp e stream #[]
            ok := (← checkEqBytes "one-shot closing default: the body arrives whole"
              fixedBody (dataBytes drained.pieces)) && ok
            ok := (← checkCompleted "one-shot closing default: the exchange completes"
              drained.outcome) && ok
            ok := (← checkCompleted "one-shot closing default: the stream closes explicitly"
              (← runEA lp e (Stream.close stream))) && ok
            let (report, malformed, exitCode) ← finishReportPeer peer
            ok := (← checkPeerReport "one-shot closing default" report malformed exitCode
              #[1] #[(1, 1)]) && ok
            ok := (← checkEq "one-shot closing default: the peer received the named request"
              #["GET /one-shot HTTP/1.1"]
              (report.requests.map reportedRequestLine)) && ok
            ok := (← checkEq
              "one-shot closing default: the actual request head carries exactly one Connection: close"
              #[["close"]]
              (report.requests.map fun request => reportedConnectionValues request)) && ok
            pure ok

/-- Assert one live stream delivers a fixed-length 200 carrying `fixedBody` and completes. -/
def checkFixedExchange (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (label : String) (stream : Stream) : IO Bool := do
  let status ← checkEq s!"{label}: the status is 200" 200 stream.response.status.code
  let length ← checkEq s!"{label}: Content-Length is fixed"
    (some "5") (headerOf? stream.response.headers "content-length")
  let drained ← drain lp e stream #[]
  let body ← checkEqBytes s!"{label}: the body arrives whole"
    fixedBody (dataBytes drained.pieces)
  let complete ← checkCompleted s!"{label}: the exchange completes" drained.outcome
  pure (status && length && body && complete)

/-- One carrier carries two same-origin requests: after the first completes the carrier reports
itself reusable, the second starts on that carrier, and the peer binds both complete heads to accept
1. Each actual head carries no `Connection` field, and the peer's all-byte total equals the two head
lengths. The one-shot case ran first and showed the same detector finding exactly one
`Connection: close`, so the absence assertion is not vacuous. -/
def checkReusableSecondExchange (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withReportPeer executable "reuse" fun peer => do
    let controls ← unscriptedControls e
    let first : Url := { plainUrl peer.port with path := "/first" }
    let second : Url := { first with path := "/second" }
    match ← runEA lp e (connect (exchangeConfig none) (getRequest first) controls) with
    | .error error => do
        reportFailure "reusable carrier: the carrier opens for the request's origin"
          (toString error)
        abandonCarrierCase
    | .ok connection => do
        let mut ok := true
        match ← runEA lp e (Connection.start connection (getRequest first) controls) with
        | .error error => do
            reportFailure "reusable carrier: the first exchange starts on the carrier"
              (toString error)
            ok := false
        | .ok (.error error) => do
            reportFailure "reusable carrier: the first exchange starts on the carrier"
              (reprStr error)
            ok := false
        | .ok (.ok stream) =>
            ok := (← checkFixedExchange lp e "first exchange" stream) && ok
        match ← runEA lp e (Connection.reusable? connection) with
        | .ok true =>
            ok := (← checkTrue
              "reusable carrier: the carrier is reusable after the first completion"
              true) && ok
        | .ok false => do
            reportFailure
              "reusable carrier: the carrier is reusable after the first completion"
              "the carrier reported itself non-reusable"
            ok := false
        | .error error => do
            reportFailure
              "reusable carrier: the carrier is reusable after the first completion"
              (toString error)
            ok := false
        match ← runEA lp e (Connection.start connection (getRequest second) controls) with
        | .error error => do
            reportFailure "reusable carrier: the second exchange starts on the same carrier"
              (toString error)
            ok := false
        | .ok (.error error) => do
            reportFailure "reusable carrier: the second exchange starts on the same carrier"
              (reprStr error)
            ok := false
        | .ok (.ok stream) =>
            ok := (← checkFixedExchange lp e "second exchange" stream) && ok
        match ← runEA lp e (Connection.close connection) with
        | .ok (.ok ()) =>
            ok := (← checkTrue "reusable carrier: the carrier closes without an error"
              true) && ok
        | other => do
            reportFailure "reusable carrier: the carrier closes without an error"
              (reprStr other)
            ok := false
        let (report, malformed, exitCode) ← finishReportPeer peer
        ok := (← checkPeerReport "reusable carrier" report malformed exitCode
          #[1] #[(1, 1), (1, 2)]) && ok
        ok := (← checkEq "reusable carrier: the peer received the two named requests in order"
          #["GET /first HTTP/1.1", "GET /second HTTP/1.1"]
          (report.requests.map reportedRequestLine)) && ok
        ok := (← checkEq "reusable carrier: each request head carries no Connection field"
          #[0, 0]
          (report.requests.map fun request => (reportedConnectionValues request).length)) && ok
        let reportedHeadBytes :=
          report.requests.foldl (fun total request => total + request.head.size) 0
        ok := (← checkTrue "reusable carrier: the peer's byte count is positive"
          (reportedHeadBytes > 0)) && ok
        ok := (← checkEq "reusable carrier: the byte count equals the request head byte total"
          #[(1, reportedHeadBytes)] report.bytes) && ok
        pure ok

/-- Two independently constructed carriers are open at the same time on one owner loop: both are
connected before either exchange starts, each carries its own path, and the peer's two accepts
prove that each handle's response belongs to its own request. The first accepted carrier answers
with `Connection: close` and ends, so the second exchange runs on the second accept. Each parsed
response is bound to the peer row for its path, and both handles are closed on the owning lane. -/
def checkTwoLiveConnections (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withReportPeer executable "reuse-close-header" fun peer => do
    let controls ← unscriptedControls e
    let first : Url := { plainUrl peer.port with path := "/first" }
    let second : Url := { plainUrl peer.port with path := "/second" }
    match ← runEA lp e (connect (exchangeConfig none) (getRequest first) controls) with
    | .error error => do
        reportFailure "two live carriers: the first carrier opens" (toString error)
        abandonCarrierCase
    | .ok firstConnection => do
        match ← runEA lp e (connect (exchangeConfig none) (getRequest second) controls) with
        | .error error => do
            reportFailure "two live carriers: the second carrier opens" (toString error)
            let _ ← runEA lp e (Connection.close firstConnection)
            abandonCarrierCase
        | .ok secondConnection => do
            let mut ok := true
            match ← runEA lp e
                (Connection.start firstConnection (getRequest first) controls) with
            | .error error => do
                reportFailure "two live carriers: the first exchange starts" (toString error)
                ok := false
            | .ok (.error error) => do
                reportFailure "two live carriers: the first exchange starts" (reprStr error)
                ok := false
            | .ok (.ok stream) => do
                ok := (← checkFixedExchange lp e "first carrier" stream) && ok
                ok := (← checkEq
                  "two live carriers: the /first response is the peer's closing reply"
                  #["close"] (headerValues stream.response.headers "connection")) && ok
            match ← runEA lp e
                (Connection.start secondConnection (getRequest second) controls) with
            | .error error => do
                reportFailure "two live carriers: the second exchange starts" (toString error)
                ok := false
            | .ok (.error error) => do
                reportFailure "two live carriers: the second exchange starts" (reprStr error)
                ok := false
            | .ok (.ok stream) => do
                ok := (← checkFixedExchange lp e "second carrier" stream) && ok
                ok := (← checkEq
                  "two live carriers: the /second response is the peer's reusable reply"
                  #[] (headerValues stream.response.headers "connection")) && ok
            match ← runEA lp e (Connection.close firstConnection) with
            | .ok (.ok ()) =>
                ok := (← checkTrue
                  "two live carriers: the /first carrier closes on the owner lane" true) && ok
            | other => do
                reportFailure "two live carriers: the /first carrier closes on the owner lane"
                  (reprStr other)
                ok := false
            match ← runEA lp e (Connection.close secondConnection) with
            | .ok (.ok ()) =>
                ok := (← checkTrue
                  "two live carriers: the /second carrier closes on the owner lane" true) && ok
            | other => do
                reportFailure "two live carriers: the /second carrier closes on the owner lane"
                  (reprStr other)
                ok := false
            let (report, malformed, exitCode) ← finishReportPeer peer
            ok := (← checkPeerReport "two live carriers" report malformed exitCode
              #[1, 2] #[(1, 1), (2, 1)]) && ok
            ok := (← checkEq
              "two live carriers: the peer received the two named requests in order"
              #["GET /first HTTP/1.1", "GET /second HTTP/1.1"]
              (report.requests.map reportedRequestLine)) && ok
            match report.requests.find? (fun request =>
                reportedRequestLine request == "GET /first HTTP/1.1"),
              report.requests.find? (fun request =>
                reportedRequestLine request == "GET /second HTTP/1.1") with
            | some firstRow, some secondRow => do
                ok := (← checkEq
                  "two live carriers: the /first response belongs to accept 1"
                  1 firstRow.accept) && ok
                ok := (← checkEq
                  "two live carriers: the /first exchange is accept 1's first request"
                  1 firstRow.ordinal) && ok
                ok := (← checkEq
                  "two live carriers: the /second response belongs to accept 2"
                  2 secondRow.accept) && ok
                ok := (← checkEq
                  "two live carriers: the /second exchange is accept 2's first request"
                  1 secondRow.ordinal) && ok
            | _, _ => do
                reportFailure
                  "two live carriers: each response is bound to its path's peer row"
                  "the peer did not report both request lines"
                ok := false
            pure ok

/-- A second ordinary caller, registered to its own carrier loop and executor on its own OS thread,
calls the public `Connection.close` on a handle the first caller owns. The handle was opened and
carried its first exchange on the first caller's lane, so the second caller's step is valid for its
own lane but foreign to the handle. The refusal is captured as the foreign result, and after it the
same handle must still serve a second request on the peer's first accepted carrier before the owner
lane closes it: a refusal that had already torn the socket down fails that second exchange. -/
def checkForeignCloseRefused (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withReportPeer executable "reuse" fun peer => do
    let controls ← unscriptedControls e
    let first : Url := { plainUrl peer.port with path := "/first" }
    let second : Url := { first with path := "/second" }
    match ← runEA lp e (connect (exchangeConfig none) (getRequest first) controls) with
    | .error error => do
        reportFailure "owner close: the carrier opens on the first caller's lane" (toString error)
        abandonCarrierCase
    | .ok connection => do
        let mut ok := true
        match ← runEA lp e (Connection.start connection (getRequest first) controls) with
        | .ok (.ok stream) =>
            ok := (← checkFixedExchange lp e "owner close: the first exchange" stream) && ok
        | .ok (.error error) => do
            reportFailure "owner close: the first exchange starts on the owner lane"
              (toString error)
            ok := false
        | .error error => do
            reportFailure "owner close: the first exchange starts on the owner lane"
              (toString error)
            ok := false
        -- The second caller closes from worker 0 of its own registered loop and executor. Its
        -- outcome reaches the first caller as a value through a promise, so the awaiting step
        -- keeps driving the first caller's loop instead of parking a carrier thread.
        let hooks ← LeanIn.Runtime.Hooks.new
        let callerDone ←
          (IO.Promise.new : IO (IO.Promise (Except IO.Error (Except Error (Except ConnectionError Unit)))))
        let callerThread ← IO.asTask (do
          let outcome : Except IO.Error (Except Error (Except ConnectionError Unit)) ← try
              let eB ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
              let value ← LeanIn.Runtime.withCarrierLoop fun lpB =>
                LeanIn.Runtime.runOn lpB eB (Connection.close connection)
              eB.stop
              pure (.ok value)
            catch error => pure (.error error)
          callerDone.resolve outcome) _root_.Task.Priority.dedicated
        let foreign : Except IO.Error (Except Error (Except ConnectionError Unit)) ←
          try
            LeanIn.Runtime.runOn lp e (LeanIn.Runtime.Leaf.awaitPromiseE hooks callerDone)
          catch error => pure (.error error)
        let callerJoin ← (IO.wait callerThread : IO (Except IO.Error Unit))
        let secondStart ← runEA lp e (Connection.start connection (getRequest second) controls)
        let secondOk ←
          match secondStart with
          | .ok (.ok stream) =>
              checkFixedExchange lp e "owner close: the second exchange after the refusal" stream
          | .ok (.error error) => do
              reportFailure
                "owner close: the same handle serves a second exchange after the refusal"
                (toString error)
              pure false
          | .error error => do
              reportFailure
                "owner close: the same handle serves a second exchange after the refusal"
                (toString error)
              pure false
        let ownerClose ← runEA lp e (Connection.close connection)
        let (report, malformed, exitCode) ← finishReportPeer peer
        let joined ←
          match callerJoin with
          | .ok () => pure true
          | .error error => do
              reportFailure "owner close: the second caller's loop and executor shut down"
                (toString error)
              pure false
        let refused ←
          match foreign with
          | .ok (.ok (.error _)) => do
              checkTrue
                "foreign close: a direct close from a second registered caller is refused" true
          | .ok (.ok (.ok ())) => do
              reportFailure
                "foreign close: a direct close from a second registered caller is refused"
                "the foreign close reported success"
              pure false
          | .ok (.error error) => do
              reportFailure "owner close: the second caller's close step reached the carrier"
                (toString error)
              pure false
          | .error error => do
              reportFailure "owner close: the second caller closed on its own registered lane"
                (toString error)
              pure false
        let closed ←
          match ownerClose with
          | .ok (.ok ()) => do
              checkTrue "owner close: the owner lane closes the carrier" true
          | other => do
              reportFailure "owner close: the owner lane closes the carrier" (reprStr other)
              pure false
        ok := (← checkPeerReport "owner close" report malformed exitCode
          #[1] #[(1, 1), (1, 2)]) && ok
        ok := (← checkEq "owner close: the peer received the two named requests in order"
          #["GET /first HTTP/1.1", "GET /second HTTP/1.1"]
          (report.requests.map reportedRequestLine)) && ok
        pure (ok && refused && secondOk && closed && joined)

/-! ## The shared pool route -/

/-- What one `sharedPooledPool` caller observes: the pool's typed send outcome, or the `IO` failure
a call that could not reach a carrier raises. -/
abbrev SharedSendResult := Except IO.Error (Except Error Response)

/-- One caller's send through the shared boundary, with the pool's typed failure or a raised `IO`
failure kept as the caller's result. -/
def sharedSendOutcome (pool : Http.Session.Pool Connection Error) (url : Url) :
    IO SharedSendResult := do
  try pure (.ok (← Http.Session.Pool.send pool (getRequest url)))
  catch error => pure (.error error)

/-- One non-carrier caller's send. The call runs on a plain OS thread with no carrier loop of its
own: it records the OS thread it ran on, resolves its typed result into `done` so the owner lane can
await it, and then stays parked on `release`, so the two callers are distinct live threads while
their sends remain sequential. -/
def sharedGatedForeignSend (pool : Http.Session.Pool Connection Error) (url : Url)
    (tid : IO.Promise Nat) (done : IO.Promise SharedSendResult) (release : IO.Promise Unit) :
    IO Unit := do
  tid.resolve (← IO.getTID).toNat
  done.resolve (← sharedSendOutcome pool url)
  let _ ← IO.wait (IO.Promise.result? release)

/-- Whether a caller's result is a successful response. -/
def sharedSucceeded : SharedSendResult → Bool
  | .ok (.ok _) => true
  | _ => false

/-- A caller's result for a failure message: the response's status, the pool's typed failure, or the
raised `IO` failure. -/
def describeSharedResult : SharedSendResult → String
  | .ok (.ok response) => s!"a response with status {response.status.code}"
  | .ok (.error error) => s!"the pool's {reprStr error}"
  | .error error => s!"the raised error {toString error}"

/-- A finished caller thread's outcome for a failure message. -/
def describeSharedJoin : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => toString error

/-- The peer's path-selected body for one request target, both five bytes: `/caller-a` selects
`first` and `/caller-b` selects `other`, so a caller's result body identifies the request row it
answers. A target the fixture does not select has no body. -/
def sharedPathBody? : String → Option ByteArray
  | "/caller-a" => some (utf8 "first")
  | "/caller-b" => some (utf8 "other")
  | _ => none

/-- The peer's accepted 200 with the body its response mode selects for the caller's path. -/
def checkSharedResponse (label : String) (expected : ByteArray) (result : SharedSendResult) :
    IO Bool :=
  match result with
  | .ok (.ok response) => do
      let status ← checkEq s!"{label}: the status is 200" 200 response.status.code
      let body ← checkEqBytes s!"{label}: the body is the one the peer returns for that path"
        expected response.body
      pure (status && body)
  | .ok (.error error) => do
      reportFailure s!"{label}: the send returns the peer's response"
        s!"the pool reported {reprStr error}"
      pure false
  | .error error => do
      reportFailure s!"{label}: the send returns the peer's response"
        s!"the call raised {toString error}"
      pure false

/-- The carrier and ordinal the fixture binds to one caller's path: the two callers arrive
sequentially on one carrier, so `/caller-a` is accept 1's first request and `/caller-b` its second,
and a path the fixture does not script has no binding. -/
def sharedPathRow? : String → Option (Nat × Nat)
  | "/caller-a" => some (1, 1)
  | "/caller-b" => some (1, 2)
  | _ => none

/-- The request target of one actual request head the peer reported. -/
def reportedTarget? (request : PeerRequest) : Option String :=
  match (reportedRequestLine request).splitOn " " with
  | ["GET", target, "HTTP/1.1"] => some target
  | _ => none

/-- The result-and-row detector both routes run: each caller's typed result answers the peer row
the fixture binds to that caller's own path — that row's exact accept and ordinal, and the body
that row's own request line selects — so a body belonging to the other caller, a row on the other
ordinal, or a path's duplicate or missing row cannot pass as two independently true sets. -/
def checkSharedPathResults (label : String) (paths : Array String)
    (results : Array SharedSendResult) (report : PeerReport) : IO Bool := do
  let mut ok ← checkEq s!"{label}: the peer reported one request head per named path"
    paths.size report.requests.size
  for (path, result) in paths.toList.zip results.toList do
    match sharedPathRow? path with
    | none => do
        reportFailure s!"{label}: the {path} caller has a bound peer row"
          "the fixture binds no carrier and ordinal to that path"
        ok := false
    | some (accept, ordinal) =>
        match (report.requests.filter fun request =>
            reportedRequestLine request == s!"GET {path} HTTP/1.1").toList with
        | [row] => do
            let carrier ← checkEq s!"{label}: the {path} request belongs to accept {accept}"
              accept row.accept
            let slot ← checkEq
              s!"{label}: the {path} request is accept {accept}'s request {ordinal}"
              ordinal row.ordinal
            let answered ←
              match (reportedTarget? row).bind sharedPathBody? with
              | some body => checkSharedResponse s!"{label} {path}" body result
              | none => do
                  reportFailure s!"{label}: the {path} peer row selects a body"
                    "the request row's target names no path-selected body"
                  pure false
            ok := (carrier && slot && answered) && ok
        | [] => do
            reportFailure s!"{label}: the peer reported the {path} request row"
              "no such request row in the peer's report"
            ok := false
        | rows => do
            reportFailure s!"{label}: the peer reported one {path} request row"
              s!"got {rows.length} rows for that path"
            ok := false
  pure ok

/-- A pool over the public `sharedPooledPool` boundary, with the caller's own loop, executor and
controls factory. -/
def sharedPool (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (config : Http.Session.Pool.Config Error) :
    IO (Http.Session.Pool Connection Error) :=
  sharedPooledPool config (exchangeConfig none) e lp (unscriptedControls e)

/-- One read of the carrier capability's own record for worker `1`: whether a loop observation names
that worker with an owner TID, and whether no carrier has finished. -/
def sharedWorkerOne (carriers : LeanIn.Runtime.Carriers 256) : IO (Bool × Bool) := do
  let observations ← LeanIn.Runtime.Carriers.loopObservations carriers
  let registered := observations.any fun observation =>
    observation.workerIndex == 1 && observation.ownerTid.isSome
  let finished ← LeanIn.Runtime.Carriers.anyFinished carriers
  pure (registered, !finished)

/-- Assert worker `1`'s register-and-run record in two parts: an observation names that worker with
an owner TID, and no carrier has finished. -/
def checkSharedWorkerOne (label : String) (carriers : LeanIn.Runtime.Carriers 256) : IO Bool := do
  let (registered, running) ← sharedWorkerOne carriers
  let owner ← checkThat s!"{label}: worker 1's loop record names that worker with an owner"
    "no loop observation names worker 1 with an owner thread" registered
  let alive ← checkThat s!"{label}: no carrier has finished"
    "a carrier left, so the second worker is not running" running
  pure (owner && alive)

/-- Wait for worker `1`'s own record. A no-op item enqueued on worker `1`'s pinned lane is taken
only by that worker's carrier, so the promise it resolves is that carrier's own word that its
shift has begun — the loop's owner is recorded before the shift — and the record read after the
wait says the second worker exists and is running. -/
def awaitSharedWorkerOne (e : CheckExecutor) (carriers : LeanIn.Runtime.Carriers 256) : IO Bool := do
  let started ← (IO.Promise.new : IO (IO.Promise Unit))
  BaseIO.toIO (LeanIn.Sched.Executor.pushPinnedRaw e 1
    (LeanIn.Task.Item.sendable
      (LeanIn.Task.Item.ofAction (BaseIO.toIO (IO.Promise.resolve () started)))).val)
  let _ ← IO.wait (IO.Promise.result? started)
  let (registered, running) ← sharedWorkerOne carriers
  pure (registered && running)

/-- The `sharedPooledPool` contract. The owner-local control sends the same two path-distinct
requests through the public boundary on the thread that owns the carrier loop and runs the same
result and peer-row detector, so a detector that cannot bind an ordinary success is not evidence
about the foreign callers. The shared half then runs the public boundary through two dedicated
non-carrier OS threads, one caller at a time while the owner drives worker `0`: the first caller's
`/caller-a` request returns before the second caller starts its `/caller-b` request, and each caller
records the OS thread it ran on and stays alive on a release gate until both have returned, so the
two sends are sequential through one pool and the callers are distinct live threads rather than one
thread reused. Worker `1` of the executor is started only after that control, and the check reads
the carrier capability's own observation — worker `1`'s loop with an owner, no carrier finished —
before the sends and again after both, so a competing worker is observed rather than assumed. The
peer selects a distinct five-byte body per request path, so each caller's typed result must answer
that path's own peer row — the exact accept and ordinal the fixture binds to the path, and the body
that row's request line selects — and the owner lane must close the carrier. -/
def checkSharedPooledPool (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool := do
  let control ← withReportPeer executable "reuse-distinct-response" fun peer => do
    let idleSince ← IO.mkRef (0 : Nat)
    let pool ← sharedPool lp e
      { maxIdlePerOrigin := 1, idleTtlMs := 1000, now := idleSince.get }
    let firstUrl : Url := { plainUrl peer.port with path := "/caller-a" }
    let secondUrl : Url := { plainUrl peer.port with path := "/caller-b" }
    let firstResult ← sharedSendOutcome pool firstUrl
    let secondResult ← sharedSendOutcome pool secondUrl
    let responded ← checkThat
      "owner-local control: both owner-lane callers receive a response through sharedPooledPool"
      s!"the /caller-a caller observed {describeSharedResult firstResult}; the /caller-b caller observed {describeSharedResult secondResult}"
      (sharedSucceeded firstResult && sharedSucceeded secondResult)
    if !responded then do
      try peer.child.kill catch _ => pure ()
      pure false
    else do
      idleSince.set 2000
      let closed ←
        try
          Http.Session.Pool.sweep pool
          checkTrue "owner-local control: the owner lane closes the reused carrier" true
        catch error => do
          reportFailure "owner-local control: the owner lane closes the reused carrier"
            (toString error)
          pure false
      let (report, malformed, exitCode) ← finishReportPeer peer
      let settled ← checkPeerReport "owner-local control" report malformed exitCode
        #[1] #[(1, 1), (1, 2)]
      let bound ← checkSharedPathResults "owner-local control caller"
        #["/caller-a", "/caller-b"] #[firstResult, secondResult] report
      pure (closed && settled && bound)
  -- Worker `1` starts only after the control above, whose root only worker `0` can take while no
  -- second carrier exists, and the capability's own record is what the shared half rests on.
  let carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
  let registered ← awaitSharedWorkerOne e carriers
  let topology ←
    if registered then
      checkSharedWorkerOne "shared pool: before the shared sends" carriers
    else do
      reportFailure
        "shared pool: before the shared sends, worker 1's loop record names that worker with an owner"
        "no loop observation named worker 1 with an owner after the pinned readiness signal"
      pure false
  let mut body := false
  let mut bodyError : Option IO.Error := none
  try
    body ←
      if !topology then pure false
      else withReportPeer executable "reuse-distinct-response" fun peer => do
        -- The clock is the caller's, so reuse and expiry are decisions of this check and not of
        -- wall time: both sends read the same instant, and the owner's sweep reads a later one.
        let idleSince ← IO.mkRef (0 : Nat)
        let pool ← sharedPool lp e
          { maxIdlePerOrigin := 1, idleTtlMs := 1000, now := idleSince.get }
        let firstUrl : Url := { plainUrl peer.port with path := "/caller-a" }
        let secondUrl : Url := { plainUrl peer.port with path := "/caller-b" }
        let hooks ← LeanIn.Runtime.Hooks.new
        let firstDone ← (IO.Promise.new : IO (IO.Promise SharedSendResult))
        let secondDone ← (IO.Promise.new : IO (IO.Promise SharedSendResult))
        let firstTid ← (IO.Promise.new : IO (IO.Promise Nat))
        let secondTid ← (IO.Promise.new : IO (IO.Promise Nat))
        let release ← (IO.Promise.new : IO (IO.Promise Unit))
        let window? ←
          try
            let firstThread ← IO.asTask
              (sharedGatedForeignSend pool firstUrl firstTid firstDone release)
              _root_.Task.Priority.dedicated
            -- The first caller's send has returned before the second caller starts, and the first
            -- caller waits on the release gate, so the two sends reach the pool one at a time
            -- through one reused carrier while both callers stay live.
            let firstOutcome : Except IO.Error SharedSendResult ←
              try pure (.ok (← LeanIn.Runtime.runOn lp e (LeanIn.Runtime.Leaf.awaitPromiseE hooks firstDone)))
              catch error => pure (.error error)
            let secondThread ← IO.asTask
              (sharedGatedForeignSend pool secondUrl secondTid secondDone release)
              _root_.Task.Priority.dedicated
            let secondOutcome : Except IO.Error SharedSendResult ←
              try pure (.ok (← LeanIn.Runtime.runOn lp e (LeanIn.Runtime.Leaf.awaitPromiseE hooks secondDone)))
              catch error => pure (.error error)
            -- Both shared calls were made with worker `1` registered and running.
            let stillRunning ← checkSharedWorkerOne "shared pool: after the shared sends" carriers
            -- Both sends have returned, so the gate is released before either caller is joined,
            -- and the `finally` releases it on a setup error too: no caller can be stranded behind
            -- a gate that is never released.
            release.resolve ()
            let firstJoin ← IO.wait firstThread
            let secondJoin ← IO.wait secondThread
            let firstTid? ← IO.wait (IO.Promise.result? firstTid)
            let secondTid? ← IO.wait (IO.Promise.result? secondTid)
            pure (some (firstOutcome, secondOutcome, stillRunning, firstJoin, secondJoin,
              firstTid?, secondTid?))
          finally
            release.resolve ()
        match window? with
        | some (firstOutcome, secondOutcome, stillRunning, firstJoin, secondJoin, firstTid?,
            secondTid?) => do
            let tids ←
              match firstTid?, secondTid? with
              | some first, some second =>
                  checkThat "shared pool: the two callers run on distinct OS threads"
                    s!"the /caller-a caller ran on thread {first} and the /caller-b caller on thread {second}"
                    (first != second)
              | _, _ => do
                  reportFailure "shared pool: the two callers run on distinct OS threads"
                    "a caller did not record the OS thread it ran on"
                  pure false
            let laneOk ←
              match firstOutcome, secondOutcome with
              | .ok _, .ok _ =>
                  checkTrue "shared pool: the owner lane awaits both callers on worker 0" true
              | .error error, _ => do
                  reportFailure "shared pool: the owner lane awaits both callers on worker 0"
                    s!"the /caller-a wait raised {toString error}"
                  pure false
              | _, .error error => do
                  reportFailure "shared pool: the owner lane awaits both callers on worker 0"
                    s!"the /caller-b wait raised {toString error}"
                  pure false
            match firstOutcome, secondOutcome with
            | .ok firstResult, .ok secondResult => do
                let responded ← checkThat
                  "shared pool: both non-carrier callers receive a response through sharedPooledPool"
                  s!"the /caller-a caller observed {describeSharedResult firstResult}; the /caller-b caller observed {describeSharedResult secondResult}"
                  (sharedSucceeded firstResult && sharedSucceeded secondResult)
                if !responded then do
                  -- The peer is waiting for requests these calls did not send, and its report
                  -- would wait for them; release it instead of reading a report that cannot
                  -- arrive.
                  try peer.child.kill catch _ => pure ()
                  pure false
                else do
                  let joins ←
                    match firstJoin, secondJoin with
                    | .ok (), .ok () => checkTrue "shared pool: both caller threads end" true
                    | _, _ => do
                        reportFailure "shared pool: both caller threads end"
                          s!"the first returned {describeSharedJoin firstJoin}; the second returned {describeSharedJoin secondJoin}"
                        pure false
                  idleSince.set 2000
                  let closed ←
                    try
                      Http.Session.Pool.sweep pool
                      checkTrue "shared pool: the owner lane closes the reused carrier" true
                    catch error => do
                      reportFailure "shared pool: the owner lane closes the reused carrier"
                        (toString error)
                      pure false
                  let (report, malformed, exitCode) ← finishReportPeer peer
                  let settled ← checkPeerReport "shared pool" report malformed exitCode
                    #[1] #[(1, 1), (1, 2)]
                  let bound ← checkSharedPathResults "shared pool caller"
                    #["/caller-a", "/caller-b"] #[firstResult, secondResult] report
                  pure (tids && stillRunning && laneOk && joins && closed && settled && bound)
            | _, _ => do
                reportFailure "shared pool: each caller resolves its typed result"
                  "a caller's waiter returned no typed result"
                try peer.child.kill catch _ => pure ()
                pure false
        | none => do
            reportFailure "shared pool: both callers' sends complete"
              "a send path raised before both caller results were observed"
            pure false
  catch error => bodyError := some error
  LeanIn.Runtime.Carriers.stop carriers
  let joined ←
    try
      LeanIn.Runtime.Carriers.join carriers
      checkTrue "shared pool: worker 1 stops and joins before the owner loop ends" true
    catch error => do
      reportFailure "shared pool: worker 1 stops and joins before the owner loop ends"
        (toString error)
      pure false
  match bodyError with
  | some error => throw error
  | none => pure (control && topology && joined && body)

/-- A fixed-length response carrying `Connection: close` ends the carrier: the caller sees the
field on the first response, the old carrier is not reusable, its next start is refused, and
request 2 arrives on a newly accepted carrier. -/
def checkCloseHeaderRefusesReuse (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withReportPeer executable "reuse-close-header" fun peer => do
    let controls ← unscriptedControls e
    let first : Url := { plainUrl peer.port with path := "/first" }
    let second : Url := { first with path := "/second" }
    match ← runEA lp e (connect (exchangeConfig none) (getRequest first) controls) with
    | .error error => do
        reportFailure "closing response head: the first carrier opens" (toString error)
        abandonCarrierCase
    | .ok connection => do
        let mut ok := true
        match ← runEA lp e (Connection.start connection (getRequest first) controls .keepAlive) with
        | .error error => do
            reportFailure "closing response head: the first exchange starts" (toString error)
            ok := false
        | .ok (.error error) => do
            reportFailure "closing response head: the first exchange starts" (reprStr error)
            ok := false
        | .ok (.ok stream) => do
            ok := (← checkFixedExchange lp e "first exchange" stream) && ok
            ok := (← checkEq
              "closing response head: the first response carries exactly one Connection: close"
              #["close"] (headerValues stream.response.headers "connection")) && ok
        match ← runEA lp e (Connection.reusable? connection) with
        | .ok false =>
            ok := (← checkTrue
              "closing response head: the old carrier is not reusable" true) && ok
        | .ok true => do
            reportFailure "closing response head: the old carrier is not reusable"
              "the carrier reported itself reusable"
            ok := false
        | .error error => do
            reportFailure "closing response head: the old carrier is not reusable"
              (toString error)
            ok := false
        match ← runEA lp e (Connection.start connection (getRequest second) controls .keepAlive) with
        | .ok (.error (.notReusable _)) =>
            ok := (← checkTrue "closing response head: the old carrier refuses request 2"
              true) && ok
        | .ok (.error error) => do
            reportFailure "closing response head: the old carrier refuses request 2"
              (reprStr error)
            ok := false
        | .ok (.ok _) => do
            reportFailure "closing response head: the old carrier refuses request 2"
              "an exchange started"
            ok := false
        | .error error => do
            reportFailure "closing response head: the old carrier refuses request 2"
              (toString error)
            ok := false
        match ← runEA lp e (Connection.close connection) with
        | .ok (.ok ()) =>
            ok := (← checkTrue "closing response head: the old carrier closes without an error"
              true) && ok
        | other => do
            reportFailure "closing response head: the old carrier closes without an error"
              (reprStr other)
            ok := false
        match ← runEA lp e (connect (exchangeConfig none) (getRequest second) controls) with
        | .error error => do
            reportFailure "closing response head: a new carrier opens for request 2"
              (toString error)
            ok := false
        | .ok fresh => do
            match ← runEA lp e (Connection.start fresh (getRequest second) controls) with
            | .error error => do
                reportFailure "closing response head: request 2 starts on the new carrier"
                  (toString error)
                ok := false
            | .ok (.error error) => do
                reportFailure "closing response head: request 2 starts on the new carrier"
                  (reprStr error)
                ok := false
            | .ok (.ok stream) =>
                ok := (← checkFixedExchange lp e "second exchange" stream) && ok
            match ← runEA lp e (Connection.close fresh) with
            | .ok (.ok ()) =>
                ok := (← checkTrue
                  "closing response head: the new carrier closes without an error"
                  true) && ok
            | other => do
                reportFailure
                  "closing response head: the new carrier closes without an error"
                  (reprStr other)
                ok := false
        let (report, malformed, exitCode) ← finishReportPeer peer
        ok := (← checkPeerReport "closing response head" report malformed exitCode
          #[1, 2] #[(1, 1), (2, 1)]) && ok
        ok := (← checkEq
          "closing response head: the peer received the two named requests in order"
          #["GET /first HTTP/1.1", "GET /second HTTP/1.1"]
          (report.requests.map reportedRequestLine)) && ok
        pure ok

/-- A close-delimited response ends the carrier even without an explicit `Connection` field: the
first response carries none of `Content-Length`, `Transfer-Encoding` or `Connection`, its body
completes at the peer's close, the old carrier is not reusable and refuses request 2, and request 2
arrives on a newly accepted carrier. The fixed-length and closing-header cases ran earlier, so the
absent-field assertions use detectors shown working in this run. -/
def checkCloseDelimitedRefusesReuse (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withReportPeer executable "reuse-close-delimited" fun peer => do
    let controls ← unscriptedControls e
    let first : Url := { plainUrl peer.port with path := "/first" }
    let second : Url := { first with path := "/second" }
    match ← runEA lp e (connect (exchangeConfig none) (getRequest first) controls) with
    | .error error => do
        reportFailure "close-delimited response: the first carrier opens" (toString error)
        abandonCarrierCase
    | .ok connection => do
        let mut ok := true
        match ← runEA lp e (Connection.start connection (getRequest first) controls .keepAlive) with
        | .error error => do
            reportFailure "close-delimited response: the first exchange starts"
              (toString error)
            ok := false
        | .ok (.error error) => do
            reportFailure "close-delimited response: the first exchange starts"
              (reprStr error)
            ok := false
        | .ok (.ok stream) => do
            let status ← checkEq "first exchange: the status is 200"
              200 stream.response.status.code
            ok := status && ok
            ok := (← checkEq "first exchange: no Content-Length is reported"
              (none : Option String)
              (headerOf? stream.response.headers "content-length")) && ok
            ok := (← checkEq "first exchange: no Transfer-Encoding is reported"
              (none : Option String)
              (headerOf? stream.response.headers "transfer-encoding")) && ok
            ok := (← checkEq "first exchange: no Connection field is reported"
              #[] (headerValues stream.response.headers "connection")) && ok
            let drained ← drain lp e stream #[]
            ok := (← checkEqBytes "first exchange: the body runs to the peer's close"
              closeBody (dataBytes drained.pieces)) && ok
            ok := (← checkCompleted "first exchange: the peer's close completes the body"
              drained.outcome) && ok
        match ← runEA lp e (Connection.reusable? connection) with
        | .ok false =>
            ok := (← checkTrue
              "close-delimited response: the old carrier is not reusable" true) && ok
        | .ok true => do
            reportFailure "close-delimited response: the old carrier is not reusable"
              "the carrier reported itself reusable"
            ok := false
        | .error error => do
            reportFailure "close-delimited response: the old carrier is not reusable"
              (toString error)
            ok := false
        match ← runEA lp e (Connection.start connection (getRequest second) controls .keepAlive) with
        | .ok (.error (.notReusable _)) =>
            ok := (← checkTrue
              "close-delimited response: the old carrier refuses request 2" true) && ok
        | .ok (.error error) => do
            reportFailure "close-delimited response: the old carrier refuses request 2"
              (reprStr error)
            ok := false
        | .ok (.ok _) => do
            reportFailure "close-delimited response: the old carrier refuses request 2"
              "an exchange started"
            ok := false
        | .error error => do
            reportFailure "close-delimited response: the old carrier refuses request 2"
              (toString error)
            ok := false
        match ← runEA lp e (Connection.close connection) with
        | .ok (.ok ()) =>
            ok := (← checkTrue
              "close-delimited response: the old carrier closes without an error" true) && ok
        | other => do
            reportFailure "close-delimited response: the old carrier closes without an error"
              (reprStr other)
            ok := false
        match ← runEA lp e (connect (exchangeConfig none) (getRequest second) controls) with
        | .error error => do
            reportFailure "close-delimited response: a new carrier opens for request 2"
              (toString error)
            ok := false
        | .ok fresh => do
            match ← runEA lp e (Connection.start fresh (getRequest second) controls) with
            | .error error => do
                reportFailure
                  "close-delimited response: request 2 starts on the new carrier"
                  (toString error)
                ok := false
            | .ok (.error error) => do
                reportFailure
                  "close-delimited response: request 2 starts on the new carrier"
                  (reprStr error)
                ok := false
            | .ok (.ok stream) =>
                ok := (← checkFixedExchange lp e "second exchange" stream) && ok
            match ← runEA lp e (Connection.close fresh) with
            | .ok (.ok ()) =>
                ok := (← checkTrue
                  "close-delimited response: the new carrier closes without an error"
                  true) && ok
            | other => do
                reportFailure
                  "close-delimited response: the new carrier closes without an error"
                  (reprStr other)
                ok := false
        let (report, malformed, exitCode) ← finishReportPeer peer
        ok := (← checkPeerReport "close-delimited response" report malformed exitCode
          #[1, 2] #[(1, 1), (2, 1)]) && ok
        ok := (← checkEq
          "close-delimited response: the peer received the two named requests in order"
          #["GET /first HTTP/1.1", "GET /second HTTP/1.1"]
          (report.requests.map reportedRequestLine)) && ok
        pure ok

/-- A request naming another origin is refused at the carrier boundary before any request byte
reaches the peer: the error names both origins, and the peer counts every client byte through EOF
and reports one accepted carrier carrying none. The reusable case ran first and showed the same
byte counter reporting a positive total. -/
def checkForeignOriginRefused (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withReportPeer executable "guard" fun peer => do
    let controls ← unscriptedControls e
    let originA : Url := { plainUrl peer.port with path := "/first" }
    let originB : Url := { originA with host := "127.0.0.2" }
    match ← runEA lp e (connect (exchangeConfig none) (getRequest originA) controls) with
    | .error error => do
        reportFailure "carrier origin: the carrier opens for origin A" (toString error)
        abandonCarrierCase
    | .ok connection => do
        let mut ok := true
        match ← runEA lp e (Connection.start connection (getRequest originB) controls) with
        | .ok (.error (.exchange (.invalidUrl detail))) => do
            ok := (← checkTrue "carrier origin: the refusal names the carried origin"
              (detail.contains s!"http://127.0.0.1:{peer.port}")) && ok
            ok := (← checkTrue "carrier origin: the refusal names the requested origin"
              (detail.contains s!"http://127.0.0.2:{peer.port}")) && ok
        | .ok (.error error) => do
            reportFailure
              "carrier origin: the foreign-origin request is refused as an origin mismatch"
              (reprStr error)
            ok := false
        | .ok (.ok stream) => do
            let _ ← runEA lp e (Stream.close stream)
            reportFailure
              "carrier origin: the foreign-origin request is refused as an origin mismatch"
              "an exchange started"
            ok := false
        | .error error => do
            reportFailure
              "carrier origin: the foreign-origin request is refused as an origin mismatch"
              (toString error)
            ok := false
        match ← runEA lp e (Connection.close connection) with
        | .ok (.ok ()) =>
            ok := (← checkTrue "carrier origin: the carrier closes without an error"
              true) && ok
        | other => do
            reportFailure "carrier origin: the carrier closes without an error"
              (reprStr other)
            ok := false
        let (report, malformed, exitCode) ← finishReportPeer peer
        ok := (← checkPeerReport "carrier origin" report malformed exitCode #[1] #[]) && ok
        ok := (← checkTrue "carrier origin: the accepted carrier carried no request"
          report.requests.isEmpty) && ok
        ok := (← checkEq "carrier origin: the accepted carrier received no bytes"
          #[(1, 0)] report.bytes) && ok
        pure ok

/-- While a first stream is live, a second start on the same connection is refused as `.busy`
before writing. Closing the first stream ends the carrier, and the peer reports one accept, one
request, and a byte total equal to the first actual request head's length. The reusable case ran
first and showed the same counter reporting a positive total. -/
def checkBusyWhileActive (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withReportPeer executable "hold-count" fun peer => do
    let controls ← unscriptedControls e
    let url : Url := { plainUrl peer.port with path := "/held" }
    match ← runEA lp e (connect (exchangeConfig none) (getRequest url) controls) with
    | .error error => do
        reportFailure "active stream: the carrier opens for the request's origin"
          (toString error)
        abandonCarrierCase
    | .ok connection => do
        let mut ok := true
        match ← runEA lp e (Connection.start connection (getRequest url) controls) with
        | .error error => do
            reportFailure "active stream: the first exchange returns a live stream"
              (toString error)
            ok := false
        | .ok (.error error) => do
            reportFailure "active stream: the first exchange returns a live stream"
              (reprStr error)
            ok := false
        | .ok (.ok stream) => do
            match ← runEA lp e (Connection.start connection (getRequest url) controls) with
            | .ok (.error .busy) =>
                ok := (← checkTrue
                  "active stream: a second start is refused as busy" true) && ok
            | .ok (.error error) => do
                reportFailure "active stream: a second start is refused as busy"
                  (reprStr error)
                ok := false
            | .ok (.ok second) => do
                let _ ← runEA lp e (Stream.close second)
                reportFailure "active stream: a second start is refused as busy"
                  "a second exchange started"
                ok := false
            | .error error => do
                reportFailure "active stream: a second start is refused as busy"
                  (toString error)
                ok := false
            match ← runEA lp e (Stream.close stream) with
            | .ok () =>
                ok := (← checkTrue "active stream: closing the first stream ends the carrier"
                  true) && ok
            | .error error => do
                reportFailure "active stream: closing the first stream ends the carrier"
                  (toString error)
                ok := false
        let _ ← runEA lp e (Connection.close connection)
        let (report, malformed, exitCode) ← finishReportPeer peer
        ok := (← checkPeerReport "active stream" report malformed exitCode #[1] #[(1, 1)]) && ok
        let firstHeadBytes :=
          match report.requests[0]? with
          | some request => request.head.size
          | none => 0
        ok := (← checkEq "active stream: the byte count equals the first request head's length"
          #[(1, firstHeadBytes)] report.bytes) && ok
        pure ok

/-! ## Completion-close failure -/

/-- Lift one `IO` action into the adapter's error channel. A test-only carrier `Link` needs it to
count its own closes and to answer one read without an external system. -/
def eaIO {α : Type} (action : IO α) : EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- A carrier `Link` in place of the peer: the write succeeds, the first read delivers a complete
`HTTP/1.1 204 No Content` response, so the exchange has no data pieces and its trailer section
arrives on the next read, and `close` counts its calls — the first fails with the injected cleanup
failure and the second succeeds with no note. The counter is what the case reads to see how many
releases the API attempted. -/
def completionCloseLink (response : ByteArray) : IO (IO.Ref Nat × Link) := do
  let closes ← IO.mkRef (0 : Nat)
  let reads ← IO.mkRef (0 : Nat)
  let link : Link :=
    { read := fun _ () => do
        let n ← eaIO (reads.modifyGet fun n => (n, n + 1))
        if n == 0 then pure (.data response) else pure (.eof : RawRead)
      write := fun _ _ => pure ()
      close := fun () => do
        let n ← eaIO (closes.modifyGet fun n => (n + 1, n + 1))
        if n == 1 then
          throw (.cleanupFailed "injected completion-close failure")
        else
          pure none }
  pure (closes, link)

/-- A closing-mode exchange whose completion close fails reports that failure from the
`Stream.read?` that consumes completion, without another close attempt for the same generation; a
later explicit `Connection.close` performs the retry and succeeds. The no-body response delivers
its empty trailer section on the first read, and the following read consumes completion. The
close counter is the positive control that a release was attempted, and the retry advances that
same counter. -/
def checkCompletionCloseFailure (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let controls ← unscriptedControls e
  let (closes, link) ← completionCloseLink (utf8 "HTTP/1.1 204 No Content\r\n\r\n")
  let url : Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/completion-close" }
  let request := getRequest url
  match ← runEA lp e
      (TransportLeanin.InternalTesting.connectionWithLink (exchangeConfig none) request link) with
  | .error error => do
      reportFailure
        "completion close failure: the carrier is built over the injected link" (toString error)
      pure false
  | .ok connection => do
      let mut ok := true
      match ← runEA lp e (Connection.start connection request controls .closing) with
      | .error error => do
          reportFailure
            "completion close failure: the closing-mode exchange returns its stream"
            (toString error)
          pure false
      | .ok (.error error) => do
          reportFailure
            "completion close failure: the closing-mode exchange returns its stream"
            (reprStr error)
          pure false
      | .ok (.ok stream) => do
          ok := (← checkEq "completion close failure: the no-body response head arrives"
            204 stream.response.status.code) && ok
          match ← runEA lp e (Stream.read? stream) with
          | .ok (some (.trailers fields)) =>
              ok := (← checkThat
                "completion close failure: the first read yields the empty trailer piece"
                s!"the trailer piece carried {fields.size} fields" (fields.size == 0)) && ok
          | .ok (some piece) => do
              reportFailure
                "completion close failure: the first read yields the empty trailer piece"
                s!"the read returned {describePiece piece}"
              ok := false
          | .ok none => do
              reportFailure
                "completion close failure: the first read yields the empty trailer piece"
                "the stream completed without a trailer piece"
              ok := false
          | .error error => do
              reportFailure
                "completion close failure: the first read yields the empty trailer piece"
                s!"the read ended as {reprStr error}"
              ok := false
          match ← runEA lp e (Stream.read? stream) with
          | .error (.cleanupFailed detail) =>
              ok := (← checkEq
                "completion close failure: the completion read reports the injected cleanup failure"
                "injected completion-close failure" detail) && ok
          | .error error => do
              reportFailure
                "completion close failure: the completion read reports the injected cleanup failure"
                s!"the read ended as {reprStr error}"
              ok := false
          | .ok _ => do
              reportFailure
                "completion close failure: the completion read reports the injected cleanup failure"
                "the read returned a response piece instead of the cleanup failure"
              ok := false
          ok := (← checkEq
            "completion close failure: the completion read leaves the close attempted exactly once"
            1 (← closes.get)) && ok
          match ← runEA lp e (Connection.close connection) with
          | .ok (.ok ()) =>
              ok := (← checkTrue
                "completion close failure: the explicit close retries successfully" true) && ok
          | other => do
              reportFailure
                "completion close failure: the explicit close retries successfully"
                (reprStr other)
              ok := false
          ok := (← checkEq
            "completion close failure: the explicit retry advances the same counter"
            2 (← closes.get)) && ok
          pure ok

/-- A carrier `Link` whose close counter fails the first release with the injected cleanup failure
and reports `note` as its close note on the second, successful release. The counter is what the
case reads to show that the first close attempted a release and the retry performed a new one. -/
def closeNoteLink (note : Error) : IO (IO.Ref Nat × Link) := do
  let closes ← IO.mkRef (0 : Nat)
  let link : Link :=
    { read := fun _ () => pure (.eof : RawRead)
      write := fun _ _ => pure ()
      close := fun () => do
        let n ← eaIO (closes.modifyGet fun n => (n + 1, n + 1))
        if n == 1 then
          throw (.cleanupFailed "injected carrier close failure")
        else
          pure (some note) }
  pure (closes, link)

/-- A fresh carrier whose first `Connection.close` fails keeps its pending close notice, and the
retried close that succeeds exposes exactly that notice. The typed carrier failure and the
advancing close counter are the positive controls: the first close really attempted a release, and
the second really performed a new one, so the note assertion is not vacuous about the retry. The
note is read only after the retry succeeds. -/
def checkCloseNoteAfterRetry (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let note : Error := .tlsFailed .record
  let (closes, link) ← closeNoteLink note
  let url : Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/close-note" }
  let request := getRequest url
  match ← runEA lp e
      (TransportLeanin.InternalTesting.connectionWithLink
        (exchangeConfig none) request link) with
  | .error error => do
      reportFailure "close note after retry: the carrier is built over the injected link"
        (toString error)
      pure false
  | .ok connection => do
      let mut ok := true
      match ← runEA lp e (Connection.close connection) with
      | .ok (.error (.exchange error)) =>
          ok := (← checkEq
            "close note after retry: the first close reports the typed carrier failure"
            (.cleanupFailed "injected carrier close failure") error) && ok
      | .ok (.error other) => do
          reportFailure
            "close note after retry: the first close reports the typed carrier failure"
            s!"the close did not report the carrier error: {reprStr other}"
          ok := false
      | .ok (.ok ()) => do
          reportFailure
            "close note after retry: the first close reports the typed carrier failure"
            "the close reported success"
          ok := false
      | .error error => do
          reportFailure
            "close note after retry: the first close reports the typed carrier failure"
            (toString error)
          ok := false
      ok := (← checkEq "close note after retry: the first close attempted one release"
        1 (← closes.get)) && ok
      let retryOk ←
        match ← runEA lp e (Connection.close connection) with
        | .ok (.ok ()) =>
            checkTrue "close note after retry: the retried close releases the carrier" true
        | other => do
            reportFailure "close note after retry: the retried close releases the carrier"
              (reprStr other)
            pure false
      ok := retryOk && ok
      ok := (← checkEq "close note after retry: the retry advanced the same close counter"
        2 (← closes.get)) && ok
      if !retryOk then
        pure false
      else
        match ← runEA lp e (Connection.closeNote? connection) with
        | .error error => do
            reportFailure
              "close note after retry: the successful retry exposes exactly the pending close notice"
              (toString error)
            pure false
        | .ok observed =>
            ok := (← checkThat
              "close note after retry: the successful retry exposes exactly the pending close notice"
              s!"the close note was {reprStr observed}"
              (observed == some note)) && ok
            pure ok

/-! ## In-memory transport exchange -/

/-- The response bytes the loopback peer's `normal` target serves: a fixed-length 200 head with
`Connection: close`, followed by `fixedBody`. The in-memory transport scripts exactly these bytes,
and the same-run pinned route reads them from the peer for the same request. -/
def fixedResponseBytes : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n" ++ fixedBody

/-- An in-memory carrier record built from `IO.Ref` state and no socket or pinned client: `recv`
hands out the scripted response in one bounded chunk and then a clean end, `send` appends every
written request byte to the sink, and `close` counts releases. The scripted bytes are immediately
ready, so `recv` reads no wall clock and arms no wait. -/
structure MemoryTransport where
  transport : Transport
  reads : IO.Ref Nat
  written : IO.Ref ByteArray
  closes : IO.Ref Nat

/-- Build the in-memory `Transport` over the `IO.Ref` state a case observes. -/
def memoryTransport (response : ByteArray) : IO MemoryTransport := do
  let reads ← IO.mkRef (0 : Nat)
  let written ← IO.mkRef ByteArray.empty
  let closes ← IO.mkRef (0 : Nat)
  let cursor ← IO.mkRef (0 : Nat)
  let transport : Transport :=
    { recv := fun _controls _clock _deadline => do
        eaIO (reads.modify (· + 1))
        let position ← eaIO cursor.get
        if position >= response.size then
          pure (.ok (some none))
        else do
          let stop := min (position + 65536) response.size
          let chunk := response.extract position stop
          eaIO (cursor.set stop)
          pure (.ok (some (some chunk)))
      send := fun bytes => do
        eaIO (written.modify (· ++ bytes))
      close := fun () => do
        eaIO (closes.modify (· + 1)) }
  pure { transport, reads, written, closes }

/-- The outcome sequence one exchange produced: the head status, every returned piece in order
(body pieces and trailer sections), and completion. Two routes over the same bytes must agree on
every entry. -/
def exchangeOutcomeSequence (head : Http.StreamResponse) (drained : Drained) : Array String :=
  let ending :=
    match drained.outcome with
    | .ok () => #["complete"]
    | .error error => #[s!"error {reprStr error}"]
  let pieces := drained.pieces.map describePiece
  #[s!"head status {head.status.code}"] ++ pieces ++ ending

/-- The request bytes the engine's start transition emits, head and nonempty body writes in order,
as the exchange seam hands them to the carrier. -/
def renderedRequestBytes (limits : Http.Wire.Limits) (request : Request)
    (connectionMode : Http.Wire.ConnectionMode) : ByteArray :=
  let transition := Http.Engine.start limits request connectionMode
  transition.actions.foldl (fun acc action =>
    match action with
    | .writeRequestHead bytes => acc ++ bytes
    | .writeRequestBody bytes => if bytes.isEmpty then acc else acc ++ bytes
    | _ => acc) ByteArray.empty

/-- A complete exchange runs over an in-memory `Transport` that is not a pinned TCP client, and its
outcome sequence matches the pinned loopback route's for the same scripted response bytes. The
pinned control runs first against the peer's `normal` target, whose response bytes the in-memory
record scripts; the in-memory route runs through `InternalTesting.connectionWithTransport`,
`Connection.start`, and `Stream.read?`. The record's sink must receive the engine's rendered request
head, its read counter must show the scripted response was read, and its close counter must show the
completion released the carrier once. -/
def checkTransportRecordExchange (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable "normal" none fun peer => do
    let request := getRequest (plainUrl peer.port)
    let config := exchangeConfig none
    let pinned? ←
      match ← runEA lp e (openStream config request (← unscriptedControls e)) with
      | .error error => do
          reportFailure
            "transport record exchange: the pinned route delivers the response head"
            (toString error)
          pure (none : Option (Http.StreamResponse × Drained))
      | .ok stream => do
          let drained ← drain lp e stream #[]
          pure (some (stream.response, drained))
    match pinned? with
    | none => pure false
    | some (pinnedHead, pinnedDrained) => do
        let memory ← memoryTransport fixedResponseBytes
        let memoryControls ← unscriptedControls e
        let memory? ←
          match ← runEA lp e
              (TransportLeanin.InternalTesting.connectionWithTransport
                config request memory.transport) with
          | .error error => do
              reportFailure
                "transport record exchange: the in-memory carrier builds a connection from the record"
                (toString error)
              pure (none : Option (Http.StreamResponse × Drained))
          | .ok connection =>
              match ← runEA lp e (Connection.start connection request memoryControls .closing) with
              | .error error => do
                  reportFailure
                    "transport record exchange: the in-memory connection starts the exchange"
                    (toString error)
                  pure none
              | .ok (.error error) => do
                  reportFailure
                    "transport record exchange: the in-memory connection starts the exchange"
                    (reprStr error)
                  pure none
              | .ok (.ok stream) => do
                  let drained ← drain lp e stream #[]
                  pure (some (stream.response, drained))
        match memory? with
        | none => pure false
        | some (memoryHead, memoryDrained) => do
            let mut ok := true
            let pinnedSequence := exchangeOutcomeSequence pinnedHead pinnedDrained
            let memorySequence := exchangeOutcomeSequence memoryHead memoryDrained
            ok := (← checkEq
              "transport record exchange: the in-memory route matches the pinned route's outcome sequence"
              pinnedSequence memorySequence) && ok
            ok := (← checkEq
              "transport record exchange: the in-memory response head matches the pinned route's"
              pinnedHead memoryHead) && ok
            ok := (← checkEq "transport record exchange: the in-memory head status is 200"
              200 memoryHead.status.code) && ok
            ok := (← checkEqBytes
              "transport record exchange: the in-memory body is the scripted fixed body"
              fixedBody (dataBytes memoryDrained.pieces)) && ok
            ok := (← checkCompleted
              "transport record exchange: the in-memory exchange completes"
              memoryDrained.outcome) && ok
            ok := (← checkEqBytes
              "transport record exchange: the sink received the rendered request head"
              (renderedRequestBytes config.limits request .closing)
              (← memory.written.get)) && ok
            ok := (← checkEq
              "transport record exchange: the carrier read the scripted response"
              true (0 < (← memory.reads.get))) && ok
            ok := (← checkEq
              "transport record exchange: the completion released the carrier once"
              1 (← memory.closes.get)) && ok
            pure ok

/-! ## Released runtime -/

/-- Render a carrier failure by its constructor, so a case that expected one typed result reports
the one it observed. -/
def describeNetError : LeanIn.Net.Error → String
  | .connect message => s!".connect {message}"
  | .dns message => s!".dns {message}"
  | .deadline => ".deadline"
  | .cancelled => ".cancelled"
  | .busy => ".busy"
  | .closed => ".closed"
  | .io message => s!".io {message}"

/-- A write on a client whose owning runtime was released is exactly `LeanIn.Net.Error.closed`.
The standalone caller connects to the package's loopback peer in `request-head` mode and sends one
valid request inside `Runtime.runFresh`; that call returns the client and releases the runtime it
created, so the following single nonempty write on that same client has no loop to submit on and
must be classified as closed. The peer's port line is read before the connect, so its listener is
bound first. `.io`, success, and every other typed result fail the assertion. -/
def checkReleasedWriteClosed (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "request-head" none fun peer => do
    let address : Std.Net.SocketAddress :=
      .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat peer.port }
    let request : ByteArray :=
      "GET /released-write HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8
    let program : LeanIn.Task.EAsync LeanIn.Net.Error LeanIn.Net.Tcp.Client := do
      let client ← LeanIn.Net.Tcp.connectAddr address
      LeanIn.Net.Tcp.transport.sendAll client #[request]
      pure client
    let connected? ←
      try
        pure (some (← LeanIn.Runtime.runFresh e program))
      catch error => do
        reportFailure
          "released write: the caller connects and sends one request inside its own runtime"
          (toString error)
        pure none
    match connected? with
    | none => pure false
    | some (.error error) => do
        reportFailure
          "released write: the caller connects and sends one request inside its own runtime"
          s!"the typed result was {describeNetError error}"
        pure false
    | some (.ok client) => do
        let outcome ← LeanIn.Runtime.run e
          (LeanIn.Net.Tcp.transport.sendAll client #[ByteArray.mk #[0x41]])
        match outcome with
        | .error .closed => do
            IO.println
              "PASS released write: a write on a client whose owning runtime was released is exactly the closed typed result"
            pure true
        | .ok () => do
            reportFailure
              "released write: a write on a client whose owning runtime was released is exactly the closed typed result"
              "the write reported success"
            pure false
        | .error error => do
            reportFailure
              "released write: a write on a client whose owning runtime was released is exactly the closed typed result"
              s!"the write reported {describeNetError error}"
            pure false

/-- Run only the released-write case against the package-local loopback peer, so the focused mode
measures that case and nothing else. -/
def runFreshClosed (executable : String) : IO UInt32 := do
  let result ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      pure (if (← checkReleasedWriteClosed e executable) then 0 else 1)
    catch error => do
      IO.println s!"FAIL released write: {error}"
      pure 1
  LeanIn.Runtime.Io.stop
  IO.println (if result == 0 then
    "PASS transport-leanin: the released-write case passed"
  else
    "FAIL transport-leanin: the released-write case failed")
  pure result

/-- Run only the foreign-close case against the package-local loopback peer, so the focused mode
measures that case and nothing else. -/
def runForeignClose (executable : String) : IO UInt32 := do
  let result ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      pure (if (← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkForeignCloseRefused lp e executable) then 0 else 1)
    catch error => do
      IO.println s!"FAIL owner close: {error}"
      pure 1
  LeanIn.Runtime.Io.stop
  IO.println (if result == 0 then
    "PASS transport-leanin: the owner-close case passed"
  else
    "FAIL transport-leanin: the owner-close case failed")
  pure result

/-- Run only the shared-pool case against the package-local loopback peer, so the focused mode
measures that case and nothing else. The case's topology is two workers, and the scenario starts
worker `1` itself after the owner-local control, so the executor is allocated inside the owner
loop's scope. -/
def runSharedPool (executable : String) : IO UInt32 := do
  let result ←
    try
      pure (if (← LeanIn.Runtime.withCarrierLoop fun lp => do
          let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
          checkSharedPooledPool lp e executable) then 0 else 1)
    catch error => do
      IO.println s!"FAIL shared pool: {error}"
      pure 1
  LeanIn.Runtime.Io.stop
  IO.println (if result == 0 then
    "PASS transport-leanin: the shared-pool case passed"
  else
    "FAIL transport-leanin: the shared-pool case failed")
  pure result

/-! ## The unpinned client route -/

/-- One exchange over the public `connect` boundary with the selected client kind: connect, read
`Connection.clientKind` by BEq on the accessor's own result, start the request on the carrier,
drain the response to completion with status 200 and the peer's fixed body, and close. -/
private def carrierKindExchange (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) (config : Config) (expected : ClientKind) (label : String) : IO Bool :=
  withPeer executable "normal" none fun peer => do
    let controls ← unscriptedControls e
    let request := getRequest (plainUrl peer.port)
    match ← runEA lp e (connect config request controls) with
    | .error error => do
        reportFailure s!"{label}: the carrier opens for the request's origin" (toString error)
        pure false
    | .ok connection => do
        let kind ← checkEq s!"{label}: Connection.clientKind is the selected client kind"
          expected (Connection.clientKind connection)
        match ← runEA lp e (Connection.start connection request controls) with
        | .error error => do
            reportFailure s!"{label}: the exchange starts on the carrier" (toString error)
            let _ ← runEA lp e (Connection.close connection)
            pure false
        | .ok (.error error) => do
            reportFailure s!"{label}: the exchange starts on the carrier" (reprStr error)
            let _ ← runEA lp e (Connection.close connection)
            pure false
        | .ok (.ok stream) => do
            let status ← checkEq s!"{label}: the status is 200"
              200 stream.response.status.code
            let drained ← drain lp e stream #[]
            let body ← checkEqBytes s!"{label}: the body arrives whole"
              fixedBody (dataBytes drained.pieces)
            let complete ← checkCompleted s!"{label}: the exchange completes" drained.outcome
            let closed ←
              match ← runEA lp e (Connection.close connection) with
              | .ok (.ok ()) =>
                  checkTrue s!"{label}: the carrier closes without an error" true
              | other => do
                  reportFailure s!"{label}: the carrier closes without an error" (reprStr other)
                  pure false
            pure (kind && status && body && complete && closed)

/-- The carrier-kind observation binds the ordinary-client operand at the public `connect`
boundary, with the default configuration's `.pinned` kind as the affirmative control in the same
run. -/
def checkUnpinnedCarrierKind (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool := do
  let ordinaryConfig : Config := { exchangeConfig none with clientKind := .ordinary }
  -- The pinned default runs first: its connect budget arms a live timer on the loop's wheel,
  -- which must be retired before the ordinary route's caller-clock connect arms its harness one.
  let pinned ← carrierKindExchange lp e executable (exchangeConfig none) .pinned
    "pinned default carrier kind"
  let ordinary ← carrierKindExchange lp e executable ordinaryConfig .ordinary
    "unpinned carrier kind"
  pure (ordinary && pinned)

/-- An ordinary-client exchange through the public `sharedPooledPool` boundary from two
non-carrier OS-thread callers, sequential on one reused carrier while both callers stay live on a
release gate. Each caller's typed result answers its own path's peer row, and the owner lane's
sweep closes the reused carrier through the ordinary client. -/
def checkUnpinnedSharedPool (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withReportPeer executable "reuse-distinct-response" fun peer => do
    let idleSince ← IO.mkRef (0 : Nat)
    let ordinaryConfig : Config := { exchangeConfig none with clientKind := .ordinary }
    -- One harness clock and never-set stop across every per-exchange Controls the pool asks for:
    -- a carrier loop's wheel carries one clock identity for its lifetime.
    let hc ← LeanIn.Runtime.HarnessClock.new
    let stop ← neverSetStop
    let controlsFactory : IO Controls := harnessControlsOf e hc stop none
    let pool ← sharedPooledPool
      { maxIdlePerOrigin := 1, idleTtlMs := 1000, now := idleSince.get }
      ordinaryConfig e lp controlsFactory
    let firstUrl : Url := { plainUrl peer.port with path := "/caller-a" }
    let secondUrl : Url := { plainUrl peer.port with path := "/caller-b" }
    let hooks ← LeanIn.Runtime.Hooks.new
    let firstDone ← (IO.Promise.new : IO (IO.Promise SharedSendResult))
    let secondDone ← (IO.Promise.new : IO (IO.Promise SharedSendResult))
    let firstTid ← (IO.Promise.new : IO (IO.Promise Nat))
    let secondTid ← (IO.Promise.new : IO (IO.Promise Nat))
    let release ← (IO.Promise.new : IO (IO.Promise Unit))
    let window? ←
      try
        let firstThread ← IO.asTask
          (sharedGatedForeignSend pool firstUrl firstTid firstDone release)
          _root_.Task.Priority.dedicated
        let firstOutcome : Except IO.Error SharedSendResult ←
          try pure (.ok (← LeanIn.Runtime.runOn lp e
              (LeanIn.Runtime.Leaf.awaitPromiseE hooks firstDone)))
          catch error => pure (.error error)
        let secondThread ← IO.asTask
          (sharedGatedForeignSend pool secondUrl secondTid secondDone release)
          _root_.Task.Priority.dedicated
        let secondOutcome : Except IO.Error SharedSendResult ←
          try pure (.ok (← LeanIn.Runtime.runOn lp e
              (LeanIn.Runtime.Leaf.awaitPromiseE hooks secondDone)))
          catch error => pure (.error error)
        release.resolve ()
        let firstJoin ← IO.wait firstThread
        let secondJoin ← IO.wait secondThread
        let firstTid? ← IO.wait (IO.Promise.result? firstTid)
        let secondTid? ← IO.wait (IO.Promise.result? secondTid)
        pure (some (firstOutcome, secondOutcome, firstJoin, secondJoin, firstTid?, secondTid?))
      finally
        release.resolve ()
    match window? with
    | none => do
        reportFailure "unpinned shared pool: both callers' sends complete"
          "a send path raised before both caller results were observed"
        try peer.child.kill catch _ => pure ()
        pure false
    | some (firstOutcome, secondOutcome, firstJoin, secondJoin, firstTid?, secondTid?) => do
        let tids ←
          match firstTid?, secondTid? with
          | some first, some second =>
              checkThat "unpinned shared pool: the two callers run on distinct OS threads"
                s!"the /caller-a caller ran on thread {first} and the /caller-b caller on thread {second}"
                (first != second)
          | _, _ => do
              reportFailure "unpinned shared pool: the two callers run on distinct OS threads"
                "a caller did not record the OS thread it ran on"
              pure false
        let laneOk ←
          match firstOutcome, secondOutcome with
          | .ok _, .ok _ =>
              checkTrue "unpinned shared pool: the owner lane awaits both callers on worker 0" true
          | .error error, _ => do
              reportFailure "unpinned shared pool: the owner lane awaits both callers on worker 0"
                s!"the /caller-a wait raised {toString error}"
              pure false
          | _, .error error => do
              reportFailure "unpinned shared pool: the owner lane awaits both callers on worker 0"
                s!"the /caller-b wait raised {toString error}"
              pure false
        match firstOutcome, secondOutcome with
        | .ok firstResult, .ok secondResult => do
            let responded ← checkThat
              "unpinned shared pool: both non-carrier callers receive a response through sharedPooledPool"
              s!"the /caller-a caller observed {describeSharedResult firstResult}; the /caller-b caller observed {describeSharedResult secondResult}"
              (sharedSucceeded firstResult && sharedSucceeded secondResult)
            if !responded then do
              try peer.child.kill catch _ => pure ()
              pure false
            else do
              let joins ←
                match firstJoin, secondJoin with
                | .ok (), .ok () => checkTrue "unpinned shared pool: both caller threads end" true
                | _, _ => do
                    reportFailure "unpinned shared pool: both caller threads end"
                      s!"the first returned {describeSharedJoin firstJoin}; the second returned {describeSharedJoin secondJoin}"
                    pure false
              idleSince.set 2000
              let closed ←
                try
                  Http.Session.Pool.sweep pool
                  checkTrue "unpinned shared pool: the owner lane closes the reused carrier" true
                catch error => do
                  reportFailure "unpinned shared pool: the owner lane closes the reused carrier"
                    (toString error)
                  pure false
              let (report, malformed, exitCode) ← finishReportPeer peer
              let settled ← checkPeerReport "unpinned shared pool" report malformed exitCode
                #[1] #[(1, 1), (1, 2)]
              let bound ← checkSharedPathResults "unpinned shared pool caller"
                #["/caller-a", "/caller-b"] #[firstResult, secondResult] report
              pure (tids && laneOk && joins && closed && settled && bound)
        | _, _ => do
            reportFailure "unpinned shared pool: each caller resolves its typed result"
              "a caller's waiter returned no typed result"
            try peer.child.kill catch _ => pure ()
            pure false

/-- The unpinned pool route's absolute exchange deadline fails the buffered send as the engine's
typed deadline on the owner lane, with an answering exchange under the same deadline configuration
completing in the same run. -/
def checkUnpinnedDeadline (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool := do
  let ordinaryConfig : Config := { exchangeConfig none with clientKind := .ordinary }
  -- One harness clock for both halves: a carrier loop's wheel carries one clock identity for its
  -- lifetime. The control runs first so its clock reading is still the initial instant.
  let hc ← LeanIn.Runtime.HarnessClock.new
  let controlOk ← withPeer executable "normal" none fun peer => do
    let idleSince ← IO.mkRef (0 : Nat)
    let gate ← BoundGate.new
    let stop ← neverSetStop
    let controlsFactory : IO Controls :=
      gatedAbsoluteControls e hc gate stop (Std.Time.Millisecond.Offset.ofNat 2000) 1000000000
    let pool ← sharedPooledPool
      { maxIdlePerOrigin := 1, idleTtlMs := 1000, now := idleSince.get }
      ordinaryConfig e lp controlsFactory
    let outcome ← sharedSendOutcome pool (plainUrl peer.port)
    gate.finish
    checkSharedResponse "unpinned deadline control" fixedBody outcome
  let deadlineOk ← withPeer executable "hold" none fun peer => do
    let idleSince ← IO.mkRef (0 : Nat)
    let gate ← BoundGate.new
    let stop ← neverSetStop
    let controlsFactory : IO Controls :=
      gatedAbsoluteControls e hc gate stop (Std.Time.Millisecond.Offset.ofNat 2000) 1000000000
    let pool ← sharedPooledPool
      { maxIdlePerOrigin := 1, idleTtlMs := 1000, now := idleSince.get }
      ordinaryConfig e lp controlsFactory
    let orchestrator ← IO.asTask (orchestrateTlsBound peer gate hc)
      _root_.Task.Priority.dedicated
    let outcome ←
      try
        sharedSendOutcome pool (plainUrl peer.port)
      finally
        gate.finish
    peer.stop
    let orchestration ← IO.wait orchestrator
    let orchestrationOk ←
      match orchestration with
      | .ok () => pure true
      | .error error => do
          reportFailure "unpinned deadline: the clock orchestrator completes" (toString error)
          pure false
    match outcome with
    | .ok (.error error) => do
        let typed ← checkEq
          "unpinned deadline: the pool send fails as the engine's typed deadline"
          (.protocolFailed .deadlineExpired) error
        pure (typed && orchestrationOk)
    | .ok (.ok response) => do
        reportFailure "unpinned deadline: the pool send fails as the engine's typed deadline"
          s!"the pool send returned status {response.status.code}"
        pure false
    | .error error => do
        reportFailure "unpinned deadline: the pool send fails as the engine's typed deadline"
          s!"the call raised {toString error}"
        pure false
  pure (deadlineOk && controlOk)

/-- The unpinned pool route's caller stop fails the buffered send as the engine's typed
cancellation, distinct from a deadline, with a never-set stop control completing in the same run.
The controls factory wraps one shared `Join`/`Cancel` stop token into each per-exchange `Controls`,
and the check sets that token after the peer's `READY`. -/
def checkUnpinnedCancellation (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool := do
  let ordinaryConfig : Config := { exchangeConfig none with clientKind := .ordinary }
  -- One harness clock for both halves: a carrier loop's wheel carries one clock identity for its
  -- lifetime.
  let hc ← LeanIn.Runtime.HarnessClock.new
  let cancelledOk ← withPeer executable "stall" none fun peer => do
    let idleSince ← IO.mkRef (0 : Nat)
    let armed ← Armed.new
    let stopCell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
    let stopToken ← LeanIn.Task.Cancel.new
    let stop : LeanIn.Task.Task Unit := { cell := stopCell, token := stopToken }
    let controlsFactory : IO Controls :=
      harnessControls e hc armed stop (Std.Time.Millisecond.Offset.ofNat 5000)
    let pool ← sharedPooledPool
      { maxIdlePerOrigin := 1, idleTtlMs := 1000, now := idleSince.get }
      ordinaryConfig e lp controlsFactory
    let signal : IO Unit := do
      stopToken.set
      LeanIn.Task.Join.resolveFirst stopCell (LeanIn.Runtime.sharedPush e) ()
    let orchestrator ← IO.asTask (orchestrate peer armed signal)
      _root_.Task.Priority.dedicated
    let outcome ←
      try
        sharedSendOutcome pool (plainUrl peer.port)
      finally
        armed.finish
    peer.stop
    let orchestration ← IO.wait orchestrator
    let orchestrationOk ←
      match orchestration with
      | .ok () => pure true
      | .error error => do
          reportFailure "unpinned cancellation: the stop orchestrator completes" (toString error)
          pure false
    match outcome with
    | .ok (.error error) => do
        let typed ← checkEq
          "unpinned cancellation: the pool send fails as the engine's typed cancellation"
          (.protocolFailed .cancelled) error
        pure (typed && orchestrationOk)
    | .ok (.ok response) => do
        reportFailure "unpinned cancellation: the pool send fails as the engine's typed cancellation"
          s!"the pool send returned status {response.status.code}"
        pure false
    | .error error => do
        reportFailure "unpinned cancellation: the pool send fails as the engine's typed cancellation"
          s!"the call raised {toString error}"
        pure false
  let controlOk ← withPeer executable "normal" none fun peer => do
    let idleSince ← IO.mkRef (0 : Nat)
    let stop ← neverSetStop
    let controlsFactory : IO Controls :=
      harnessControlsOf e hc stop (some (Std.Time.Millisecond.Offset.ofNat 5000))
    let pool ← sharedPooledPool
      { maxIdlePerOrigin := 1, idleTtlMs := 1000, now := idleSince.get }
      ordinaryConfig e lp controlsFactory
    let outcome ← sharedSendOutcome pool (plainUrl peer.port)
    checkSharedResponse "unpinned cancellation control" fixedBody outcome
  pure (cancelledOk && controlOk)

/-- Run only the unpinned-route cases against the package-local loopback peer, so the focused
mode measures those cases and nothing else. The shared-pool case needs no registered second
worker, so one worker is enough for all four cases. -/
def runUnpinnedCases (executable : String) : IO UInt32 := do
  let result ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let mut ok := true
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
        checkUnpinnedCarrierKind lp e executable) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
        checkUnpinnedSharedPool lp e executable) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
        checkUnpinnedDeadline lp e executable) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
        checkUnpinnedCancellation lp e executable) && ok
      pure (if ok then 0 else 1)
    catch error => do
      IO.println s!"FAIL unpinned route: {error}"
      pure 1
  LeanIn.Runtime.Io.stop
  IO.println (if result == 0 then
    "PASS transport-leanin: the unpinned-route cases passed"
  else
    "FAIL transport-leanin: the unpinned-route cases failed")
  pure result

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

def runCases (executable certsDir : String) (strictPeer? : Option String) : IO UInt32 := do
  if !(← System.FilePath.pathExists executable) then do
    IO.println s!"FAIL peer: the loopback peer executable is missing at {executable}"
    IO.println
      s!"     build it with: cc -O2 -std=c11 -Wall -Wextra -o {executable} peer/peer.c -lssl -lcrypto"
    pure 1
  else do
    let strictReady ←
      match strictPeer? with
      | some path => do
          if ← System.FilePath.pathExists path then
            pure true
          else do
            IO.println s!"FAIL strict peer: the strict TLS peer executable is missing at {path}"
            pure false
      | none => do
          IO.println
            "NOTE mTLS: pass the strict TLS 1.3 peer executable as the third argument to run the client-identity cases"
          pure false
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let mut ok := true
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkOneShotClosingDefault lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkReusableSecondExchange lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTwoLiveConnections lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkCloseHeaderRefusesReuse lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkFixedLength lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTransportRecordExchange lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkStreamingUpload lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkShortBodySource lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkOverlongBodySource lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkChunked lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkCloseDelimitedRefusesReuse lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkForeignOriginRefused lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkBusyWhileActive lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkCompletionCloseFailure lp e) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkCloseNoteAfterRetry lp e) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkCloseDelimited lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkStreamClose lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkDeadline lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkDeadlineControl lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkCancellation lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkCancellationControl lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkAbsoluteDeadlineBody lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkSubMillisecondDeadlineBody lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkExpiredDeadlineRefusesConnect lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkExpiredDeadlineRefusesExchange lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkUnpinnedCarrierKind lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkUnpinnedSharedPool lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkUnpinnedDeadline lp e executable) && ok
    ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkUnpinnedCancellation lp e executable) && ok
    if ← credentialsPresent certsDir then do
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsVerified lp e executable certsDir) && ok
      ok := (← checkTlsPrefixDrainControl executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsPrefixResponseWhileSending lp e executable certsDir) && ok
      -- The same case again on an executor that has two carrier workers, so the response, body tail,
      -- and close results are measured with more than one worker in the executor rather than only
      -- with the single-worker executor the other cases share.
      let twoWorkerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
        checkTlsPrefixResponseWhileSending lp twoWorkerExecutor executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsAbsoluteDeadline lp e executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsClose lp e executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsTruncation lp e executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsTrustRefusal lp e executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsNameRefusal lp e executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsZeroChunk lp e executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkAlpnRefusal lp e executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkAlpnControl lp e executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkAlpnOrderH2First lp e executable certsDir) && ok
      ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkAlpnOrderH1First lp e executable certsDir) && ok
      let material? ←
        try
          pure (some (← generateIdentityMaterial certsDir))
        catch error => do
          IO.println s!"FAIL client identity material: {error}"
          pure (none : Option IdentityMaterial)
      match material? with
      | none => ok := false
      | some material => do
          match strictPeer? with
          | some path =>
              if strictReady then do
                ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkMtlsIdentity lp e path certsDir material) && ok
                ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkMtlsMissingIdentity lp e path certsDir) && ok
              else
                ok := false
          | none => pure ()
          ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsIncompleteIdentity lp e executable certsDir material) && ok
          ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsClientCertificateLoad lp e executable certsDir material) && ok
          ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsClientKeyLoad lp e executable certsDir material) && ok
          ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkTlsClientKeyCheck lp e executable certsDir material) && ok
    else
      ok := false
    LeanIn.Runtime.Io.stop
    IO.println (if ok then
      "PASS transport-leanin: all cases passed"
    else
      "FAIL transport-leanin: one or more cases failed")
    pure (if ok then 0 else 1)

/-! ## Bounded whole-response checks

The response source is an in-file listener on an ephemeral `127.0.0.1` port, because no package
peer mode emits a large or compressed body. Each case drives the public
`Http.Session.Pool.sendBounded` over `TransportLeanin.pooledPool` and asserts the exact typed
outcome. The core task priority and `Std.Async` names are qualified so the local `LeanIn.Task`
runtime is not mistaken for the core one. -/

/-- One deterministic local response source. The listener is bound before the case starts, so its
ephemeral port is known before the pool connects. -/
structure BoundedSource where
  port : Nat
  task : Task (Except IO.Error Unit)

/-- Bind, listen and serve `response` once to the first accepted connection, then shut the write
side down. A client that abandons the exchange after a bound refusal makes the send fail; the
fixture then ends quietly, because the case's assertion is the pool outcome. -/
def startBoundedSource (response : ByteArray) : IO BoundedSource := do
  let server ← Std.Async.TCP.Socket.Server.mk
  server.bind (Std.Net.SocketAddress.v4
    { addr := Std.Net.IPv4Addr.mk
        #v[(127 : UInt8), (0 : UInt8), (0 : UInt8), (1 : UInt8)]
      port := 0 })
  server.listen 8
  let bound ← server.getSockName
  let port ←
    match bound with
    | .v4 address => pure address.port.toNat
    | .v6 _ => throw (IO.userError "the bounded fixture listener bound a non-IPv4 address")
  let task ← IO.asTask (do
      try
        let client ← Std.Async.Async.block server.accept
        let _ ← Std.Async.Async.block (client.recv? 65536)
        Std.Async.Async.block (client.sendAll #[response])
        Std.Async.Async.block client.shutdown
      catch _ => pure ())
    _root_.Task.Priority.dedicated
  pure { port, task }

/-- Join the fixture only when it has finished: an exchange that failed before connecting leaves
the listener parked in `accept`, and the process must not wait on it. -/
def finishBoundedSource (source : BoundedSource) : IO Unit := do
  if ← IO.hasFinished source.task then
    match source.task.get with
    | .ok () => pure ()
    | .error _ => pure ()
  else
    pure ()

/-- One raw HTTP/1.1 response with a matching `Content-Length` and the fixture's extra fields. -/
def boundedResponseBytes (headers : Array (String × String))
    (body : ByteArray) : IO ByteArray := do
  let mut head := "HTTP/1.1 200 OK\r\nContent-Length: " ++ toString body.size ++ "\r\n"
  for (name, value) in headers do
    match Header.of? name value with
    | .error error =>
        throw (IO.userError s!"the bounded fixture header {name} is invalid: {reprStr error}")
    | .ok _ => head := head ++ name ++ ": " ++ value ++ "\r\n"
  pure ((head ++ "\r\n").toUTF8 ++ body)

/-- `count` copies of `byte`. -/
def boundedOctets (count : Nat) (byte : UInt8) : ByteArray :=
  ByteArray.mk (Array.replicate count byte)

def boundedRequest (port : Nat) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/bounded" } }

/-- A pool over the public leanin adapter operation with a fresh harness clock, and no idle
retention, so every case closes its own carrier. -/
def boundedPool (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO (Http.Session.Pool Connection Error) := do
  let config : Http.Session.Pool.Config Error :=
    { maxIdlePerOrigin := 0, now := pure 0 }
  pooledPool config {} e lp (unscriptedControls e)

/-- The exact typed body-too-large failure at `expected`. -/
def checkBoundedTypedError (label : String) (expected : Http.Wire.WireError)
    (outcome : Except (Http.Session.BoundedFailure Error) Response) : IO Bool :=
  match outcome with
  | .error (.error (.protocolFailed (.wire error))) =>
      checkEq label expected error
  | .error (.error error) => do
      reportFailure label
        s!"expected the wire failure {repr expected}, got the adapter failure {reprStr error}"
      pure false
  | .error .cannotEnforceBodyBound => do
      reportFailure label
        s!"expected the wire failure {repr expected}, got cannotEnforceBodyBound"
      pure false
  | .ok response => do
      reportFailure label
        s!"expected the wire failure {repr expected}, got a response with {response.body.size} body octets"
      pure false

/-- The exact accepted response with `expectedBody`. -/
def checkBoundedAccepted (label : String) (expectedBody : ByteArray)
    (outcome : Except (Http.Session.BoundedFailure Error) Response) : IO Bool :=
  match outcome with
  | .ok response => do
      let sizeOk ← checkEq (label ++ ": body size") expectedBody.size response.body.size
      let bytesOk ← checkEqBytes (label ++ ": body bytes") expectedBody response.body
      pure (sizeOk && bytesOk)
  | .error (.error error) => do
      reportFailure label s!"expected the response, got the adapter failure {reprStr error}"
      pure false
  | .error .cannotEnforceBodyBound => do
      reportFailure label "expected the response, got cannotEnforceBodyBound"
      pure false

/-- A valid gzip member whose optional comment field is over 1 MiB and whose single fixed-Huffman
block still expands to 64 `A` octets. Only `FCOMMENT` is set, so a decoder that bounds the plain
output accepts the member while a bound on the encoded bytes refuses it. -/
def boundedGzipCommentBody : ByteArray :=
  let header := ByteArray.mk
    #[0x1F, 0x8B, 0x08, 0x10, 0x00, 0x00, 0x00, 0x00, 0x02, 0x03]
  let comment := ByteArray.mk
    ((Array.replicate 1048600 (0x41 : UInt8)).push (0x00 : UInt8))
  let deflateAndTrailer := ByteArray.mk
    #[0x73, 0x74, 0xA4, 0x0C, 0x00, 0x00,
      0x3C, 0x62, 0x4C, 0x41, 0x40, 0x00, 0x00, 0x00]
  header ++ comment ++ deflateAndTrailer

/-- The compressed fixture's own controls: its encoded size is over the shared default and its
opt-in decode is exactly the 64-octet plain body. -/
def checkBoundedGzipFixture (label : String) (encoded : ByteArray) : IO Bool := do
  let sizeOk ← checkTrue
    (label ++ ": the gzip fixture's encoded size exceeds the shared default")
    (encoded.size > Http.Wire.defaultMaxBodyBytes)
  match Header.of? "Content-Encoding" "gzip" with
  | .error error => do
      reportFailure (label ++ ": the gzip fixture decodes to exactly 64 A octets")
        s!"the Content-Encoding fixture was refused: {reprStr error}"
      pure false
  | .ok header =>
      match Http.Wire.decodeContentEncoding { maxDecodedBodyBytes := 64 } #[header] encoded with
      | .ok plain => do
          let decodeOk ← checkEqBytes
            (label ++ ": the gzip fixture decodes to exactly 64 A octets")
            (boundedOctets 64 0x41) plain
          pure (sizeOk && decodeOk)
      | .error error => do
          reportFailure (label ++ ": the gzip fixture decodes to exactly 64 A octets")
            s!"the decode reported {reprStr error}"
          pure false

/-- S2: an omitted limit selects the shared default, and the compressed fixture's assembled body
is over it, so the exact typed failure carries that default. -/
def checkBoundedCompressedDefault (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let encoded := boundedGzipCommentBody
  let fixtureOk ← checkBoundedGzipFixture "S2" encoded
  let response ← boundedResponseBytes #[("Content-Encoding", "gzip")] encoded
  let source ← startBoundedSource response
  let pool ← boundedPool lp e
  let outcome ← Http.Session.Pool.sendBounded pool (boundedRequest source.port)
  let resultOk ← checkBoundedTypedError
    "S2: the bounded call reports bodyTooLarge at the shared default"
    (.bodyTooLarge Http.Wire.defaultMaxBodyBytes) outcome
  finishBoundedSource source
  pure (fixtureOk && resultOk)

/-- S4: an omitted limit applies the shared default to an identity body of exactly one octet more
than that default, with a matching `Content-Length`. -/
def checkBoundedIdentityDefault (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let body := boundedOctets (Http.Wire.defaultMaxBodyBytes + 1) 0x42
  let fixtureOk ← checkTrue
    "S4: the identity fixture is exactly one octet over the shared default"
    (body.size == Http.Wire.defaultMaxBodyBytes + 1)
  let response ← boundedResponseBytes #[] body
  let source ← startBoundedSource response
  let pool ← boundedPool lp e
  let outcome ← Http.Session.Pool.sendBounded pool (boundedRequest source.port)
  let resultOk ← checkBoundedTypedError
    "S4: the bounded call reports bodyTooLarge at the shared default"
    (.bodyTooLarge Http.Wire.defaultMaxBodyBytes) outcome
  finishBoundedSource source
  pure (fixtureOk && resultOk)

/-- S6: an explicit limit above the shared default admits a body that is above the default and at
or below that selected limit, returned byte for byte. -/
def checkBoundedRaisedLimit (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let selectedLimit := Http.Wire.defaultMaxBodyBytes + 1024
  let body := boundedOctets (Http.Wire.defaultMaxBodyBytes + 512) 0x43
  let fixtureOk ← checkTrue
    "S6: the fixture body is above the shared default and within the selected limit"
    (Http.Wire.defaultMaxBodyBytes < body.size && body.size <= selectedLimit)
  let response ← boundedResponseBytes #[] body
  let source ← startBoundedSource response
  let pool ← boundedPool lp e
  let outcome ← Http.Session.Pool.sendBounded pool (boundedRequest source.port) selectedLimit
  let resultOk ← checkBoundedAccepted
    "S6: the bounded call returns the exact fixture body" body outcome
  finishBoundedSource source
  pure (fixtureOk && resultOk)

/-- S8: an explicit limit below the shared default refuses a body that exceeds the selected limit
while staying below the default, and the carried bound is the selected one. -/
def checkBoundedLoweredLimit (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let selectedLimit := 512
  let body := boundedOctets (selectedLimit + 1) 0x44
  let fixtureOk ← checkTrue
    "S8: the fixture body exceeds the selected limit and stays below the shared default"
    (body.size > selectedLimit && body.size < Http.Wire.defaultMaxBodyBytes)
  let response ← boundedResponseBytes #[] body
  let source ← startBoundedSource response
  let pool ← boundedPool lp e
  let outcome ← Http.Session.Pool.sendBounded pool (boundedRequest source.port) selectedLimit
  let resultOk ← checkBoundedTypedError
    "S8: the bounded call reports bodyTooLarge at the selected limit"
    (.bodyTooLarge selectedLimit) outcome
  finishBoundedSource source
  pure (fixtureOk && resultOk)

/-- Run only the bounded whole-response cases, so the focused route needs no peer or certificates. -/
def runBoundedBody : IO UInt32 := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let mut ok := true
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkBoundedCompressedDefault lp e) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkBoundedIdentityDefault lp e) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkBoundedRaisedLimit lp e) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => checkBoundedLoweredLimit lp e) && ok
  LeanIn.Runtime.Io.stop
  IO.println (if ok then
    "PASS transport-leanin: all bounded-body cases passed"
  else
    "FAIL transport-leanin: one or more bounded-body cases failed")
  pure (if ok then 0 else 1)

def runArtifacts (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  let certsDir? ←
    match args with
    | _ :: dir :: _ => pure (some dir)
    | _ => IO.getEnv "TRANSPORT_LEANIN_CERTIFICATES"
  let strictPeer? : Option String ←
    match args with
    | _ :: _ :: third :: _ => pure (some third)
    | _ => pure none
  match executable?, certsDir? with
  | some executable, some certsDir => runCases executable certsDir strictPeer?
  | _, _ => do
    IO.println
      "FAIL artifacts: pass the temp peer executable and certificate directory as the first two arguments"
    IO.println
      "     copy peer/fixtures/{ca.crt,server.crt,server.key,untrusted.crt} into a temp directory and compile peer/peer.c into it"
    pure 1

def run (args : List String) : IO UInt32 := do
  match args with
  | ["--bounded-body"] => runBoundedBody
  | ["--run-fresh-closed", executable] => runFreshClosed executable
  | ["--run-fresh-closed"] => do
    IO.println
      "FAIL released write: pass the loopback peer executable after --run-fresh-closed"
    pure 1
  | ["--run-foreign-close", executable] => runForeignClose executable
  | ["--run-foreign-close"] => do
    IO.println
      "FAIL owner close: pass the loopback peer executable after --run-foreign-close"
    pure 1
  | ["--run-shared-pool", executable] => runSharedPool executable
  | ["--run-shared-pool"] => do
    IO.println
      "FAIL shared pool: pass the loopback peer executable after --run-shared-pool"
    pure 1
  | ["--run-unpinned", executable] => runUnpinnedCases executable
  | ["--run-unpinned"] => do
    IO.println
      "FAIL unpinned route: pass the loopback peer executable after --run-unpinned"
    pure 1
  | _ => runArtifacts args

end TransportLeaninCheck

def main (args : List String) : IO UInt32 := TransportLeaninCheck.run args

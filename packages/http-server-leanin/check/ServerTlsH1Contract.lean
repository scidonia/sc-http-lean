/-
  HTTP/1.1 over the public server TLS route: exchange, keep-alive, streaming, clean close versus
  truncation, write-half semantics at the public boundary, ALPN policy and pre-bind refusals,
  handshake deadline and cancellation, optional fail-closed client-certificate verification,
  per-connection failure containment, shared-context concurrency and repeated connections with
  explicit free, plus a cleartext raw-route control.

  Actor: a package consumer that owns an executor and handler context and calls the public
  `HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreaming` route with a `ServerTlsContext` and
  required `onTlsFailure`, together with an independent OpenSSL client peer process (built from
  `check/contracts/server-tls-peer.c`) and a check-owned raw loopback socket.

  Boundary: the public TLS H1 route (its pre-bind `Except` result and `announce` callback), the
  parsed HTTP/1.1 response bytes carried in TLS plaintext as reported by the peer, the peer's
  negotiated ALPN, alert and close reports, and the `onTlsFailure` register. Loopback
  `127.0.0.1` ephemeral port only; no private internal adapter call.

  Certificates and keys are generated at run time with the local `openssl` CLI under
  `${TMPDIR}/n238-server-tls-h1-<pid>` (or `/tmp` when `TMPDIR` is unset) and removed on exit,
  including on failure. The peer
  executable path is passed with `--peer <path>`.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-server-tls-h1-contract && bash check/contracts/server-tls-h1-contract.sh'
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.Tls
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Async.TCP
import Std.Sync.Mutex
import Tls

open Http
open Http.Server
open HttpServerLeanin

namespace ServerTlsH1Contract

/-! ## Reporting -/

structure Reporter where
  passed : IO.Ref Nat
  failed : IO.Ref Nat

def Reporter.make : IO Reporter := do
  pure { passed := ← IO.mkRef 0, failed := ← IO.mkRef 0 }

def Reporter.pass (reporter : Reporter) (label : String) : IO Unit := do
  IO.println s!"PASS {label}"
  reporter.passed.modify (· + 1)

def Reporter.fail (reporter : Reporter) (label detail : String) : IO Unit := do
  IO.println s!"FAIL {label}: {detail}"
  reporter.failed.modify (· + 1)

def merge (current next : Except String Unit) : Except String Unit :=
  match current with
  | .error detail => .error detail
  | .ok () => next

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      s!"<{bytes.size} octets: "
        ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-! ## Fixed handler responses -/

def alphaBodyBytes : ByteArray := "alpha-body-0123456789".toUTF8
def betaBodyBytes : ByteArray := "beta-body-abcdef".toUTF8

def alphaResponse : Http.Server.Response :=
  { status := { code := 200 }, body := some (Http.BodySource.ofBytes alphaBodyBytes) }

def betaResponse : Http.Server.Response :=
  { status := { code := 200 }, body := some (Http.BodySource.ofBytes betaBodyBytes) }

def chunkPieces : List ByteArray :=
  ["chunk-one-".toUTF8, "chunk-two-0123456789".toUTF8]

def chunkedBodyBytes : ByteArray :=
  chunkPieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty

def chunkedSource : BodySource :=
  { length := none
    openReader := do
      let remaining ← IO.mkRef chunkPieces
      pure { next := do
        match ← remaining.get with
        | [] => pure .end
        | piece :: rest =>
            remaining.set rest
            pure (.piece piece) } }

def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

def contractHandler (targets : Std.Mutex (Array String)) :
    HttpServerLeanin.PinnedStreamingHandler Unit :=
  fun _context request => do
    let target := request.head.target
    let _ ← pinnedIO (targets.atomically do
      let current ← (get : Std.AtomicT (Array String) IO (Array String))
      set (current.push target))
    if target == "/s2/alpha" then
      pure alphaResponse
    else if target == "/s2/beta" then
      pure betaResponse
    else if target == "/s2/chunked" then
      pure { status := { code := 200 }, body := some chunkedSource }
    else
      pure { status := { code := 404 }, body := none }

/-! ## Failure register -/

def recordFailure (log : Std.Mutex (Array ServerTlsFailure))
    (failure : ServerTlsFailure) : IO Unit :=
  log.atomically do
    let current ← (get : Std.AtomicT (Array ServerTlsFailure) IO (Array ServerTlsFailure))
    set (current.push failure)

def failureSnapshot (log : Std.Mutex (Array ServerTlsFailure)) :
    IO (Array ServerTlsFailure) :=
  log.atomically do
    pure (← (get : Std.AtomicT (Array ServerTlsFailure) IO (Array ServerTlsFailure)))

def targetsSnapshot (targets : Std.Mutex (Array String)) : IO (Array String) :=
  targets.atomically do
    pure (← (get : Std.AtomicT (Array String) IO (Array String)))

def expectFailures (log : Std.Mutex (Array ServerTlsFailure))
    (expected : Array ServerTlsFailure) : IO (Except String Unit) := do
  let actual ← failureSnapshot log
  let same :=
    actual.size == expected.size
      && (actual.toList.zip expected.toList).all (fun pair => pair.1 == pair.2)
  if same then
    pure (.ok ())
  else
    pure (.error s!"expected onTlsFailure entries {repr expected}, got {repr actual}")

def expectFailuresWhere (log : Std.Mutex (Array ServerTlsFailure))
    (expectedCount : Nat) (predicate : ServerTlsFailure → Bool) :
    IO (Except String Unit) := do
  let actual ← failureSnapshot log
  if actual.size == expectedCount && actual.all predicate then
    pure (.ok ())
  else
    pure (.error
      s!"expected {expectedCount} onTlsFailure entr(y/ies) matching the relation, got {repr actual}")

def isTruncatedRead : ServerTlsFailure → Bool
  | .read (.refused .truncated _) => true
  | _ => false

/-! ## TLS configuration -/

def tlsConfig (dir : String) (alpn : Array String := #["http/1.1"])
    (policy : Tls.Server.AlpnPolicy := .require)
    (mtls : Bool := false)
    (deadline? : Option Std.Time.Millisecond.Offset := none) : ServerTlsConfig :=
  { serverCertFile := dir ++ "/server.crt"
    serverKeyFile := dir ++ "/server.key"
    caFile := if mtls then some (dir ++ "/client-ca.crt") else none
    requireClientCert := mtls
    alpn := alpn
    alpnPolicy := policy
    handshakeDeadline? := deadline? }

def tryFree (ctx : ServerTlsContext) : IO (Option String) := do
  try
    ServerTlsContext.free ctx
    pure none
  catch error =>
    pure (some s!"{error}")

def freeQuietly (ctx : ServerTlsContext) : IO Unit := do
  try ServerTlsContext.free ctx catch _ => pure ()

def newContext (label : String) (cfg : ServerTlsConfig) :
    IO (Except String ServerTlsContext) := do
  match ← ServerTlsContext.new cfg with
  | .error error =>
      pure (.error s!"{label}: ServerTlsContext.new refused with {repr error}")
  | .ok ctx => pure (.ok ctx)

/-! ## Route harness -/

structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit :=
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit :=
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none => return .error (.userError "announcement woke without a state"))

def portOf (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

structure RouteSetup where
  executor : LeanIn.Runtime.Executor 256
  task : Task (Except IO.Error (Except String Unit))
  address : Std.Net.SocketAddress

def startRoute (executor : LeanIn.Runtime.Executor 256) (announce : Announce)
    (p : Nat) (ctx : ServerTlsContext)
    (onFailure : ServerTlsFailure → IO Unit)
    (handler : HttpServerLeanin.PinnedStreamingHandler Unit)
    (count? : Option Nat) (readControls : ReadControls) :
    IO (Task (Except IO.Error (Except String Unit))) := do
  let task : Task (Except IO.Error (Except String Unit)) ← IO.asTask (do
      try
        match ← HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreaming executor () p
            (LeanIn.Runtime.loopback 0) ctx onFailure handler
            (count? := count?)
            (announce := fun address _ => Announce.publish announce address)
            (readControls := readControls) with
        | .error tlsError =>
            pure (.error s!"the route returned TLS error {repr tlsError}")
        | .ok (_carriers, inner) =>
            match inner with
            | .ok () => pure (.ok ())
            | .error error =>
                pure (.error s!"the route inner result failed: {error}")
      catch error =>
        Announce.fail announce error
        pure (.error s!"the route threw: {error}")) _root_.Task.Priority.dedicated
  let _ ← IO.asTask (do
      match ← IO.wait task with
      | .ok (.ok ()) =>
          Announce.fail announce
            (IO.userError "the route finished without publishing its bound address")
      | .ok (.error detail) => Announce.fail announce (IO.userError detail)
      | .error error => Announce.fail announce error) _root_.Task.Priority.dedicated
  pure task

def launchRoute (p : Nat) (ctx : ServerTlsContext)
    (onFailure : ServerTlsFailure → IO Unit)
    (handler : HttpServerLeanin.PinnedStreamingHandler Unit)
    (count? : Option Nat) (readControls : ReadControls := {}) :
    IO RouteSetup := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  let announce ← Announce.new
  let task ← startRoute executor announce p ctx onFailure handler count? readControls
  match ← Announce.wait announce with
  | .ok address =>
      pure { executor := executor, task := task, address := address }
  | .error error =>
      try executor.stop catch _ => pure ()
      let _ ← IO.wait task
      LeanIn.Runtime.Io.stop
      throw error

def RouteSetup.finish (setup : RouteSetup) : IO (Except String Unit) := do
  let outcome ← IO.wait setup.task
  try setup.executor.stop catch _ => pure ()
  LeanIn.Runtime.Io.stop
  match outcome with
  | .ok result => pure result
  | .error error => pure (.error s!"the route task failed: {error}")

/-! ## Independent peer process -/

structure PeerOutcome where
  exitCode : UInt32
  report : List (String × String)
  stderr : String

def parseReport (stdout : String) : List (String × String) :=
  (stdout.splitOn "\n").filterMap fun rawLine =>
    let line := rawLine.trimAscii.toString
    if line.isEmpty then
      none
    else
      match line.splitOn "=" with
      | [] => none
      | key :: rest => some (key, String.intercalate "=" rest)

def reportGet (report : List (String × String)) (key : String) : Option String :=
  match report.find? (fun entry => entry.1 == key) with
  | some entry => some entry.2
  | none => none

def invokePeer (peerPath : String) (args : Array String) : IO PeerOutcome := do
  try
    let output ← IO.Process.output { cmd := peerPath, args := args }
    pure { exitCode := output.exitCode,
           report := parseReport output.stdout,
           stderr := output.stderr }
  catch error =>
    pure { exitCode := 2, report := [], stderr := s!"peer invocation failed: {error}" }

def spawnPeer (peerPath : String) (args : Array String) :
    IO (Task (Except IO.Error PeerOutcome)) :=
  IO.asTask (invokePeer peerPath args) _root_.Task.Priority.dedicated

def waitPeer (task : Task (Except IO.Error PeerOutcome)) : IO PeerOutcome := do
  match ← IO.wait task with
  | .ok peer => pure peer
  | .error error => pure { exitCode := 2, report := [], stderr := s!"peer task failed: {error}" }

def peerArgs (port : Nat) (dir : String) (mode : String) (extra : Array String)
    (requestHex? : Option String := none) (request2Hex? : Option String := none) :
    Array String :=
  let base := #["--connect", s!"127.0.0.1:{port}", "--ca", dir ++ "/server-ca.crt",
                "--host", "localhost", "--mode", mode]
  let requestArgs :=
    match requestHex? with
    | some hex => #["--request-hex", hex]
    | none => #[]
  let request2Args :=
    match request2Hex? with
    | some hex => #["--request2-hex", hex]
    | none => #[]
  base ++ extra ++ requestArgs ++ request2Args

def peerCheck (peer : PeerOutcome) (expectations : Array (String × String)) :
    Except String Unit := do
  if peer.exitCode != 0 then
    throw s!"peer exited {peer.exitCode}; stderr={reprStr peer.stderr}"
  for expectation in expectations do
    match reportGet peer.report expectation.1 with
    | none =>
        throw s!"peer report missing {expectation.1}; report={reprStr peer.report}"
    | some actual =>
        if actual != expectation.2 then
          throw s!"peer {expectation.1}: expected {reprStr expectation.2}, got {reprStr actual}"

/-! ## Hex and parsed response relation -/

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

def bytesToHex (bytes : ByteArray) : String :=
  String.mk (bytes.toList.flatMap fun byte =>
    let n := byte.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def hexNibble (c : Char) : Option Nat :=
  let n := c.toNat
  if n >= 48 && n <= 57 then some (n - 48)
  else if n >= 97 && n <= 102 then some (n - 87)
  else if n >= 65 && n <= 70 then some (n - 55)
  else none

def decodeHexAux : List Char → ByteArray → Except String ByteArray
  | [], acc => .ok acc
  | first :: second :: rest, acc =>
      match hexNibble first, hexNibble second with
      | some hi, some lo =>
          decodeHexAux rest (acc.push (UInt8.ofNat (hi * 16 + lo)))
      | _, _ => .error "invalid hex digit"
  | [_], _ => .error "odd-length hex string"

def decodeHex (text : String) : Except String ByteArray :=
  decodeHexAux text.toList ByteArray.empty

structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray

def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the response does not parse: {repr error}"
  | .needMore _ => throw s!"the response is incomplete ({wire.size} bytes arrived)"
  | .terminal _ => throw s!"the response ended before a status line ({wire.size} bytes arrived)"
  | .data body next =>
    match next.head? with
    | none => throw "the response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ =>
          pure { version := head.version, statusCode := head.status.code,
                 headers := head.headers, body }
      | .error error => throw s!"the response body does not complete: {repr error}"
      | _ => throw "the response body did not reach its terminal state"

def parsePeerHex (peer : PeerOutcome) (key : String) :
    Except String ParsedResponse := do
  let hex ←
    match reportGet peer.report key with
    | some value => pure value
    | none => throw s!"peer report missing {key}; report={reprStr peer.report}"
  let wire ←
    match decodeHex hex with
    | .ok bytes => pure bytes
    | .error detail => throw s!"{key} is not valid hex: {detail}"
  parseWireResponse wire

def checkParsedBody (label : String) (parsed : ParsedResponse)
    (expectedStatus : Nat) (expectedBody : ByteArray) : Except String Unit := do
  if parsed.statusCode != expectedStatus then
    throw s!"{label} status: expected {expectedStatus}, got {parsed.statusCode}"
  if parsed.body != expectedBody then
    throw s!"{label} body: expected {describeBytes expectedBody}, got {describeBytes parsed.body}"

def expectResponse (peer : PeerOutcome) (key : String)
    (expectedResponse : Http.Server.Response) (expectedBody : ByteArray) :
    Except String Unit := do
  let parsed ← parsePeerHex peer key
  checkParsedBody key parsed expectedResponse.status.code expectedBody

def expectChunkedResponse (peer : PeerOutcome) (key : String) : Except String Unit := do
  let parsed ← parsePeerHex peer key
  if parsed.statusCode != 200 then
    throw s!"{key} status: expected 200, got {parsed.statusCode}"
  let encodings := parsed.headers.filter fun header =>
    header.name.toLower == "transfer-encoding"
  let encodingOk :=
    match encodings.toList with
    | [header] => header.value == "chunked"
    | _ => false
  if !encodingOk then
    let values := encodings.toList.map fun header => header.value
    throw s!"{key} Transfer-Encoding fields: expected one `chunked`, got {repr values}"
  if parsed.body != chunkedBodyBytes then
    throw s!"{key} body: expected {describeBytes chunkedBodyBytes}, got {describeBytes parsed.body}"

def expectTargets (actual : Array String) (expected : List String) : Except String Unit :=
  if actual.toList == expected then
    .ok ()
  else
    .error s!"handler targets: expected {repr expected}, got {repr actual.toList}"

def closeRequestHex (target : String) : String :=
  bytesToHex s!"GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".toUTF8

def keepAliveRequestHex (target : String) : String :=
  bytesToHex s!"GET {target} HTTP/1.1\r\nHost: localhost\r\n\r\n".toUTF8

/-! ## Raw loopback socket -/

structure RawClient where
  sock : Std.Async.TCP.Socket.Client

def RawClient.connect (address : Std.Net.SocketAddress) : IO RawClient := do
  let sock ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect sock address)
  pure { sock := sock }

def RawClient.send (client : RawClient) (bytes : ByteArray) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client.sock bytes)

def RawClient.recv? (client : RawClient) : IO (Option ByteArray) :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client.sock 65536)

def RawClient.close (client : RawClient) : IO Unit := do
  try
    Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client.sock)
  catch _ =>
    pure ()

def readRawToClose (client : RawClient) : IO ByteArray := do
  let mut received := ByteArray.empty
  let mut reading := true
  while reading do
    match ← client.recv? with
    | none => reading := false
    | some bytes => received := received ++ bytes
  pure received

/-! ## Certificate and key fixtures -/

def runOpenSsl (label : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := "openssl", args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii.toString}")

def generateFixtures (dir : String) : IO Unit := do
  let serverCaCert := dir ++ "/server-ca.crt"
  let serverCaKey := dir ++ "/server-ca.key"
  let serverCert := dir ++ "/server.crt"
  let serverKey := dir ++ "/server.key"
  let clientCaCert := dir ++ "/client-ca.crt"
  let clientCaKey := dir ++ "/client-ca.key"
  let clientExt := dir ++ "/client.ext"
  let serverExt := dir ++ "/server.ext"
  runOpenSsl "server CA" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverCaKey, "-out", serverCaCert, "-days", "2",
    "-subj", "/CN=server-tls-h1 contract server CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  IO.FS.writeFile serverExt
    ("basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=serverAuth\n"
      ++ "subjectAltName=DNS:localhost\n")
  runOpenSsl "server key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey, "-out", dir ++ "/server.csr", "-subj", "/CN=localhost"]
  runOpenSsl "server certificate signing" #[
    "x509", "-req", "-in", dir ++ "/server.csr", "-CA", serverCaCert, "-CAkey", serverCaKey,
    "-CAcreateserial", "-out", serverCert, "-days", "2", "-sha256", "-extfile", serverExt]
  runOpenSsl "client CA" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", clientCaKey, "-out", clientCaCert, "-days", "2",
    "-subj", "/CN=server-tls-h1 contract client CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  IO.FS.writeFile clientExt
    ("basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=clientAuth\n")
  runOpenSsl "trusted client key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", dir ++ "/client.key", "-out", dir ++ "/client.csr",
    "-subj", "/CN=client/O=Trusted"]
  runOpenSsl "trusted client certificate signing" #[
    "x509", "-req", "-in", dir ++ "/client.csr", "-CA", clientCaCert, "-CAkey", clientCaKey,
    "-CAcreateserial", "-out", dir ++ "/client.crt", "-days", "2", "-sha256",
    "-extfile", clientExt]
  runOpenSsl "untrusted CA" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", dir ++ "/untrusted-ca.key", "-out", dir ++ "/untrusted-ca.crt", "-days", "2",
    "-subj", "/CN=server-tls-h1 contract untrusted CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  runOpenSsl "untrusted client key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", dir ++ "/untrusted-client.key", "-out", dir ++ "/untrusted-client.csr",
    "-subj", "/CN=client/O=Untrusted"]
  runOpenSsl "untrusted client certificate signing" #[
    "x509", "-req", "-in", dir ++ "/untrusted-client.csr",
    "-CA", dir ++ "/untrusted-ca.crt", "-CAkey", dir ++ "/untrusted-ca.key",
    "-CAcreateserial", "-out", dir ++ "/untrusted-client.crt", "-days", "2", "-sha256",
    "-extfile", clientExt]
  runOpenSsl "expired client key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", dir ++ "/expired.key", "-out", dir ++ "/expired.csr",
    "-subj", "/CN=client/O=Expired"]
  runOpenSsl "expired client certificate signing" #[
    "x509", "-req", "-in", dir ++ "/expired.csr", "-CA", clientCaCert, "-CAkey", clientCaKey,
    "-CAcreateserial", "-out", dir ++ "/expired.crt",
    "-not_before", "20200101000000Z", "-not_after", "20200102000000Z",
    "-sha256", "-extfile", clientExt]
  runOpenSsl "tampered certificate DER conversion" #[
    "x509", "-in", dir ++ "/client.crt", "-outform", "DER",
    "-out", dir ++ "/client-tampered.der"]
  let derPath := dir ++ "/client-tampered.der"
  let der ← IO.FS.readBinFile (derPath : System.FilePath)
  if der.size == 0 then
    throw (IO.userError "tampered certificate DER is empty")
  let last := der.get! (der.size - 1)
  let flipped := last ^^^ (1 : UInt8)
  let modified := (der.extract 0 (der.size - 1)).push flipped
  IO.FS.writeBinFile (derPath : System.FilePath) modified
  runOpenSsl "tampered certificate PEM conversion" #[
    "x509", "-inform", "DER", "-in", derPath,
    "-out", dir ++ "/client-tampered.crt"]

/-! ## Scenario rows -/

def rowH1TlsExchange (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h1-tls-exchange" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"] (some (closeRequestHex "/s2/alpha")))
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "1"), ("server_verify_ok", "1"),
        ("selected_alpn", "http/1.1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peer "received_hex" alphaResponse alphaBodyBytes)
      freeQuietly ctx
      pure result

def rowH1TlsKeepAlive (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h1-tls-keepalive-two-requests" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "keepalive" #["--alpn", "http/1.1"]
          (some (keepAliveRequestHex "/s2/alpha")) (some (closeRequestHex "/s2/beta")))
      let outcome ← setup.finish
      let actualTargets ← targetsSnapshot targets
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "1"), ("selected_alpn", "http/1.1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peer "response1_hex" alphaResponse alphaBodyBytes)
      result := merge result (expectResponse peer "response2_hex" betaResponse betaBodyBytes)
      result := merge result (expectTargets actualTargets ["/s2/alpha", "/s2/beta"])
      freeQuietly ctx
      pure result

def rowH1TlsStreaming (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h1-tls-streaming-chunked" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"] (some (closeRequestHex "/s2/chunked")))
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectChunkedResponse peer "received_hex")
      freeQuietly ctx
      pure result

def rowH1TlsCleanClose (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h1-tls-clean-close-notify" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "clean-close" #["--alpn", "http/1.1"]
          (some (keepAliveRequestHex "/s2/alpha")))
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "1"), ("peer_sent_shutdown", "1"),
        ("received_shutdown", "1"), ("received_len", "0")])
      result := merge result (expectResponse peer "response1_hex" alphaResponse alphaBodyBytes)
      freeQuietly ctx
      pure result

def rowH1TlsTruncation (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h1-tls-abrupt-truncation" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 2 ctx (recordFailure failures) (contractHandler targets) (some 2)
      let port := portOf setup.address
      let taskA ← spawnPeer peerPath
        (peerArgs port dir "truncate" #["--alpn", "http/1.1"]
          (some (keepAliveRequestHex "/s2/alpha")))
      let taskB ← spawnPeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"] (some (closeRequestHex "/s2/beta")))
      let peerA ← waitPeer taskA
      let peerB ← waitPeer taskB
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailuresWhere failures 1 isTruncatedRead)
      result := merge result (peerCheck peerA #[
        ("handshake_ok", "1"), ("sent_shutdown", "0"), ("abrupt_closed", "1")])
      result := merge result (expectResponse peerA "response1_hex" alphaResponse alphaBodyBytes)
      result := merge result (peerCheck peerB #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peerB "received_hex" betaResponse betaBodyBytes)
      freeQuietly ctx
      pure result

def rowH1TlsWriteAfterPeerClose (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h1-tls-write-after-peer-close-notify" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "peer-close-before-response" #["--alpn", "http/1.1"]
          (some (closeRequestHex "/s2/alpha")))
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "1"), ("peer_sent_shutdown", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peer "response_hex" alphaResponse alphaBodyBytes)
      freeQuietly ctx
      pure result

def rowAlpnHttp11Selection (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "alpn-http11-server-selection" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "spdy/3,http/1.1"]
          (some (closeRequestHex "/s2/alpha")))
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "1"), ("selected_alpn", "http/1.1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peer "received_hex" alphaResponse alphaBodyBytes)
      freeQuietly ctx
      pure result

def rowAlpnAbsentRequireRefused (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "alpn-absent-require-refused" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "handshake" #["--no-alpn"])
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures
        #[.handshake (.noCommonAlpn (some 120))])
      result := merge result (peerCheck peer #[("handshake_ok", "0"), ("alert_in", "120")])
      freeQuietly ctx
      pure result

def rowAlpnNoOverlapRefused (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "alpn-no-overlap-refused" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "handshake" #["--alpn", "spdy/3"])
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures
        #[.handshake (.noCommonAlpn (some 120))])
      result := merge result (peerCheck peer #[("handshake_ok", "0"), ("alert_in", "120")])
      freeQuietly ctx
      pure result

def rowAlpnAbsentAllowNone (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "alpn-absent-allow-none-h1"
      (tlsConfig dir (#[]) (.allowNone)) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "exchange" #["--no-alpn"] (some (closeRequestHex "/s2/alpha")))
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "1"), ("selected_alpn", ""), ("received_shutdown", "1")])
      result := merge result (expectResponse peer "received_hex" alphaResponse alphaBodyBytes)
      freeQuietly ctx
      pure result

def rowTls12OnlyRefused (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "tls12-only-peer-refused" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "handshake"
          #["--alpn", "http/1.1", "--min-version", "tls1.2", "--max-version", "tls1.2"])
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures
        #[.handshake (.refused .protocolVersion (some 70))])
      result := merge result (peerCheck peer #[("handshake_ok", "0"), ("alert_in", "70")])
      freeQuietly ctx
      pure result

def prebindRefusalRow (label : String) (cfg : ServerTlsConfig) :
    IO (Except String Unit) := do
  match ← newContext label cfg with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let announceCount ← IO.mkRef (0 : Nat)
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let result ← HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreaming executor () 1
        (LeanIn.Runtime.loopback 0) ctx (recordFailure failures) (contractHandler targets)
        (count? := some 1) (announce := fun _ _ => announceCount.modify (· + 1))
      let announcements ← announceCount.get
      let releasedBefore ← ServerTlsContext.isReleased ctx
      let freeError ← tryFree ctx
      let failureEntries ← failureSnapshot failures
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let refusedOk :=
        match result with
        | .error error => error == Tls.Server.Error.refused Tls.Error.setup none
        | .ok _ => false
      let refusalDetail :=
        match result with
        | .error error => s!"got TLS error {repr error}"
        | .ok _ => "route returned .ok"
      let mut outcome : Except String Unit :=
        if refusedOk then .ok () else .error s!"expected pre-bind refusal, {refusalDetail}"
      outcome := merge outcome
        (if announcements == 0 then .ok () else .error s!"announce called {announcements} time(s)")
      outcome := merge outcome
        (if releasedBefore == false then .ok () else .error "context was released before route")
      outcome := merge outcome
        (match freeError with
         | none => .ok ()
         | some detail => .error s!"free threw {detail}")
      outcome := merge outcome
        (if failureEntries.isEmpty then .ok ()
         else .error s!"pre-bind refusal reported failures {repr failureEntries}")
      pure outcome

def prebindH2Row (label : String) (dir : String) (policy : Tls.Server.AlpnPolicy) :
    IO (Except String Unit) :=
  prebindRefusalRow label (tlsConfig dir #["h2"] policy)

def rowPrebindReleasedContext (dir : String) : IO (Except String Unit) := do
  match ← newContext "prebind-released-context-refused" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      ServerTlsContext.free ctx
      let releasedAfterFirst ← ServerTlsContext.isReleased ctx
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let announceCount ← IO.mkRef (0 : Nat)
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let result ← HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreaming executor () 1
        (LeanIn.Runtime.loopback 0) ctx (recordFailure failures) (contractHandler targets)
        (count? := some 1) (announce := fun _ _ => announceCount.modify (· + 1))
      let announcements ← announceCount.get
      let secondFreeError ← tryFree ctx
      let releasedAfterSecond ← ServerTlsContext.isReleased ctx
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let refusedOk :=
        match result with
        | .error error => error == Tls.Server.Error.refused Tls.Error.setup none
        | .ok _ => false
      let refusalDetail :=
        match result with
        | .error error => s!"got TLS error {repr error}"
        | .ok _ => "route returned .ok"
      let mut outcome : Except String Unit :=
        if releasedAfterFirst then .ok ()
        else .error "isReleased was false after the first free"
      outcome := merge outcome
        (if refusedOk then .ok () else .error s!"expected pre-bind refusal, {refusalDetail}")
      outcome := merge outcome
        (if announcements == 0 then .ok () else .error s!"announce called {announcements} time(s)")
      outcome := merge outcome
        (match secondFreeError with
         | none => .ok ()
         | some detail => .error s!"second free threw {detail}")
      outcome := merge outcome
        (if releasedAfterSecond then .ok ()
         else .error "isReleased was false after the second free")
      pure outcome

def rowHandshakeDeadline (peerPath dir : String) : IO (Except String Unit) := do
  let deadline := Std.Time.Millisecond.Offset.ofNat 300
  match ← newContext "handshake-deadline-stalled-peer"
      (tlsConfig dir #["http/1.1"] .require false (some deadline)) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 2 ctx (recordFailure failures) (contractHandler targets) (some 2)
      let raw ← RawClient.connect setup.address
      let port := portOf setup.address
      let sibling ← invokePeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"] (some (closeRequestHex "/s2/beta")))
      let outcome ← setup.finish
      let rawOutcome : Except String (Option ByteArray) ←
        try
          let bytes? ← raw.recv?
          pure (.ok bytes?)
        catch error =>
          pure (.error s!"stalled socket read failed: {error}")
      raw.close
      let rawClosedOk :=
        match rawOutcome with
        | .ok none => true
        | _ => false
      let rawDetail :=
        match rawOutcome with
        | .ok none => "EOF"
        | .ok (some bytes) => s!"received {bytes.size} bytes"
        | .error detail => detail
      let mut result := outcome
      result := merge result (← expectFailures failures #[.handshakeDeadline])
      result := merge result
        (if rawClosedOk then .ok () else .error s!"stalled socket expected EOF, got {rawDetail}")
      result := merge result (peerCheck sibling #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse sibling "received_hex" betaResponse betaBodyBytes)
      freeQuietly ctx
      pure result

def rowHandshakeCancelStop (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "handshake-cancel-stop" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
      let token ← LeanIn.Task.Cancel.new
      let stop : LeanIn.Task.Task Unit := { cell := cell, token := token }
      LeanIn.Task.Cancel.cancel stop.token
      let controls : ReadControls := { stop? := some stop }
      let setup ← launchRoute 1 ctx (recordFailure failures)
        (contractHandler targets) (some 1) controls
      let raw ← RawClient.connect setup.address
      let outcome ← setup.finish
      let rawOutcome : Except String (Option ByteArray) ←
        try
          let bytes? ← raw.recv?
          pure (.ok bytes?)
        catch error =>
          pure (.error s!"raw socket read failed: {error}")
      raw.close
      let rawClosedOk :=
        match rawOutcome with
        | .ok none => true
        | _ => false
      let rawDetail :=
        match rawOutcome with
        | .ok none => "EOF"
        | .ok (some bytes) => s!"received {bytes.size} bytes"
        | .error detail => detail
      let mut result := outcome
      result := merge result (← expectFailures failures #[.handshakeCancelled])
      result := merge result
        (if rawClosedOk then .ok () else .error s!"raw socket expected EOF, got {rawDetail}")
      -- A second fresh route invocation on the same context with default read controls serves a
      -- peer exchange and adds no failure.
      let setup2 ← launchRoute 1 ctx (recordFailure failures)
        (contractHandler targets) (some 1)
      let port2 := portOf setup2.address
      let peer ← invokePeer peerPath
        (peerArgs port2 dir "exchange" #["--alpn", "http/1.1"]
          (some (closeRequestHex "/s2/alpha")))
      let outcome2 ← setup2.finish
      result := merge result outcome2
      result := merge result (← expectFailures failures #[.handshakeCancelled])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peer "received_hex" alphaResponse alphaBodyBytes)
      freeQuietly ctx
      pure result

def mtlsPeerExtra (dir : String) (certFile keyFile : String) : Array String :=
  #["--alpn", "http/1.1",
    "--client-cert", dir ++ "/" ++ certFile,
    "--client-key", dir ++ "/" ++ keyFile]

def rowMtlsTrusted (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "mtls-trusted-client-completes" (tlsConfig dir #["http/1.1"] .require true) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "exchange" (mtlsPeerExtra dir "client.crt" "client.key")
          (some (closeRequestHex "/s2/alpha")))
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "1"), ("server_verify_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peer "received_hex" alphaResponse alphaBodyBytes)
      freeQuietly ctx
      pure result

def rowMtlsMissingCert (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "mtls-missing-client-cert-refused"
      (tlsConfig dir #["http/1.1"] .require true) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "handshake" #["--alpn", "http/1.1"])
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures
        #[.handshake (.peerCertificateRequired (some 116))])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "0"), ("alert_in", "116")])
      freeQuietly ctx
      pure result

def mtlsRefusalRow (label : String) (peerPath dir : String)
    (certFile keyFile : String) (expected : ServerTlsFailure) (alert : String) :
    IO (Except String Unit) := do
  match ← newContext label (tlsConfig dir #["http/1.1"] .require true) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "handshake" (mtlsPeerExtra dir certFile keyFile))
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures #[expected])
      result := merge result (peerCheck peer #[("alert_in", alert)])
      freeQuietly ctx
      pure result

def rowMtlsUntrusted (peerPath dir : String) : IO (Except String Unit) :=
  mtlsRefusalRow "mtls-untrusted-client-cert-refused" peerPath dir
    "untrusted-client.crt" "untrusted-client.key"
    (.handshake (.peerCertificateUntrusted (some 48))) "48"

def rowMtlsExpired (peerPath dir : String) : IO (Except String Unit) :=
  mtlsRefusalRow "mtls-expired-client-cert-refused" peerPath dir
    "expired.crt" "expired.key"
    (.handshake (.peerCertificateExpired (some 45))) "45"

def rowMtlsTampered (peerPath dir : String) : IO (Except String Unit) :=
  mtlsRefusalRow "mtls-invalid-client-cert-refused" peerPath dir
    "client-tampered.crt" "client.key"
    (.handshake (.peerCertificateInvalid (some 51))) "51"

def rowNonMtlsControl (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "non-mtls-no-client-cert-completes" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 1)
      let port := portOf setup.address
      let peer ← invokePeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"]
          (some (closeRequestHex "/s2/alpha")))
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peer #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peer "received_hex" alphaResponse alphaBodyBytes)
      freeQuietly ctx
      pure result

def rowFailureIsolation (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "failure-isolation-sibling-served" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 2 ctx (recordFailure failures) (contractHandler targets) (some 3)
      let port := portOf setup.address
      let taskA ← spawnPeer peerPath
        (peerArgs port dir "handshake" #["--alpn", "spdy/3"])
      let taskB ← spawnPeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"] (some (closeRequestHex "/s2/alpha")))
      let peerA ← waitPeer taskA
      let taskC ← spawnPeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"] (some (closeRequestHex "/s2/beta")))
      let peerB ← waitPeer taskB
      let peerC ← waitPeer taskC
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures
        #[.handshake (.noCommonAlpn (some 120))])
      result := merge result (peerCheck peerA #[("alert_in", "120")])
      result := merge result (peerCheck peerB #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peerB "received_hex" alphaResponse alphaBodyBytes)
      result := merge result (peerCheck peerC #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peerC "received_hex" betaResponse betaBodyBytes)
      freeQuietly ctx
      pure result

def rowMtlsFailureIsolation (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "mtls-failure-isolation-sibling"
      (tlsConfig dir #["http/1.1"] .require true) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 2 ctx (recordFailure failures) (contractHandler targets) (some 3)
      let port := portOf setup.address
      let taskA ← spawnPeer peerPath
        (peerArgs port dir "handshake" #["--alpn", "http/1.1"])
      let taskB ← spawnPeer peerPath
        (peerArgs port dir "exchange" (mtlsPeerExtra dir "client.crt" "client.key")
          (some (closeRequestHex "/s2/alpha")))
      let peerA ← waitPeer taskA
      let taskC ← spawnPeer peerPath
        (peerArgs port dir "exchange" (mtlsPeerExtra dir "client.crt" "client.key")
          (some (closeRequestHex "/s2/beta")))
      let peerB ← waitPeer taskB
      let peerC ← waitPeer taskC
      let outcome ← setup.finish
      let mut result := outcome
      result := merge result (← expectFailures failures
        #[.handshake (.peerCertificateRequired (some 116))])
      result := merge result (peerCheck peerA #[("alert_in", "116")])
      result := merge result (peerCheck peerB #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peerB "received_hex" alphaResponse alphaBodyBytes)
      result := merge result (peerCheck peerC #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peerC "received_hex" betaResponse betaBodyBytes)
      freeQuietly ctx
      pure result

def rowSharedContextConcurrent (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "shared-context-concurrent-connections" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 2 ctx (recordFailure failures) (contractHandler targets) (some 2)
      let port := portOf setup.address
      let taskA ← spawnPeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"] (some (closeRequestHex "/s2/alpha")))
      let taskB ← spawnPeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"] (some (closeRequestHex "/s2/beta")))
      let peerA ← waitPeer taskA
      let peerB ← waitPeer taskB
      let outcome ← setup.finish
      let releasedAfter ← ServerTlsContext.isReleased ctx
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peerA #[
        ("handshake_ok", "1"), ("selected_alpn", "http/1.1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peerA "received_hex" alphaResponse alphaBodyBytes)
      result := merge result (peerCheck peerB #[
        ("handshake_ok", "1"), ("selected_alpn", "http/1.1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peerB "received_hex" betaResponse betaBodyBytes)
      result := merge result
        (if releasedAfter == false then .ok ()
         else .error "context was released before explicit free")
      freeQuietly ctx
      pure result

def rowRepeatedConnectionsAndFree (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "context-shared-repeated-connections-and-free" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let failures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let targets ← Std.Mutex.new (#[] : Array String)
      let setup ← launchRoute 1 ctx (recordFailure failures) (contractHandler targets) (some 3)
      let port := portOf setup.address
      let peer1 ← invokePeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"]
          (some (closeRequestHex "/s2/alpha")))
      let peer2 ← invokePeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"]
          (some (closeRequestHex "/s2/beta")))
      let peer3 ← invokePeer peerPath
        (peerArgs port dir "exchange" #["--alpn", "http/1.1"]
          (some (closeRequestHex "/s2/alpha")))
      let outcome ← setup.finish
      let firstFreeError ← tryFree ctx
      let releasedAfterFirst ← ServerTlsContext.isReleased ctx
      let secondFreeError ← tryFree ctx
      let releasedAfterSecond ← ServerTlsContext.isReleased ctx
      let mut result := outcome
      result := merge result (← expectFailures failures #[])
      result := merge result (peerCheck peer1 #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peer1 "received_hex" alphaResponse alphaBodyBytes)
      result := merge result (peerCheck peer2 #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peer2 "received_hex" betaResponse betaBodyBytes)
      result := merge result (peerCheck peer3 #[
        ("handshake_ok", "1"), ("received_shutdown", "1")])
      result := merge result (expectResponse peer3 "received_hex" alphaResponse alphaBodyBytes)
      result := merge result
        (match firstFreeError with
         | none => .ok ()
         | some detail => .error s!"first free threw {detail}")
      result := merge result
        (if releasedAfterFirst then .ok () else .error "isReleased false after first free")
      result := merge result
        (match secondFreeError with
         | none => .ok ()
         | some detail => .error s!"second free threw {detail}")
      result := merge result
        (if releasedAfterSecond then .ok () else .error "isReleased false after second free")
      pure result

def rowRawH1Control (dir : String) : IO (Except String Unit) := do
  let _ := dir
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let targets ← Std.Mutex.new (#[] : Array String)
  let handler := contractHandler targets
  let task : Task (Except IO.Error (Except String Unit)) ← IO.asTask (do
      try
        match ← HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor () 1
            (LeanIn.Runtime.loopback 0) handler (count? := some 1)
            (announce := fun address _ => Announce.publish announce address) with
        | (_carriers, .ok ()) => pure (.ok ())
        | (_carriers, .error error) =>
            pure (.error s!"raw route inner result failed: {error}")
      catch error =>
        Announce.fail announce error
        pure (.error s!"raw route threw: {error}")) _root_.Task.Priority.dedicated
  match ← Announce.wait announce with
  | .error error =>
      try executor.stop catch _ => pure ()
      let _ ← IO.wait task
      LeanIn.Runtime.Io.stop
      pure (.error s!"raw route failed to announce: {error}")
  | .ok address => do
      let raw ← RawClient.connect address
      raw.send "GET /s2/alpha HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".toUTF8
      let wire ← readRawToClose raw
      raw.close
      let outcome ← IO.wait task
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let mut result : Except String Unit :=
        match outcome with
        | .error error => .error s!"raw route task failed: {error}"
        | .ok result => result
      match parseWireResponse wire with
      | .error detail => result := merge result (.error detail)
      | .ok parsed =>
          result := merge result (checkParsedBody "received wire" parsed 200 alphaBodyBytes)
      pure result

/-! ## Fixtures cleanup and entry point -/

def runAll (reporter : Reporter) (peerPath dir : String) : IO Unit := do
  let rows : List (String × IO (Except String Unit)) := [
    ("h1-tls-exchange", rowH1TlsExchange peerPath dir),
    ("h1-tls-keepalive-two-requests", rowH1TlsKeepAlive peerPath dir),
    ("h1-tls-streaming-chunked", rowH1TlsStreaming peerPath dir),
    ("h1-tls-clean-close-notify", rowH1TlsCleanClose peerPath dir),
    ("h1-tls-abrupt-truncation", rowH1TlsTruncation peerPath dir),
    ("h1-tls-write-after-peer-close-notify", rowH1TlsWriteAfterPeerClose peerPath dir),
    ("alpn-http11-server-selection", rowAlpnHttp11Selection peerPath dir),
    ("alpn-absent-require-refused", rowAlpnAbsentRequireRefused peerPath dir),
    ("alpn-no-overlap-refused", rowAlpnNoOverlapRefused peerPath dir),
    ("alpn-absent-allow-none-h1", rowAlpnAbsentAllowNone peerPath dir),
    ("tls12-only-peer-refused", rowTls12OnlyRefused peerPath dir),
    ("prebind-h2-required-refused", prebindH2Row "prebind-h2-required-refused" dir .require),
    ("prebind-h2-allow-none-refused", prebindH2Row "prebind-h2-allow-none-refused" dir .allowNone),
    ("prebind-released-context-refused", rowPrebindReleasedContext dir),
    ("handshake-deadline-stalled-peer", rowHandshakeDeadline peerPath dir),
    ("handshake-cancel-stop", rowHandshakeCancelStop peerPath dir),
    ("mtls-trusted-client-completes", rowMtlsTrusted peerPath dir),
    ("mtls-missing-client-cert-refused", rowMtlsMissingCert peerPath dir),
    ("mtls-untrusted-client-cert-refused", rowMtlsUntrusted peerPath dir),
    ("mtls-expired-client-cert-refused", rowMtlsExpired peerPath dir),
    ("mtls-invalid-client-cert-refused", rowMtlsTampered peerPath dir),
    ("non-mtls-no-client-cert-completes", rowNonMtlsControl peerPath dir),
    ("failure-isolation-sibling-served", rowFailureIsolation peerPath dir),
    ("mtls-failure-isolation-sibling", rowMtlsFailureIsolation peerPath dir),
    ("shared-context-concurrent-connections", rowSharedContextConcurrent peerPath dir),
    ("context-shared-repeated-connections-and-free", rowRepeatedConnectionsAndFree peerPath dir),
    ("raw-h1-route-control", rowRawH1Control dir)
  ]
  for (label, action) in rows do
    try
      match ← action with
      | .ok () => reporter.pass label
      | .error detail => reporter.fail label detail
    catch error =>
      reporter.fail label s!"exception: {error}"

end ServerTlsH1Contract

open ServerTlsH1Contract

def parsePeerPath (args : List String) : Option String :=
  match args with
  | "--peer" :: path :: _ => some path
  | _ => none

def main (args : List String) : IO UInt32 := do
  match parsePeerPath args with
  | none =>
      IO.println "FAIL fixture-setup: --peer <path> is required"
      IO.println "SUMMARY: 0 passed, 1 failed"
      IO.println "RESULT: FAIL"
      pure 2
  | some peerPath =>
      let tmpBase ← match ← IO.getEnv "TMPDIR" with
        | some value => if value.isEmpty then pure "/tmp" else pure value
        | none => pure "/tmp"
      let pid ← IO.Process.getPID
      let dir := tmpBase ++ "/n238-server-tls-h1-" ++ toString pid
      let cleanup : IO Unit := do
        try
          IO.FS.removeDirAll dir
        catch _ =>
          pure ()
      try
        cleanup
        IO.FS.createDirAll dir
        generateFixtures dir
        let reporter ← Reporter.make
        runAll reporter peerPath dir
        let passed ← reporter.passed.get
        let failed ← reporter.failed.get
        cleanup
        IO.println s!"SUMMARY: {passed} passed, {failed} failed"
        if failed == 0 && passed > 0 then
          IO.println "RESULT: PASS"
          pure 0
        else
          IO.println "RESULT: FAIL"
          pure 1
      catch error => do
        cleanup
        IO.println s!"FAIL fixture-setup: {error}"
        IO.println "SUMMARY: 0 passed, 1 failed"
        IO.println "RESULT: FAIL"
        pure 1

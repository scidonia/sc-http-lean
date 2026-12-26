import TransportQuicCheck
import TransportQuic
import QuicDriver
import QuicCrypto
import LeanIn

/-!
# Shared support for the loopback TransportQuic contracts

Real loopback UDP endpoints, real TLS 1.3 credentials (from the `TRANSPORT_QUIC_*` environment
variables set by `tests/check.sh`, or generated under a temporary directory when the executable
is invoked directly), and an explicit `LeanIn.Runtime.HarnessClock` for engine and request
deadline control. Each scenario runs on a LeanIn carrier executor through `spawnCallerLane`
and tears the carriers down on exit.
-/

namespace TransportQuicCheck

abbrev IOAsync := LeanIn.Task.EAsync IO.Error

def liftIO {α : Type} (action : IO α) : IOAsync α :=
  ⟨fun k ctx => do
    try
      let value ← action
      k (.ok value) ctx
    catch error =>
      k (.error error) ctx⟩

def captureDriver {α : Type} (action : LeanIn.Task.EAsync QuicDriver.DriverError α) :
    IOAsync (Except QuicDriver.DriverError α) :=
  ⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩

def mustDriver {α : Type} (label : String)
    (action : LeanIn.Task.EAsync QuicDriver.DriverError α) : IOAsync α := do
  match ← captureDriver action with
  | .ok value => pure value
  | .error error => throw (.userError s!"{label}: {reprStr error}")

def spawnAsync {α : Type} (action : IOAsync α) :
    IOAsync (LeanIn.Task.Task (Except IO.Error α)) :=
  LeanIn.Task.MonadAsync.spawn action

def awaitAsync {α : Type} (task : LeanIn.Task.Task (Except IO.Error α)) :
    IOAsync α :=
  LeanIn.Task.Async.await task

def ensure (message : String) (condition : Bool) : IO Unit :=
  if condition then pure () else throw (IO.userError message)

def ensureEq [BEq α] [Repr α] (what : String) (expected observed : α) : IO Unit := do
  if expected == observed then
    pure ()
  else
    throw (IO.userError s!"{what}: expected {reprStr expected}, observed {reprStr observed}")

/-- Compare two byte arrays without needing a `Repr ByteArray` instance. -/
def ensureBytesEq (what : String) (expected observed : ByteArray) : IO Unit := do
  if expected == observed then
    pure ()
  else
    throw (IO.userError
      s!"{what}: expected {reprStr expected.toList}, observed {reprStr observed.toList}")

/-! ## Credentials -/

structure CredentialFiles where
  ca : String
  untrustedCa : String
  serverCert : String
  serverKey : String
  clientCert : String
  clientKey : String

private def envValue? (name : String) : IO (Option String) := do
  match ← IO.getEnv name with
  | some value => if value.isEmpty then pure none else pure (some value)
  | none => pure none

private def runOpenSSL (label : String) (args : Array String) : IO Unit := do
  let output ←
    try
      IO.Process.output { cmd := "openssl", args := args }
    catch error =>
      throw (IO.userError s!"{label}: could not start openssl: {error}")
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii.toString}")

private def generateCredentials : IO CredentialFiles := do
  let dir ← IO.FS.createTempDir
  let caCrt := (dir / "ca.crt").toString
  let caKey := (dir / "ca.key").toString
  let untrustedCrt := (dir / "untrusted.crt").toString
  let untrustedKey := (dir / "untrusted.key").toString
  let serverCrt := (dir / "server.crt").toString
  let serverKey := (dir / "server.key").toString
  let serverCsr := (dir / "server.csr").toString
  let clientCrt := (dir / "client.crt").toString
  let clientKey := (dir / "client.key").toString
  let clientCsr := (dir / "client.csr").toString
  runOpenSSL "generate CA" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", caKey, "-out", caCrt, "-days", "2",
    "-subj", "/CN=transport-quic check CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  runOpenSSL "generate untrusted CA" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", untrustedKey, "-out", untrustedCrt, "-days", "2",
    "-subj", "/CN=transport-quic check untrusted CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  let localhostExt := dir / "localhost.ext"
  IO.FS.writeFile localhostExt
    "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost\n"
  let clientExt := dir / "client.ext"
  IO.FS.writeFile clientExt
    "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n"
  runOpenSSL "generate server key and CSR" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey, "-out", serverCsr, "-subj", "/CN=localhost"]
  runOpenSSL "sign server certificate" #[
    "x509", "-req", "-in", serverCsr, "-CA", caCrt, "-CAkey", caKey,
    "-CAcreateserial", "-out", serverCrt, "-days", "2", "-sha256",
    "-extfile", localhostExt.toString]
  runOpenSSL "generate client key and CSR" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", clientKey, "-out", clientCsr, "-subj", "/CN=transport-quic check client"]
  runOpenSSL "sign client certificate" #[
    "x509", "-req", "-in", clientCsr, "-CA", caCrt, "-CAkey", caKey,
    "-CAcreateserial", "-out", clientCrt, "-days", "2", "-sha256",
    "-extfile", clientExt.toString]
  pure
    { ca := caCrt
      untrustedCa := untrustedCrt
      serverCert := serverCrt
      serverKey := serverKey
      clientCert := clientCrt
      clientKey := clientKey }

private initialize credentialCache : IO.Ref (Option CredentialFiles) ← IO.mkRef none

/-- Read the credential paths from the environment, or generate a fresh temporary set with
`openssl` and cache it for the rest of the process. -/
def readCredentials : IO CredentialFiles := do
  match ← credentialCache.get with
  | some cached => pure cached
  | none =>
      let ca? ← envValue? "TRANSPORT_QUIC_CA"
      let untrustedCa? ← envValue? "TRANSPORT_QUIC_UNTRUSTED_CA"
      let serverCert? ← envValue? "TRANSPORT_QUIC_SERVER_CERT"
      let serverKey? ← envValue? "TRANSPORT_QUIC_SERVER_KEY"
      let clientCert? ← envValue? "TRANSPORT_QUIC_CLIENT_CERT"
      let clientKey? ← envValue? "TRANSPORT_QUIC_CLIENT_KEY"
      let fromEnv : Option CredentialFiles :=
        match ca?, untrustedCa?, serverCert?, serverKey?, clientCert?, clientKey? with
        | some ca, some untrustedCa, some serverCert, some serverKey,
            some clientCert, some clientKey =>
            some { ca := ca, untrustedCa := untrustedCa, serverCert := serverCert, serverKey := serverKey, clientCert := clientCert, clientKey := clientKey }
        | _, _, _, _, _, _ => none
      let credentials ← match fromEnv with
        | some files => pure files
        | none => generateCredentials
      credentialCache.set (some credentials)
      pure credentials

/-! ## Owner-lane scenario runner -/

private structure Latch where
  state : Std.Mutex Bool
  cv : Std.Condvar

private def Latch.new : IO Latch := do
  pure { state := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

private def Latch.signal (latch : Latch) : IO Unit := do
  latch.state.atomically do
    set true
    latch.cv.notifyAll

private def Latch.wait (latch : Latch) : IO Unit :=
  latch.state.atomicallyOnce latch.cv (pred := do return (← get)) (k := pure ())

/-- Run one scenario on a LeanIn carrier executor and return its assertion outcome. -/
def runScenario (name : String) (program : IOAsync Unit) : IO (Except String Unit) := do
  let e : LeanIn.Runtime.Executor 256 ←
    LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let carriers ← LeanIn.Runtime.startCarriers e 2
  let done ← Latch.new
  let resultRef ← IO.mkRef (none : Option (Except String Unit))
  let runProgram : IOAsync Unit := do
    try
      program
      liftIO (resultRef.set (some (.ok ())))
    catch error =>
      liftIO (resultRef.set (some (.error (toString error))))
    liftIO done.signal
  let _ ← LeanIn.Runtime.Spawn.spawnCallerLane e runProgram
  done.wait
  let teardown ←
    try
      LeanIn.Runtime.Carriers.stop carriers
      LeanIn.Runtime.Carriers.join carriers
      pure (none : Option IO.Error)
    catch error =>
      pure (some error)
  match teardown with
  | some error =>
      pure (.error s!"{name}: runtime teardown failed: {error}")
  | none =>
      match ← resultRef.get with
      | some (.ok ()) => pure (.ok ())
      | some (.error message) => pure (.error s!"{name}: {message}")
      | none => pure (.error s!"{name}: check produced no result")

/-- Capture a typed `TransportQuic.Error` from a public operation as a value. -/
def captureTransport {α : Type}
    (action : LeanIn.Task.EAsync TransportQuic.Error α) :
    IOAsync (Except TransportQuic.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Run a public `TransportQuic` operation, failing the scenario with a readable typed error. -/
def mustTransport {α : Type} (label : String)
    (action : LeanIn.Task.EAsync TransportQuic.Error α) : IOAsync α := do
  match ← captureTransport action with
  | .ok value => pure value
  | .error error => throw (.userError s!"{label}: {error.describe}")

/-- A captured failure from a public `TransportQuic` operation must be the named error class. -/
def expectTransportError {α : Type} (label : String)
    (expected : TransportQuic.Error → Bool)
    (action : LeanIn.Task.EAsync TransportQuic.Error α) : IOAsync TransportQuic.Error := do
  match ← captureTransport action with
  | .ok _ => throw (.userError s!"{label}: expected a typed refusal, observed success")
  | .error error =>
      if expected error then pure error
      else throw (.userError s!"{label}: unexpected refusal: {error.describe}")

end TransportQuicCheck

import TransportQuic
import QuicDriver
import QuicCrypto
import Http.H3
import LeanIn

/-!
# Shared support for the loopback HTTP/3 client benchmark

Benchmark-only helpers shared by the peer and the client driver: `EAsync` bridging, loopback
credentials, a deterministic body pattern, the harness-clock pump, an owner-lane runtime runner,
and a latch for the process main thread.

No module here is exported from `TransportQuic`; the peer is a benchmark-owned loopback process
over `QuicDriver.Server`, never a product route.
-/

namespace TransportQuicBench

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

def captureTransport {α : Type}
    (action : LeanIn.Task.EAsync TransportQuic.Error α) :
    IOAsync (Except TransportQuic.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩

def mustTransport {α : Type} (label : String)
    (action : LeanIn.Task.EAsync TransportQuic.Error α) : IOAsync α := do
  match ← captureTransport action with
  | .ok value => pure value
  | .error error => throw (.userError s!"{label}: {error.describe}")

def spawnAsync {α : Type} (action : IOAsync α) :
    IOAsync (LeanIn.Task.Task (Except IO.Error α)) :=
  LeanIn.Task.MonadAsync.spawn action

def awaitAsync {α : Type} (task : LeanIn.Task.Task (Except IO.Error α)) :
    IOAsync α :=
  LeanIn.Task.Async.await task

/-- A one-shot completion latch, waited by the process main thread. -/
structure Latch where
  state : Std.Mutex Bool
  cv : Std.Condvar

namespace Latch

def new : IO Latch := do
  pure { state := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

def signal (latch : Latch) : IO Unit := do
  latch.state.atomically do
    set true
    latch.cv.notifyAll

def wait (latch : Latch) : IO Unit :=
  latch.state.atomicallyOnce latch.cv (pred := do return (← get)) (k := pure ())

end Latch

/-- Deterministic benchmark body byte at `index`: `(31 * index + 7) mod 251`. -/
def bodyByte (index : Nat) : UInt8 :=
  UInt8.ofNat ((index * 31 + 7) % 251)

/-- Deterministic benchmark body octets `[offset, offset + size)`. -/
def bodyChunk (offset size : Nat) : ByteArray :=
  ByteArray.mk (Array.ofFn (n := size) fun i : Fin size => bodyByte (offset + i.val))

/-- Size in octets of the fixed `/small` body. -/
def smallBodySize : Nat := 256

/-- The fixed `/small` response body. -/
def smallBody : ByteArray :=
  bodyChunk 0 smallBodySize

private partial def remainderSum (i limit : Nat) (acc : UInt64) : UInt64 :=
  if i >= limit then acc
  else remainderSum (i + 1) limit (acc + UInt64.ofNat (bodyByte i).toNat)

/-- The deterministic additive checksum of the first `count` benchmark body octets, computed
from the period (`251` octets, each residue once, sum `31375`) plus the remainder. -/
def expectedBodyChecksum (count : Nat) : UInt64 :=
  let fullPeriods := count / 251
  let remainder := count % 251
  let base : UInt64 := UInt64.ofNat (fullPeriods * 31375)
  remainderSum 0 remainder base

/-- Fold an additive checksum over the octets of `chunk`. -/
def checksumChunk (initial : UInt64) (chunk : ByteArray) : UInt64 :=
  chunk.foldl (fun acc byte => acc + UInt64.ofNat byte.toNat) initial

/-! ## Credentials -/

/-- Loopback credentials: the CA and server leaf/key paths, plus the optional client identity
paths used when the peer requires mutual TLS (the pinned sc_tls server role does). -/
structure CredentialFiles where
  ca : String := ""
  serverCert : String := ""
  serverKey : String := ""
  clientCert : Option String := none
  clientKey : Option String := none
  deriving Inhabited

/-- Read an environment variable as an optional nonempty string. -/
def readEnvValue? (name : String) : IO (Option String) := do
  match ← IO.getEnv name with
  | some value => if value.isEmpty then pure none else pure (some value)
  | none => pure none

private def envValue? (name : String) : IO (Option String) :=
  readEnvValue? name

private def runOpenSSL (label : String) (args : Array String) : IO Unit := do
  let output ←
    try
      IO.Process.output { cmd := "openssl", args := args }
    catch error =>
      throw (IO.userError s!"{label}: could not start openssl: {error}")
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii.toString}")

/-- Read `H3BENCH_CA`/`H3BENCH_SERVER_CERT`/`H3BENCH_SERVER_KEY` when all three are set. -/
def readCredentialEnv : IO (Option CredentialFiles) := do
  let ca? ← envValue? "H3BENCH_CA"
  let cert? ← envValue? "H3BENCH_SERVER_CERT"
  let key? ← envValue? "H3BENCH_SERVER_KEY"
  match ca?, cert?, key? with
  | some ca, some serverCert, some serverKey =>
      pure (some { ca := ca, serverCert := serverCert, serverKey := serverKey })
  | _, _, _ => pure none

/-- Generate a fresh temporary CA and `DNS:localhost` leaf certificate/key with `openssl`.
Returns the paths and the temporary directory to remove when the caller is done. -/
def generateCredentials : IO (CredentialFiles × System.FilePath) := do
  let dir ← IO.FS.createTempDir
  let caCrt := (dir / "ca.crt").toString
  let caKey := (dir / "ca.key").toString
  let serverCrt := (dir / "server.crt").toString
  let serverKey := (dir / "server.key").toString
  let serverCsr := (dir / "server.csr").toString
  runOpenSSL "generate CA" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", caKey, "-out", caCrt, "-days", "2",
    "-subj", "/CN=transport-quic h3 bench CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  let localhostExt := dir / "localhost.ext"
  IO.FS.writeFile localhostExt
    "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost\n"
  runOpenSSL "generate server key and CSR" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey, "-out", serverCsr, "-subj", "/CN=localhost"]
  runOpenSSL "sign server certificate" #[
    "x509", "-req", "-in", serverCsr, "-CA", caCrt, "-CAkey", caKey,
    "-CAcreateserial", "-out", serverCrt, "-days", "2", "-sha256",
    "-extfile", localhostExt.toString]
  pure ({ ca := caCrt, serverCert := serverCrt, serverKey := serverKey }, dir)

/-- Read credentials from the environment, or generate a fresh temporary set. The second
component is the temporary directory to remove on exit, when generated. -/
def readOrGenerateCredentials : IO (CredentialFiles × Option System.FilePath) := do
  match ← readCredentialEnv with
  | some files => pure (files, none)
  | none =>
      let (files, dir) ← generateCredentials
      pure (files, some dir)

/-- Read the CA path for the client from `--ca` or `H3BENCH_CA`. -/
def readCaFile (override : Option String) : IO String := do
  match override with
  | some path => pure path
  | none =>
      match ← envValue? "H3BENCH_CA" with
      | some path => pure path
      | none => throw (IO.userError "no CA file: pass --ca or set H3BENCH_CA")

/-- Read the optional client certificate and key paths from CLI overrides or
`H3BENCH_CLIENT_CERT`/`H3BENCH_CLIENT_KEY`. -/
def readClientIdentity (certOverride keyOverride : Option String) :
    IO (Option String × Option String) := do
  let cert ← match certOverride with
    | some path => pure (some path)
    | none => envValue? "H3BENCH_CLIENT_CERT"
  let key ← match keyOverride with
    | some path => pure (some path)
    | none => envValue? "H3BENCH_CLIENT_KEY"
  match cert, key with
  | some _, some _ => pure (cert, key)
  | none, none => pure (none, none)
  | some _, none =>
      throw (IO.userError "client certificate supplied without H3BENCH_CLIENT_KEY/--client-key")
  | none, some _ =>
      throw (IO.userError "client key supplied without H3BENCH_CLIENT_CERT/--client-cert")

/-- Build a live clock whose monotonic reading starts near zero for this connection. The QUIC
engine arms an initial idle deadline as a duration from connection start, so a raw system
monotonic reading (already past that duration) would close the connection immediately. -/
def newShiftedLiveClock : IO LeanIn.Runtime.Clock := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let base ← IO.monoNanosNow
  let live := LeanIn.Runtime.Clock.live hooks
  let now : IO Nat := do
    let current ← IO.monoNanosNow
    pure (if current >= base then current - base else 0)
  pure { live with now := now }

/-- Sleep `ms` milliseconds on a live clock without blocking the carrier thread. -/
def sleepMilliseconds (clock : LeanIn.Runtime.Clock) (ms : Nat) : IOAsync Unit :=
  LeanIn.Task.EAsync.ofAsync
    (clock.sleep (⟨Int.ofNat ms⟩ : Std.Time.Millisecond.Offset))

/-! ## Harness clock pump -/

/-- Yield to the scheduler through a zero-delay harness sleep. -/
def yieldClock (clock : LeanIn.Runtime.Clock) : IOAsync Unit :=
  LeanIn.Task.EAsync.ofAsync (clock.sleep 0)

/-- Advance the harness clock through pending deadlines up to `target`, yielding whenever no
timer is pending yet so the driver loop can arm the next one, bounded by `fuel`.

A no-op timer at `target` pins the advance: `HarnessClock.advance` always moves to the
earliest pending timer, and without a timer at `target` an engine idle/PTO timer scheduled
past the request deadline would be advanced to directly, overshooting `target` and firing an
idle timeout instead of the request deadline. -/
def driveClock (hc : LeanIn.Runtime.HarnessClock)
    (clock : LeanIn.Runtime.Clock) (target : Nat)
    (isDone : IO Bool := pure false) (fuel : Nat := 256) : IOAsync Unit := do
  let now ← liftIO (LeanIn.Runtime.HarnessClock.now hc)
  if target > now then
    let _ ← liftIO (BaseIO.toIO (LeanIn.Runtime.HarnessClock.schedule hc target (pure ())))
  driveClockGo hc clock target isDone fuel
where
  driveClockGo (hc : LeanIn.Runtime.HarnessClock)
      (clock : LeanIn.Runtime.Clock) (target : Nat)
      (isDone : IO Bool) (fuel : Nat) : IOAsync Unit := do
    match fuel with
    | 0 => pure ()
    | fuel + 1 =>
        if ← liftIO isDone then pure ()
        else
          let now ← liftIO (LeanIn.Runtime.HarnessClock.now hc)
          if now >= target then pure ()
          else
            let pending ← liftIO (LeanIn.Runtime.HarnessClock.pending hc)
            if pending > 0 then
              let _ ← liftIO (LeanIn.Runtime.HarnessClock.advance hc)
            else
              yieldClock clock
            driveClockGo hc clock target isDone fuel

/-- Schedule a no-op timer at `target` on the harness clock and advance to it. -/
def advanceClockTo (hc : LeanIn.Runtime.HarnessClock) (target : Nat) : IOAsync Unit := do
  let now ← liftIO (LeanIn.Runtime.HarnessClock.now hc)
  if target > now then
    let _ ← liftIO (BaseIO.toIO (LeanIn.Runtime.HarnessClock.schedule hc target (pure ())))
  let _ ← liftIO (LeanIn.Runtime.HarnessClock.advance hc)
  pure ()

/-! ## Owner-lane runtime runner -/

/-- Run one program on a fresh LeanIn carrier executor and return its result (or failure
text), stopping the carriers before returning. -/
def runScenarioIO {α : Type} (name : String) (program : IOAsync α) :
    IO (Except String α) := do
  let e : LeanIn.Runtime.Executor 256 ←
    LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let carriers ← LeanIn.Runtime.startCarriers e 2
  let done ← Latch.new
  let resultRef ← IO.mkRef (none : Option (Except String α))
  let runProgram : IOAsync Unit := do
    try
      let value ← program
      liftIO (resultRef.set (some (.ok value)))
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
      | some (.ok value) => pure (.ok value)
      | some (.error message) => pure (.error s!"{name}: {message}")
      | none => pure (.error s!"{name}: program produced no result")

end TransportQuicBench

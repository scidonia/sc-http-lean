import TransportQuicBench.Support
import TransportQuicBench.Metrics
import TransportQuicBench.Peer
import TransportQuicBench.Driver
import LeanIn

/-!
# `transport-quic-bench`

Benchmark executable for the standalone `TransportQuic` HTTP/3 client over leanin-quic
`QuicDriver`.

* `--role peer` runs the benchmark-owned loopback HTTP/3 peer on `127.0.0.1:0` (a separate
  process; never a product server route). It prints `port=<n>`, serves until stdin reaches EOF,
  and prints one `h3bench-peer` summary line.
* `--role client` (default) drives the selected scenarios against `--port <n>` and prints only
  `h3bench` rows on stdout; diagnostics go to stderr. Exit status is nonzero when any request
  fails validation.
-/

namespace TransportQuicBench

inductive Role where
  | peer
  | client
  deriving BEq

structure CliOptions where
  role : Role := .client
  port : Option Nat := none
  host : String := "localhost"
  ca : Option String := none
  clientCert : Option String := none
  clientKey : Option String := none
  scenarios : List String := allScenarios
  requests : Nat := 100
  largeMib : List Nat := [1, 4, 16]
  idleMs : Nat := 100
  round : Nat := 1
  warmup : Nat := 0
  help : Bool := false

def usage : String :=
  String.intercalate "\n" [
    "usage: transport-quic-bench [options]",
    "  --role peer|client       run the loopback benchmark peer or the client (default client)",
    "  --port N                 peer UDP port for the client (required for client)",
    "  --host STR               TLS host/SNI to verify (default localhost)",
    "  --ca PATH                CA PEM file (default H3BENCH_CA)",
    "  --client-cert PATH       client certificate PEM (default H3BENCH_CLIENT_CERT)",
    "  --client-key PATH        client key PEM (default H3BENCH_CLIENT_KEY)",
    "  --scenarios LIST         comma-separated scenario subset (default all)",
    "  --requests N             request/connection count per arm (default 100)",
    "  --large-mib LIST         large-body arms in MiB, comma-separated (default 1,4,16)",
    "  --idle-ms N              harness-clock idle window in reuse-idle (default 100)",
    "  --round N                round number recorded in rows (default 1)",
    "  --warmup N               discard warmup passes before the measured pass (default 0)",
    "  -h, --help               print this usage and exit",
    "",
    s!"scenarios: {String.intercalate "," allScenarios}",
    "peer credentials: H3BENCH_CA, H3BENCH_SERVER_CERT, H3BENCH_SERVER_KEY (generated in a",
    "temporary directory when unset); client reads H3BENCH_CA or --ca and the optional",
    "mutual-TLS identity from H3BENCH_CLIENT_CERT/H3BENCH_CLIENT_KEY or --client-cert/--client-key."]

private def parsePositive (flag value : String) : Except String Nat :=
  match value.toNat? with
  | some n => if n > 0 then .ok n else .error s!"{flag} expects a positive integer, got: {value}"
  | none => .error s!"{flag} expects a positive integer, got: {value}"

private def parseNonnegative (flag value : String) : Except String Nat :=
  match value.toNat? with
  | some n => .ok n
  | none => .error s!"{flag} expects a non-negative integer, got: {value}"

private def parseCsv (flag value : String) : Except String (List String) := do
  if value.isEmpty then throw s!"{flag} must not be empty"
  let parts := value.splitOn ","
  for part in parts do
    if part.isEmpty then throw s!"{flag} has an empty entry: {value}"
  pure parts

private def parseScenarioList (flag value : String) : Except String (List String) := do
  let parts ← parseCsv flag value
  for part in parts do
    if !allScenarios.contains part then
      throw s!"unknown scenario entry: {part} (declared: {String.intercalate "," allScenarios})"
  pure (allScenarios.filter fun scenario => parts.contains scenario)

private def parseMibList (flag value : String) : Except String (List Nat) := do
  let parts ← parseCsv flag value
  let mut out : List Nat := []
  for part in parts do
    match part.toNat? with
    | some n => if n > 0 then out := out ++ [n]
                else throw s!"{flag} expects positive integers, got: {part}"
    | none => throw s!"{flag} expects positive integers, got: {part}"
  pure out

private def parseCli (args : List String) : Except String CliOptions := do
  let rec loop (opts : CliOptions) (remaining : List String) : Except String CliOptions := do
    match remaining with
    | [] => pure opts
    | arg :: rest =>
        match arg with
        | "-h" | "--help" => pure { opts with help := true }
        | "--role" =>
            match rest with
            | [] => throw "--role requires a value"
            | value :: rest' =>
                match value with
                | "peer" => loop { opts with role := .peer } rest'
                | "client" => loop { opts with role := .client } rest'
                | _ => throw s!"unknown role: {value} (expected peer or client)"
        | "--port" =>
            match rest with
            | [] => throw "--port requires a value"
            | value :: rest' => do
                let port ← parsePositive "--port" value
                if port > 65535 then throw s!"--port out of range: {value}"
                loop { opts with port := some port } rest'
        | "--host" =>
            match rest with
            | [] => throw "--host requires a value"
            | value :: rest' => do
                if value.isEmpty then throw "--host must not be empty"
                loop { opts with host := value } rest'
        | "--ca" =>
            match rest with
            | [] => throw "--ca requires a value"
            | value :: rest' => do
                if value.isEmpty then throw "--ca must not be empty"
                loop { opts with ca := some value } rest'
        | "--client-cert" =>
            match rest with
            | [] => throw "--client-cert requires a value"
            | value :: rest' => do
                if value.isEmpty then throw "--client-cert must not be empty"
                loop { opts with clientCert := some value } rest'
        | "--client-key" =>
            match rest with
            | [] => throw "--client-key requires a value"
            | value :: rest' => do
                if value.isEmpty then throw "--client-key must not be empty"
                loop { opts with clientKey := some value } rest'
        | "--scenarios" =>
            match rest with
            | [] => throw "--scenarios requires a value"
            | value :: rest' => do
                let scenarios ← parseScenarioList "--scenarios" value
                loop { opts with scenarios := scenarios } rest'
        | "--requests" =>
            match rest with
            | [] => throw "--requests requires a value"
            | value :: rest' => do
                let requests ← parsePositive "--requests" value
                loop { opts with requests := requests } rest'
        | "--large-mib" =>
            match rest with
            | [] => throw "--large-mib requires a value"
            | value :: rest' => do
                let largeMib ← parseMibList "--large-mib" value
                loop { opts with largeMib := largeMib } rest'
        | "--idle-ms" =>
            match rest with
            | [] => throw "--idle-ms requires a value"
            | value :: rest' => do
                let idleMs ← parseNonnegative "--idle-ms" value
                if idleMs >= 30000 then
                  throw s!"--idle-ms must be below the 30000 ms idle timeout, got: {value}"
                loop { opts with idleMs := idleMs } rest'
        | "--round" =>
            match rest with
            | [] => throw "--round requires a value"
            | value :: rest' => do
                let round ← parsePositive "--round" value
                loop { opts with round := round } rest'
        | "--warmup" =>
            match rest with
            | [] => throw "--warmup requires a value"
            | value :: rest' => do
                let warmup ← parseNonnegative "--warmup" value
                loop { opts with warmup := warmup } rest'
        | _ => throw s!"unexpected argument: {arg}"
  loop {} args

/-! ## Peer role -/

private def runPeer : IO UInt32 := do
  let credsResult ←
    try
      let creds ← readOrGenerateCredentials
      pure (some creds)
    catch error =>
      IO.eprintln s!"transport-quic-bench peer: {error}"
      pure none
  let (files, tempDir) ← match credsResult with
    | some creds => pure creds
    | none => pure (default, none)
  if credsResult.isNone then
    return 1
  let e : LeanIn.Runtime.Executor 256 ←
    LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let carriers ← LeanIn.Runtime.startCarriers e 2
  let stop ← LeanIn.Task.Join.new (α := Unit)
  let started ← Latch.new
  let done ← Latch.new
  let startupRef ← IO.mkRef (none : Option (Except String Nat))
  let resultRef ← IO.mkRef (none : Option (Except String Unit))
  let onStarted : Nat → IO Unit := fun port => do
    startupRef.set (some (.ok port))
    started.signal
  let program : IOAsync Unit := do
    try
      servePeer files stop onStarted
      liftIO (resultRef.set (some (.ok ())))
    catch error =>
      let message := toString error
      liftIO (IO.eprintln s!"transport-quic-bench peer: {message}")
      liftIO (startupRef.set (some (.error message)))
      liftIO started.signal
      liftIO (resultRef.set (some (.error message)))
    liftIO done.signal
  let _ ← LeanIn.Runtime.Spawn.spawnCallerLane e program
  started.wait
  match ← startupRef.get with
  | some (.error _) =>
      done.wait
      pure ()
  | some (.ok _) =>
      let inp ← IO.getStdin
      let mut running := true
      while running do
        let chunk ←
          try
            inp.read 4096
          catch _ =>
            pure ByteArray.empty
        if chunk.isEmpty then running := false
      let _ ← LeanIn.Task.Join.resolveFirst stop (LeanIn.Runtime.sharedPush e) ()
      done.wait
  | none =>
      done.wait
  let teardownError ←
    try
      LeanIn.Runtime.Carriers.stop carriers
      LeanIn.Runtime.Carriers.join carriers
      pure (none : Option IO.Error)
    catch error =>
      pure (some error)
  match tempDir with
  | some dir =>
      try
        IO.FS.removeDirAll dir
      catch _ => pure ()
  | none => pure ()
  match teardownError with
  | some error =>
      IO.eprintln s!"transport-quic-bench peer: runtime teardown failed: {error}"
      pure 1
  | none =>
      match ← resultRef.get with
      | some (.ok ()) => pure 0
      | _ => pure 1

/-! ## Client role -/

private def runClient (opts : CliOptions) (port : Nat) : IO UInt32 := do
  let caResult ←
    try
      let ca ← readCaFile opts.ca
      pure (some ca)
    catch error =>
      IO.eprintln s!"transport-quic-bench: {error}"
      pure none
  let caFile ← match caResult with
    | some ca => pure ca
    | none => pure ""
  if caResult.isNone then
    return 2
  let identityResult ←
    try
      let identity ← readClientIdentity opts.clientCert opts.clientKey
      pure (some identity)
    catch error =>
      IO.eprintln s!"transport-quic-bench: {error}"
      pure none
  let (clientCert, clientKey) ← match identityResult with
    | some identity => pure identity
    | none => pure (none, none)
  if identityResult.isNone then
    return 2
  let pinStatus ← resolvePinStatus
  let clkTck ← clockTicksPerSecond
  let clientOptions : ClientOptions :=
    { port := port
      host := opts.host
      caFile := caFile
      clientCert := clientCert
      clientKey := clientKey
      scenarios := opts.scenarios
      requests := opts.requests
      largeMib := opts.largeMib
      idleMs := opts.idleMs
      round := opts.round
      warmup := opts.warmup
      pinStatus := pinStatus
      clkTck := clkTck }
  let mut failures := 0
  if opts.warmup > 0 then
    for _ in [0:opts.warmup] do
      for scenario in clientOptions.scenarios do
        let rows ← runScenario clientOptions scenario
        for row in rows do
          failures := failures + row.failed
  let out ← IO.getStdout
  for scenario in clientOptions.scenarios do
    let rows ← runScenario clientOptions scenario
    for row in rows do
      IO.println (renderRow row clkTck)
      out.flush
      failures := failures + row.failed
  pure (if failures == 0 then 0 else 1)

def main (args : List String) : IO UInt32 := do
  match parseCli args with
  | .error message =>
      IO.eprintln s!"transport-quic-bench: {message}"
      IO.eprintln usage
      pure 2
  | .ok opts =>
      if opts.help then
        IO.println usage
        pure 0
      else
        match opts.role with
        | .peer => runPeer
        | .client =>
            match opts.port with
            | none =>
                IO.eprintln "transport-quic-bench: --port is required for the client role"
                IO.eprintln usage
                pure 2
            | some port => runClient opts port

end TransportQuicBench

def main (args : List String) : IO UInt32 :=
  TransportQuicBench.main args

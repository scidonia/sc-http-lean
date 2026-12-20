/-
  WebSocket echo and throughput benchmark over the pinned upgrade route.

  Actor: a benchmark driver that starts
  `bench-serving --mode h1-carrier-group-pinned-streaming-upgrade` and the raw TCP octet
  echo peer `ws-ceiling-peer`, reads both announced ports, invokes this executable with
  `--port <n> --ceiling-port <n>`, and closes the serving peer's stdin to end the run.

  Boundary: the executable's stdout (keyed `wsbench-meta` lines, one
  `wsbench validation <arm>=ok` line per declared arm, and one measured line per round and arm),
  its exit status, and the loopback connections it opens through the public `WebSocketLeanin`,
  `TransportLeanin`, and `LeanIn.Net` surfaces.

  Arms: two fresh-connection upgrade latency arms (`upgrade-pinned`, `upgrade-ordinary`); ten
  sequential binary echo arms (`pinned-<size>`, `ordinary-<size>`) through
  `WebSocketLeanin.connect`, `sendBinary`, and `receive?`; ten concurrent multi-connection
  binary echo arms (`concurrent-pinned-<size>`, `concurrent-ordinary-<size>`); five byte-stream
  view arms (`socket-<size>`) through `WebSocketLeanin.Socket.connect`, `Socket.write`,
  `Socket.stream`, and `LeanIn.Net.BufReader`; and five load-generator ceiling control arms
  (`ceiling-<size>`) against the raw TCP octet echo peer using the same masked binary frame
  encoded by `Http.WebSocket.encode`, read back, decoded by `Http.WebSocket.decodeClient`, and
  validated. Sizes are 16, 64, 256, 512, and 65536 octets. Transport kinds are pinned and
  ordinary.

  Measurement: each round runs the declared arms in declared order. Upgrade arms open one
  discard warmup connection, then `--upgrades` fresh connections, recording connect-to-returned
  handshake latency and closing each cleanly. Message, socket, and ceiling arms open one fresh
  connection per arm and round, discard `--warmup` echoes, then run `--messages` sequential
  one-in-flight echoes validating every payload byte for byte; per-message round-trip latency is
  measured from just before send (or encode for the ceiling control) until the complete echo is
  validated. Concurrent arms open `--connections` fresh connections as tasks on one shared
  executor with `--workers` carrier lanes; both pinned and ordinary connection tasks and their
  children stay on the carrier lane where they start, discard `--warmup` validated echoes per
  connection, then run `--messages` messages per connection in batches of at most `--in-flight` sends
  followed by their receives, validating every echo byte for byte and closing cleanly;
  per-message latency is measured from just before its send until its echo is validated,
  percentiles are over all per-message samples across the connections, throughput counts the
  total `connections × messages` over the elapsed time from the earliest first send start to the
  latest last echo completion. Percentiles are nearest-rank p50 and p99. The first field of
  `/proc/loadavg` is read immediately before and after every measured arm pass.

  Failures: a payload mismatch, a transport or protocol refusal, an unexpected message shape, or
  an arm pass that does not complete within its bounded timeout is a named failure and a nonzero
  exit. The figures are workstation development-loop baselines; canonical figures come from the
  leased reference gcloud instance.
-/
import Http.Value
import Http.WebSocket.Frame
import Http.WebSocket.Message
import LeanIn.Net.BufReader
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Time
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import TransportLeanin.Config
import WebSocketLeanin

open Http

namespace WebSocketBench

/-- The declared payload sizes: four small NATS-like sizes and one above the 16-bit payload
length field and the 65,536-octet transport receive chunk. -/
def armSizes : Array Nat := #[16, 64, 256, 512, 65536]

/-- The bare client transport kinds compared on the upgrade and message arms. -/
def clientKindName : TransportLeanin.ClientKind → String
  | .pinned => "pinned"
  | .ordinary => "ordinary"

/-- One declared benchmark arm. -/
inductive Arm where
  | upgrade (kind : TransportLeanin.ClientKind)
  | message (kind : TransportLeanin.ClientKind) (size : Nat)
  | concurrent (kind : TransportLeanin.ClientKind) (size : Nat)
  | socket (size : Nat)
  | ceiling (size : Nat)
deriving Repr, BEq

def Arm.name : Arm → String
  | .upgrade kind => s!"upgrade-{clientKindName kind}"
  | .message kind size => s!"{clientKindName kind}-{size}"
  | .concurrent kind size => s!"concurrent-{clientKindName kind}-{size}"
  | .socket size => s!"socket-{size}"
  | .ceiling size => s!"ceiling-{size}"

/-- Every declared arm, in declared measurement order. -/
def declaredArms : Array Arm :=
  #[.upgrade .pinned,
    .upgrade .ordinary,
    .message .pinned 16,
    .message .ordinary 16,
    .message .pinned 64,
    .message .ordinary 64,
    .message .pinned 256,
    .message .ordinary 256,
    .message .pinned 512,
    .message .ordinary 512,
    .message .pinned 65536,
    .message .ordinary 65536,
    .concurrent .pinned 16,
    .concurrent .ordinary 16,
    .concurrent .pinned 64,
    .concurrent .ordinary 64,
    .concurrent .pinned 256,
    .concurrent .ordinary 256,
    .concurrent .pinned 512,
    .concurrent .ordinary 512,
    .concurrent .pinned 65536,
    .concurrent .ordinary 65536,
    .socket 16,
    .socket 64,
    .socket 256,
    .socket 512,
    .socket 65536,
    .ceiling 16,
    .ceiling 64,
    .ceiling 256,
    .ceiling 512,
    .ceiling 65536]

/-- The declared sizes as printed in the metadata line. -/
def sizesText : String := String.intercalate " " (armSizes.toList.map toString)

/-- The declared arm names as printed in the metadata line. -/
def armsText : String :=
  String.intercalate " " (declaredArms.toList.map Arm.name)

/-- Bounded wait for one arm pass or validation pass, in milliseconds. -/
def passTimeoutMs : Nat := 30000

/-! ## Command line -/

structure Options where
  port : Nat
  ceilingPort : Nat
  rounds : Nat := 3
  messages : Nat := 500
  upgrades : Nat := 100
  warmup : Nat := 20
  connections : Nat := 4
  inFlight : Nat := 4
  workers : Nat := 4

def usage : String :=
  "usage: bench-websocket --port <n> --ceiling-port <n> [--rounds N] [--messages N] [--upgrades N] [--warmup N] [--connections N] [--in-flight N] [--workers N]"

private def parseNatural (flag value : String) : IO Nat := do
  match value.toNat? with
  | some n => pure n
  | none =>
      throw (IO.userError
        s!"{flag} expects a natural number, got {reprStr value}")

private def parseArgsAux (args : List String) (port? : Option Nat)
    (ceilingPort? : Option Nat) (rounds : Nat) (messages : Nat) (upgrades : Nat)
    (warmup : Nat) (connections : Nat) (inFlight : Nat) (workers : Nat) : IO Options := do
  match args with
  | [] =>
      match port?, ceilingPort? with
      | some port, some ceilingPort =>
          pure
            { port := port, ceilingPort := ceilingPort, rounds := rounds,
              messages := messages, upgrades := upgrades, warmup := warmup,
              connections := connections, inFlight := inFlight, workers := workers }
      | none, _ => throw (IO.userError s!"--port is required\n{usage}")
      | _, none => throw (IO.userError s!"--ceiling-port is required\n{usage}")
  | "--port" :: value :: rest => do
      let port ← parseNatural "--port" value
      parseArgsAux rest (some port) ceilingPort? rounds messages upgrades warmup
        connections inFlight workers
  | "--ceiling-port" :: value :: rest => do
      let ceilingPort ← parseNatural "--ceiling-port" value
      parseArgsAux rest port? (some ceilingPort) rounds messages upgrades warmup
        connections inFlight workers
  | "--rounds" :: value :: rest => do
      let rounds ← parseNatural "--rounds" value
      parseArgsAux rest port? ceilingPort? rounds messages upgrades warmup
        connections inFlight workers
  | "--messages" :: value :: rest => do
      let messages ← parseNatural "--messages" value
      parseArgsAux rest port? ceilingPort? rounds messages upgrades warmup
        connections inFlight workers
  | "--upgrades" :: value :: rest => do
      let upgrades ← parseNatural "--upgrades" value
      parseArgsAux rest port? ceilingPort? rounds messages upgrades warmup
        connections inFlight workers
  | "--warmup" :: value :: rest => do
      let warmup ← parseNatural "--warmup" value
      parseArgsAux rest port? ceilingPort? rounds messages upgrades warmup
        connections inFlight workers
  | "--connections" :: value :: rest => do
      let connections ← parseNatural "--connections" value
      parseArgsAux rest port? ceilingPort? rounds messages upgrades warmup
        connections inFlight workers
  | "--in-flight" :: value :: rest => do
      let inFlight ← parseNatural "--in-flight" value
      parseArgsAux rest port? ceilingPort? rounds messages upgrades warmup
        connections inFlight workers
  | "--workers" :: value :: rest => do
      let workers ← parseNatural "--workers" value
      parseArgsAux rest port? ceilingPort? rounds messages upgrades warmup
        connections inFlight workers
  | arg :: _ =>
      throw (IO.userError
        s!"missing value or unexpected argument {reprStr arg}\n{usage}")

private def validatePort (flag : String) (port : Nat) : IO Unit := do
  if port == 0 || port > 65535 then
    throw (IO.userError s!"{flag} expects a port in 1..65535, got {port}")

def parseArgs (args : List String) : IO Options := do
  let options ← parseArgsAux args none none 3 500 100 20 4 4 4
  validatePort "--port" options.port
  validatePort "--ceiling-port" options.ceilingPort
  if options.rounds < 2 then
    throw (IO.userError s!"--rounds must be at least 2, got {options.rounds}")
  if options.messages == 0 then
    throw (IO.userError "--messages expects a positive integer, got 0")
  if options.upgrades == 0 then
    throw (IO.userError "--upgrades expects a positive integer, got 0")
  if options.connections == 0 then
    throw (IO.userError "--connections expects a positive integer, got 0")
  if options.inFlight == 0 then
    throw (IO.userError "--in-flight expects a positive integer, got 0")
  if options.workers == 0 then
    throw (IO.userError "--workers expects a positive integer, got 0")
  pure options

/-! ## Output formatting -/

private def padLeft2 (n : Nat) : String :=
  let text := toString n
  if text.length >= 2 then text else "0" ++ text

private def padLeft3 (n : Nat) : String :=
  let text := toString n
  if text.length >= 3 then text
  else if text.length == 2 then "0" ++ text
  else if text.length == 1 then "00" ++ text
  else text

/-- A rate as a decimal number with two fractional digits. -/
def formatRate (count durationNanos : Nat) : String :=
  if durationNanos == 0 then
    "0.00"
  else
    let scaled := (count * 1_000_000_000 * 100) / durationNanos
    s!"{scaled / 100}.{padLeft2 (scaled % 100)}"

/-- A nanosecond duration as a decimal number with a unit: ns, us, ms, or s. -/
def formatLatencyNanos (nanos : Nat) : String :=
  if nanos < 1000 then
    s!"{nanos}ns"
  else if nanos < 1_000_000 then
    s!"{nanos / 1000}.{padLeft3 (nanos % 1000)}us"
  else if nanos < 1_000_000_000 then
    let millis := nanos / 1_000_000
    let fraction := (nanos % 1_000_000) / 1000
    s!"{millis}.{padLeft3 fraction}ms"
  else
    let seconds := nanos / 1_000_000_000
    let fraction := (nanos % 1_000_000_000) / 1_000_000
    s!"{seconds}.{padLeft3 fraction}s"

/-- Nearest-rank percentile over an ascending-sorted array of nanosecond samples. -/
def percentile (sorted : Array Nat) (percent : Nat) : Nat :=
  if sorted.isEmpty then
    0
  else
    let n := sorted.size
    let rank := (percent * n + 99) / 100
    let index := if rank == 0 then 0 else rank - 1
    sorted[index.min (n - 1)]!

private def printLine (line : String) : IO Unit := do
  IO.println line
  (← IO.getStdout).flush

/-! ## Host and repository metadata -/

/-- Run a metadata command and return the trimmed first line of its stdout, reporting a nonzero
exit status or empty output as a named failure. -/
def runMetaCommand (label cmd : String) (args : Array String) : IO String := do
  let output ←
    try
      IO.Process.output { cmd := cmd, args := args }
    catch error =>
      throw (IO.userError s!"{label}: could not run {cmd}: {error}")
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: {cmd} exited {output.exitCode}: {output.stderr.trimAscii.toString}")
  let trimmed :=
    match output.stdout.splitOn "\n" with
    | line :: _ => line.trimAscii.toString
    | [] => ""
  if trimmed.isEmpty then
    throw (IO.userError s!"{label}: {cmd} printed no output line")
  pure trimmed

private def readCpuModel : IO String := do
  let output ← IO.Process.output { cmd := "lscpu", args := #[] }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"cpu_model: lscpu exited {output.exitCode}: {output.stderr.trimAscii.toString}")
  match output.stdout.splitOn "\n" |>.find? (fun line => line.startsWith "Model name:") with
  | some line =>
      let value := (line.drop "Model name:".length).trimAscii.toString
      pure (if value.isEmpty then "unknown" else value)
  | none => pure "unknown"

private def readGovernor : IO String := do
  let path : System.FilePath := "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"
  if ← System.FilePath.pathExists path then
    let value := (← IO.FS.readFile path).trimAscii.toString
    pure (if value.isEmpty then "unknown" else value)
  else
    pure "unknown"

private def readLoadField : IO String := do
  let text := (← IO.FS.readFile ("/proc/loadavg" : System.FilePath)).trimAscii.toString
  match (text.splitOn " ").find? (fun field => !field.isEmpty) with
  | some field => pure field
  | none => throw (IO.userError "could not read the first field of /proc/loadavg")

/-! ## Error-channel lifts -/

private def liftIO {α : Type} (action : IO α) : LeanIn.Task.EAsync String α :=
  ⟨fun k ctx => do
    let result : Except String α ←
      try
        pure (.ok (← action))
      catch error =>
        pure (.error s!"{error}")
    k result ctx⟩

private def liftIOError {α : Type} (action : LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync String α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error s!"{error}") ctx') ctx⟩

private def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

private def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync String α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (netErrorText error)) ctx') ctx⟩

private def liftWebSocket {α : Type} (action : WebSocketLeanin.EA α) :
    LeanIn.Task.EAsync String α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (WebSocketLeanin.Error.toString error)) ctx') ctx⟩

private def liftStream {α : Type} (action : LeanIn.Task.EAsync WebSocketLeanin.StreamError α) :
    LeanIn.Task.EAsync String α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (WebSocketLeanin.StreamError.toString error)) ctx') ctx⟩

/-! ## Bounded arm execution on a fresh carrier loop -/

/-- Run one arm program on a fresh carrier loop and executor, bounded by `timeoutMs`. The
program's error channel is `String`; a timeout or a raised `IO.Error` is a named failure. -/
def runBoundedProgram {α : Type} (label : String) (timeoutMs : Nat)
    (program : LeanIn.Task.EAsync String α) : IO α := do
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let hooks ← LeanIn.Runtime.Hooks.new
    let clock := LeanIn.Runtime.Clock.live hooks
    let timeout := Std.Time.Millisecond.Offset.ofNat timeoutMs
    let wrapped : LeanIn.Task.Async (Option (Except String α)) :=
      LeanIn.Runtime.Time.withTimeout clock timeout program
    let outcome : Except IO.Error (Option (Except String α)) ←
      try
        pure (.ok (← LeanIn.Runtime.runOn lp executor wrapped))
      catch error =>
        pure (.error error)
    executor.stop
    match outcome with
    | .error error => throw (IO.userError s!"{label}: the pass raised {error}")
    | .ok none => throw (IO.userError s!"{label}: timed out after {timeoutMs}ms")
    | .ok (some (.error detail)) => throw (IO.userError s!"{label}: {detail}")
    | .ok (some (.ok value)) => pure value

/-- Run one concurrent arm program on a shared executor with `workers` dedicated carrier lanes and
executor workers, bounded by `timeoutMs`. Unlike `runBoundedProgram`, every carrier owns its own
carrier loop and the connection tasks share the one executor. A timeout or a raised `IO.Error` is
a named failure. -/
def runBoundedConcurrentProgram {α : Type} (label : String) (timeoutMs : Nat) (workers : Nat)
    (program : LeanIn.Task.EAsync String α) : IO α := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 workers
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let timeout := Std.Time.Millisecond.Offset.ofNat timeoutMs
  let wrapped : LeanIn.Task.Async (Option (Except String α)) :=
    LeanIn.Runtime.Time.withTimeout clock timeout program
  let outcome : Except IO.Error (Option (Except String α)) ←
    try
      let (_, result) ← LeanIn.Runtime.runCarriers executor workers wrapped
      pure (.ok result)
    catch error =>
      pure (.error error)
  executor.stop
  match outcome with
  | .error error => throw (IO.userError s!"{label}: the pass raised {error}")
  | .ok none => throw (IO.userError s!"{label}: timed out after {timeoutMs}ms")
  | .ok (some (.error detail)) => throw (IO.userError s!"{label}: {detail}")
  | .ok (some (.ok value)) => pure value

/-! ## Fixed payloads and measurements -/

/-- A deterministic payload of exactly `size` octets; octet `i` is `(31*i + 7) mod 256`. -/
def payloadFor (size : Nat) : ByteArray :=
  ByteArray.mk (Array.ofFn (fun (i : Fin size) =>
    UInt8.ofNat ((i.val * 31 + 7) % 256)))

structure UpgradeResult where
  upgrades : Nat
  p50Nanos : Nat
  p99Nanos : Nat

structure EchoResult where
  messages : Nat
  durationNanos : Nat
  p50Nanos : Nat
  p99Nanos : Nat

private def summariseEcho (messages : Nat) (start done : Nat) (latencies : Array Nat) :
    EchoResult :=
  let sorted := latencies.qsort (fun a b => a < b)
  { messages := messages
    durationNanos := done - start
    p50Nanos := percentile sorted 50
    p99Nanos := percentile sorted 99 }

private def wsClientConfig (kind : TransportLeanin.ClientKind) : WebSocketLeanin.Config :=
  { transport := { clientKind := kind } }

private def wsUrl (port : Nat) : String := s!"ws://127.0.0.1:{port}/"

/-! ## Upgrade arms -/

/-- Fresh-connection upgrade latency pass: optional discard warmup connections, then `upgrades`
measured connections, each closed cleanly after its connect latency is recorded. -/
def upgradePassProgram (kind : TransportLeanin.ClientKind) (port : Nat)
    (warmupConnections upgrades : Nat) : LeanIn.Task.EAsync String UpgradeResult := do
  let hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let controls ← liftIO (TransportLeanin.Controls.withoutStop hooks clock)
  let config := wsClientConfig kind
  let url := wsUrl port
  for _ in [0:warmupConnections] do
    let client ← liftWebSocket (WebSocketLeanin.connect config url controls)
    liftWebSocket (WebSocketLeanin.close client)
  let mut latencies : Array Nat := #[]
  for _ in [0:upgrades] do
    let start ← liftIO IO.monoNanosNow
    let client ← liftWebSocket (WebSocketLeanin.connect config url controls)
    let doneAt ← liftIO IO.monoNanosNow
    latencies := latencies.push (doneAt - start)
    liftWebSocket (WebSocketLeanin.close client)
  let sorted := latencies.qsort (fun a b => a < b)
  pure
    { upgrades := upgrades
      p50Nanos := percentile sorted 50
      p99Nanos := percentile sorted 99 }

/-! ## Message arms -/

private def checkEcho (expected : ByteArray) (received : Option WebSocketLeanin.Message)
    (label : String) : LeanIn.Task.EAsync String Unit := do
  match received with
  | some (.binary value) =>
      if value == expected then
        pure ()
      else
        throw s!"{label}: echoed payload of {value.size} octets does not match the sent {expected.size}-octet payload"
  | some (.text _) =>
      throw s!"{label}: received a text message instead of a binary echo"
  | some (.close _ _) =>
      throw s!"{label}: received a close frame instead of a binary echo"
  | none =>
      throw s!"{label}: receive returned no message before the echo arrived"

/-- Message echo pass over one fresh connection: connect, discard `warmup` validated echoes,
then run `messages` sequential one-in-flight echoes and close cleanly. -/
def messagePassProgram (kind : TransportLeanin.ClientKind) (port size warmup messages : Nat) :
    LeanIn.Task.EAsync String EchoResult := do
  let payload := payloadFor size
  let hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let controls ← liftIO (TransportLeanin.Controls.withoutStop hooks clock)
  let config := wsClientConfig kind
  let url := wsUrl port
  let client ← liftWebSocket (WebSocketLeanin.connect config url controls)
  for index in [0:warmup] do
    liftWebSocket (WebSocketLeanin.sendBinary client payload)
    let received ← liftWebSocket (WebSocketLeanin.receive? client)
    checkEcho payload received s!"warmup {index}"
  let mut latencies : Array Nat := #[]
  let mut firstStart : Option Nat := none
  let mut lastDone : Nat := 0
  for index in [0:messages] do
    let start ← liftIO IO.monoNanosNow
    liftWebSocket (WebSocketLeanin.sendBinary client payload)
    let received ← liftWebSocket (WebSocketLeanin.receive? client)
    checkEcho payload received s!"message {index}"
    let doneAt ← liftIO IO.monoNanosNow
    latencies := latencies.push (doneAt - start)
    if firstStart.isNone then
      firstStart := some start
    lastDone := doneAt
  liftWebSocket (WebSocketLeanin.close client)
  match firstStart with
  | some start => pure (summariseEcho messages start lastDone latencies)
  | none => throw "the message loop recorded no samples"

/-! ## Concurrent message arms -/

structure ConnectionResult where
  latencies : Array Nat
  firstStart : Nat
  lastDone : Nat

structure ConcurrentResult where
  connections : Nat
  messages : Nat
  durationNanos : Nat
  p50Nanos : Nat
  p99Nanos : Nat

/-- One connection task of a concurrent arm: its own hooks, clock, and controls; connect on the
transport kind; discard `warmup` validated echoes; run `messages` timed messages in batches of
at most `inFlight` sends followed by their receives, validating each echo in send order; and
close cleanly. -/
private def concurrentConnectionProgram (kind : TransportLeanin.ClientKind)
    (port size warmup messages inFlight : Nat) :
    LeanIn.Task.EAsync String ConnectionResult := do
  let payload := payloadFor size
  let hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let controls ← liftIO (TransportLeanin.Controls.withoutStop hooks clock)
  let config := wsClientConfig kind
  let url := wsUrl port
  let client ← liftWebSocket (WebSocketLeanin.connect config url controls)
  for warmupIndex in [0:warmup] do
    liftWebSocket (WebSocketLeanin.sendBinary client payload)
    let received ← liftWebSocket (WebSocketLeanin.receive? client)
    checkEcho payload received s!"warmup {warmupIndex}"
  let mut latencies : Array Nat := #[]
  let mut firstStart : Option Nat := none
  let mut lastDone : Nat := 0
  let batches := (messages + inFlight - 1) / inFlight
  for batch in [0:batches] do
    let offset := batch * inFlight
    let batchLen := min inFlight (messages - offset)
    let mut starts : Array Nat := #[]
    for _ in [0:batchLen] do
      let start ← liftIO IO.monoNanosNow
      liftWebSocket (WebSocketLeanin.sendBinary client payload)
      starts := starts.push start
    for j in [0:batchLen] do
      let received ← liftWebSocket (WebSocketLeanin.receive? client)
      checkEcho payload received s!"message {offset + j}"
      let doneAt ← liftIO IO.monoNanosNow
      let start := starts[j]!
      latencies := latencies.push (doneAt - start)
      if firstStart.isNone then
        firstStart := some start
      lastDone := doneAt
  liftWebSocket (WebSocketLeanin.close client)
  match firstStart with
  | some start =>
      pure { latencies := latencies, firstStart := start, lastDone := lastDone }
  | none => throw "the message loop recorded no samples"

/-- Rebase a connection task's context onto its recorded owner lane: every route the task and its
children push through uses the runtime's registered owner route for the current firing identity's
normalized worker index, so pinned owner checks hold and ordinary transport operations stay on
the lane their carrier loop belongs to. A context with no recorded owner route keeps its context
unchanged; the caller's original four routing fields are restored for the outer continuation. -/
private def onOwnerLane {ε α : Type} (program : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.EAsync ε α :=
  ⟨fun k ctx =>
    match ctx.ownerWake, ctx.currentOwnerLane? with
    | some table, some (_, index) =>
        let admission := table index
        let push : LeanIn.Task.Item → BaseIO Unit := fun item => do
          let _ ← admission item
          pure ()
        program.step (fun result ctx' => do
          let restored : LeanIn.Task.Ctx :=
            { ctx' with
                resume := ctx.resume
                routeAt := ctx.routeAt
                resumeShared := ctx.resumeShared
                resumeSharedAdmission := ctx.resumeSharedAdmission }
          k result restored)
          { ctx with
              resume := push
              routeAt := fun _ => push
              resumeShared := push
              resumeSharedAdmission := some admission }
    | _, _ => program.step k ctx⟩

/-- Concurrent message pass over `connections` fresh connections spawned as tasks on the current
executor's shared worker lanes. Each connection warms up and runs its own batched message loop,
validated byte for byte; all handles are awaited so every connection settles, and the result's
elapsed time spans the earliest first send start to the latest last echo completion with
percentiles over every connection's samples. -/
def concurrentPassProgram (kind : TransportLeanin.ClientKind)
    (port size warmup messages connections inFlight : Nat) :
    LeanIn.Task.EAsync String ConcurrentResult := do
  let taskProgram :=
    onOwnerLane
      (concurrentConnectionProgram kind port size warmup messages inFlight)
  let mut handles : Array (LeanIn.Task.Task (Except String ConnectionResult)) := #[]
  for _ in [0:connections] do
    let handle ← LeanIn.Task.MonadAsync.spawn taskProgram
    handles := handles.push handle
  let mut latencies : Array Nat := #[]
  let mut firstStart : Option Nat := none
  let mut lastDone : Nat := 0
  let mut failure : Option String := none
  let mut index := 0
  for handle in handles do
    let settled ← LeanIn.Task.EAsync.ofAsync
      (LeanIn.Task.Async.await handle)
    match settled with
    | .ok result =>
        latencies := latencies ++ result.latencies
        firstStart :=
          match firstStart with
          | none => some result.firstStart
          | some start => some (min start result.firstStart)
        lastDone := max lastDone result.lastDone
    | .error detail =>
        if failure.isNone then
          failure := some s!"connection {index}: {detail}"
    index := index + 1
  match failure with
  | some detail => throw detail
  | none =>
      match firstStart with
      | none => throw "the concurrent pass recorded no samples"
      | some start =>
          let total := connections * messages
          let sorted := latencies.qsort (fun a b => a < b)
          pure
            { connections := connections
              messages := total
              durationNanos := lastDone - start
              p50Nanos := percentile sorted 50
              p99Nanos := percentile sorted 99 }

/-! ## Socket-view arms -/

private def socketReadExact
    (reader : LeanIn.Net.BufReader WebSocketLeanin.StreamError WebSocketLeanin.Socket)
    (size : Nat) (label : String) : LeanIn.Task.EAsync String ByteArray := do
  match ← liftStream (LeanIn.Net.BufReader.read reader size.toUInt64) with
  | none =>
      throw s!"{label}: BufReader.read returned end of stream before {size} octets"
  | some bytes =>
      if bytes.size != size then
        throw s!"{label}: BufReader.read returned {bytes.size} octets, expected {size}"
      else
        pure bytes

/-- Byte-stream view pass over one fresh pinned connection: connect, wrap `Socket.stream` in a
`BufReader`, discard `warmup` validated echoes, then run `messages` sequential write/read
echoes of the exact payload size and close cleanly. -/
def socketPassProgram (port size warmup messages : Nat) :
    LeanIn.Task.EAsync String EchoResult := do
  let payload := payloadFor size
  let hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let controls ← liftIO (TransportLeanin.Controls.withoutStop hooks clock)
  let config := wsClientConfig .pinned
  let url := wsUrl port
  let sock ← liftStream (WebSocketLeanin.Socket.connect config url controls)
  let reader ← liftIO (BaseIO.toIO
    (LeanIn.Net.BufReader.create WebSocketLeanin.Socket.stream sock))
  let echoOnce (label : String) : LeanIn.Task.EAsync String Unit := do
    let written ← liftStream (WebSocketLeanin.Socket.write sock payload)
    if written != size then
      throw s!"{label}: Socket.write returned {written}, expected {size}"
    let echoed ← socketReadExact reader size label
    if echoed != payload then
      throw s!"{label}: read {echoed.size} octets that do not match the sent {size}-octet payload"
  for index in [0:warmup] do
    echoOnce s!"warmup {index}"
  let mut latencies : Array Nat := #[]
  let mut firstStart : Option Nat := none
  let mut lastDone : Nat := 0
  for index in [0:messages] do
    let start ← liftIO IO.monoNanosNow
    echoOnce s!"message {index}"
    let doneAt ← liftIO IO.monoNanosNow
    latencies := latencies.push (doneAt - start)
    if firstStart.isNone then
      firstStart := some start
    lastDone := doneAt
  liftStream (WebSocketLeanin.Socket.close sock)
  match firstStart with
  | some start => pure (summariseEcho messages start lastDone latencies)
  | none => throw "the socket loop recorded no samples"

/-! ## Raw TCP ceiling control arms -/

partial def ceilingReadExact (client : LeanIn.Net.Tcp.Client) (target : Nat)
    (acc : ByteArray) (label : String) : LeanIn.Task.EAsync String ByteArray := do
  if acc.size >= target then
    pure acc
  else
    let remaining := target - acc.size
    match ← liftIOError (LeanIn.Net.Tcp.recv client remaining.toUInt64) with
    | none =>
        throw s!"{label}: raw echo peer closed after {acc.size} of {target} octets"
    | some chunk =>
        if chunk.isEmpty then
          throw s!"{label}: raw echo peer returned an empty read"
        else
          let next := acc ++ chunk
          if next.size > target then
            throw s!"{label}: raw echo peer returned {next.size} octets, expected exactly {target}"
          else
            ceilingReadExact client target next label

/-- One raw TCP echo exchange: encode one masked client binary frame for `payload`, write it,
read exactly the encoded frame's octet count back, decode it as a server frame, and validate the
binary opcode, FIN, empty remainder, and payload bytes. -/
private def ceilingEchoOnce (client : LeanIn.Net.Tcp.Client) (payload : ByteArray)
    (label : String) : LeanIn.Task.EAsync String Unit := do
  let mask ← liftIO (IO.getRandomBytes 4)
  let frameBytes ←
    match Http.WebSocket.encode mask
        { fin := true, opcode := .binary, payload := payload } with
    | .error error => throw s!"{label}: client frame encode refused: {reprStr error}"
    | .ok bytes => pure bytes
  liftIOError (LeanIn.Net.Tcp.send client frameBytes)
  let received ← ceilingReadExact client frameBytes.size ByteArray.empty label
  match Http.WebSocket.decodeClient received with
  | .error error => throw s!"{label}: server frame decode refused: {reprStr error}"
  | .ok .incomplete =>
      throw s!"{label}: decoded an incomplete frame after {received.size} octets"
  | .ok (.complete frame rest) =>
      if !rest.isEmpty then
        throw s!"{label}: decoded frame left {rest.size} unconsumed octets"
      else if frame.fin != true || frame.opcode != .binary then
        throw s!"{label}: decoded a non-final or non-binary server frame"
      else if frame.payload != payload then
        throw s!"{label}: echoed payload of {frame.payload.size} octets does not match the sent {payload.size}-octet payload"
      else
        pure ()

/-- Load-generator ceiling control pass against the raw TCP octet echo peer: one fresh raw TCP
connection, discard `warmup` validated echoes, then run `messages` encode/write/read/decode
echoes and close cleanly. -/
def ceilingPassProgram (port size warmup messages : Nat) :
    LeanIn.Task.EAsync String EchoResult := do
  let payload := payloadFor size
  let address := LeanIn.Runtime.loopback port.toUInt16
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr address)
  for index in [0:warmup] do
    ceilingEchoOnce client payload s!"warmup {index}"
  let mut latencies : Array Nat := #[]
  let mut firstStart : Option Nat := none
  let mut lastDone : Nat := 0
  for index in [0:messages] do
    let start ← liftIO IO.monoNanosNow
    ceilingEchoOnce client payload s!"message {index}"
    let doneAt ← liftIO IO.monoNanosNow
    latencies := latencies.push (doneAt - start)
    if firstStart.isNone then
      firstStart := some start
    lastDone := doneAt
  liftIOError (LeanIn.Net.Tcp.close client)
  match firstStart with
  | some start => pure (summariseEcho messages start lastDone latencies)
  | none => throw "the ceiling loop recorded no samples"

/-! ## Validation and measurement -/

/-- Exercise one arm once and validate its echo before any measurement starts. -/
def validateArm (options : Options) (arm : Arm) : IO Unit := do
  let label := s!"validation {arm.name}"
  match arm with
  | .upgrade kind =>
      let result ←
        runBoundedProgram label passTimeoutMs
          (upgradePassProgram kind options.port 0 1)
      if result.upgrades != 1 then
        throw (IO.userError s!"{label}: recorded {result.upgrades} upgrades, expected 1")
  | .message kind size =>
      let result ←
        runBoundedProgram label passTimeoutMs
          (messagePassProgram kind options.port size 0 1)
      if result.messages != 1 then
        throw (IO.userError s!"{label}: recorded {result.messages} messages, expected 1")
  | .concurrent kind size =>
      let result ←
        runBoundedConcurrentProgram label passTimeoutMs options.workers
          (concurrentPassProgram kind options.port size 0 options.inFlight
            options.connections options.inFlight)
      let expected := options.connections * options.inFlight
      if result.messages != expected then
        throw (IO.userError
          s!"{label}: recorded {result.messages} messages, expected {expected}")
  | .socket size =>
      let result ←
        runBoundedProgram label passTimeoutMs
          (socketPassProgram options.port size 0 1)
      if result.messages != 1 then
        throw (IO.userError s!"{label}: recorded {result.messages} messages, expected 1")
  | .ceiling size =>
      let result ←
        runBoundedProgram label passTimeoutMs
          (ceilingPassProgram options.ceilingPort size 0 1)
      if result.messages != 1 then
        throw (IO.userError s!"{label}: recorded {result.messages} messages, expected 1")
  printLine s!"wsbench validation {arm.name}=ok"

/-- Run one measured arm pass in one round and print its keyed line. -/
def measureArm (options : Options) (round : Nat) (arm : Arm) : IO Unit := do
  let label := s!"arm {arm.name} round {round}"
  let loadBefore ← readLoadField
  match arm with
  | .upgrade kind =>
      let result ←
        runBoundedProgram label passTimeoutMs
          (upgradePassProgram kind options.port 1 options.upgrades)
      let loadAfter ← readLoadField
      printLine
        s!"wsbench upgrade arm={arm.name} round={round} upgrades={result.upgrades} p50={formatLatencyNanos result.p50Nanos} p99={formatLatencyNanos result.p99Nanos} load_before={loadBefore} load_after={loadAfter}"
  | .message kind size =>
      let result ←
        runBoundedProgram label passTimeoutMs
          (messagePassProgram kind options.port size options.warmup options.messages)
      let loadAfter ← readLoadField
      printLine
        s!"wsbench echo arm={arm.name} round={round} size={size} messages={result.messages} msgs_s={formatRate result.messages result.durationNanos} p50={formatLatencyNanos result.p50Nanos} p99={formatLatencyNanos result.p99Nanos} load_before={loadBefore} load_after={loadAfter} peer=h1-carrier-group-pinned-streaming-upgrade"
  | .concurrent kind size =>
      let result ←
        runBoundedConcurrentProgram label passTimeoutMs options.workers
          (concurrentPassProgram kind options.port size options.warmup
            options.messages options.connections options.inFlight)
      let loadAfter ← readLoadField
      printLine
        s!"wsbench concurrent arm={arm.name} round={round} size={size} connections={options.connections} in_flight={options.inFlight} messages={result.messages} msgs_s={formatRate result.messages result.durationNanos} p50={formatLatencyNanos result.p50Nanos} p99={formatLatencyNanos result.p99Nanos} load_before={loadBefore} load_after={loadAfter} peer=h1-carrier-group-pinned-streaming-upgrade"
  | .socket size =>
      let result ←
        runBoundedProgram label passTimeoutMs
          (socketPassProgram options.port size options.warmup options.messages)
      let loadAfter ← readLoadField
      printLine
        s!"wsbench socket arm={arm.name} round={round} size={size} messages={result.messages} msgs_s={formatRate result.messages result.durationNanos} p50={formatLatencyNanos result.p50Nanos} p99={formatLatencyNanos result.p99Nanos} load_before={loadBefore} load_after={loadAfter} peer=h1-carrier-group-pinned-streaming-upgrade"
  | .ceiling size =>
      let result ←
        runBoundedProgram label passTimeoutMs
          (ceilingPassProgram options.ceilingPort size options.warmup options.messages)
      let loadAfter ← readLoadField
      printLine
        s!"wsbench ceiling arm={arm.name} round={round} size={size} messages={result.messages} msgs_s={formatRate result.messages result.durationNanos} p50={formatLatencyNanos result.p50Nanos} p99={formatLatencyNanos result.p99Nanos} load_before={loadBefore} load_after={loadAfter} peer=raw-echo"

/-! ## Entry point -/

def run (options : Options) : IO UInt32 := do
  let timestamp ← runMetaCommand "timestamp" "date" #["-u", "+%Y-%m-%dT%H:%M:%SZ"]
  let leanVersion ← runMetaCommand "lean_version" "lean" #["--version"]
  let gitHead ← runMetaCommand "git_head" "git" #["rev-parse", "--short", "HEAD"]
  let unameOut ← runMetaCommand "uname" "uname" #["-sr"]
  let nproc ← runMetaCommand "nproc" "nproc" #[]
  let cpuModel ← readCpuModel
  let governor ← readGovernor
  printLine s!"wsbench-meta timestamp={timestamp}"
  printLine s!"wsbench-meta lean_version={leanVersion}"
  printLine s!"wsbench-meta git_head={gitHead}"
  printLine s!"wsbench-meta uname={unameOut}"
  printLine s!"wsbench-meta nproc={nproc}"
  printLine s!"wsbench-meta cpu_model={cpuModel}"
  printLine s!"wsbench-meta governor={governor}"
  printLine "wsbench-meta peer=bench-serving --mode h1-carrier-group-pinned-streaming-upgrade"
  printLine "wsbench-meta ceiling_peer=ws-ceiling-peer raw TCP octet echo on 127.0.0.1"
  printLine "wsbench-meta transport_modes=pinned ordinary"
  printLine s!"wsbench-meta sizes={sizesText}"
  printLine s!"wsbench-meta arms={armsText}"
  printLine s!"wsbench-meta rounds={options.rounds}"
  printLine s!"wsbench-meta messages={options.messages}"
  printLine s!"wsbench-meta upgrades={options.upgrades}"
  printLine s!"wsbench-meta warmup={options.warmup}"
  printLine s!"wsbench-meta connections={options.connections}"
  printLine s!"wsbench-meta in_flight={options.inFlight}"
  printLine s!"wsbench-meta workers={options.workers}"
  printLine "wsbench-meta concurrent_construction=one shared executor with worker lanes; each concurrent arm pass opens fresh connections as concurrent connection tasks on that executor, with both pinned and ordinary connection tasks bound to the carrier lane where they start, discards per-connection warmup echoes, runs each connection's message loop in batches of at most in_flight sends followed by receives with byte-for-byte echo validation, closes cleanly, and reports messages as the total connections x messages across all connections"
  printLine "wsbench-meta socket_path=WebSocketLeanin.Socket.connect + Socket.write + Socket.stream + LeanIn.Net.BufReader pinned"
  printLine "wsbench-meta ceiling_construction=raw TCP octet echo peer on 127.0.0.1; masked client binary frame encoded with Http.WebSocket.encode, written, exact echoed count read, decoded with Http.WebSocket.decodeClient and payload validated; no HTTP upgrade and no WebSocket server route"
  printLine "wsbench-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance"
  for arm in declaredArms do
    validateArm options arm
  for round in [1:(options.rounds + 1)] do
    for arm in declaredArms do
      measureArm options round arm
  LeanIn.Runtime.Io.stop
  pure 0

end WebSocketBench

open WebSocketBench

def main (args : List String) : IO UInt32 := do
  try
    let options ← parseArgs args
    let code ← run options
    (← IO.getStdout).flush
    (← IO.getStderr).flush
    IO.Process.exit code.toUInt8
  catch error =>
    IO.eprintln s!"bench-websocket: {error}"
    (← IO.getStderr).flush
    IO.Process.exit (1 : UInt8)

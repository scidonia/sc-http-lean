/-
  Loopback measurement and profiling driver for the public `TransportStd.Client` surface.

  Actor: a caller running this driver from the repository root against the `anchor-hyper`
  loopback peer at `127.0.0.1:<port>`.

  Boundary: public `TransportStd.Client.Client.new`/`run`/`close` calls, public `Http.*`
  request and body-source values, `/proc/self/stat` process CPU ticks, and the loopback wire
  traffic; no private client or connection state is named.

  Construction: `std-standalone` is a standalone client with a fixed serialized single
  HTTP/1.1 connection. The surface serves bodyless, small, upload and handshake (cold/reuse)
  workloads; streaming, duplex, subscription and backpressure are refused rather than
  reported. `upload` carries a driver-wrapped `BodySource`, so `openReader`/`next` call counts
  and durations are observable. `handshake` `cold` constructs a fresh `Client` per operation;
  `reuse` retains one client and its connection across requests.

  Modes:
    * `profile`: performs `--warmup-requests` warmup requests outside instrumentation, prints
      `READY` (flushed), waits for a `GO` line on stdin, runs exactly `--requests` measured
      operations, prints `DONE requests=<n> completed=<n> failed=<n> busy=<n>` (flushed), then
      waits for stdin EOF. The final `cinv-client` row is printed after EOF.
    * `timing`: runs fixed `--warmup-seconds` and `--measure-seconds` windows, prints the
      `cinv-client` row, then waits for stdin EOF.

  CPU: process CPU is read from `/proc/self/stat` utime+stime ticks (CLK_TCK=100):
  `pre_window_cpu_s` at measured-window start, `window_cpu_s` over the measured window, and
  `total_cpu_s` at measured-window end. Stage keys are always present; the HTTP/2 keys are 0
  because this surface is HTTP/1.1-only, `run_*` times buffered `run` calls (the body read is
  inside `run` and not publicly separable), and `source_*` reports the driver `BodySource`
  wrapper counts and durations.

  Exit status is nonzero when any measured or warmup operation failed. Measured values are
  recorded, never asserted.
-/
import TransportStd.Client
import Http.Client.Config
import Http.Client.Request
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Value
import Http.Wire.Types
import Std.Sync.Mutex

open Http

namespace ClientInvestigationStd

/-! ## Workload constants and deterministic bodies -/

def fixedBodySize : Nat := 200
def bodyPrefix : String := "sc-http-lean bench-serving fixed 200-byte response body "
def uploadSize : Nat := 4096
def uploadChunks : Nat := 8
def uploadChunkSize : Nat := uploadSize / uploadChunks
def patternMod : Nat := 251

def repeatedByte (n : Nat) (value : UInt8) : ByteArray :=
  ByteArray.mk (Array.replicate n value)

def patternBytes (len : Nat) : ByteArray :=
  ByteArray.mk ((Array.range len).map fun i => UInt8.ofNat (i % patternMod))

def fixedBody : ByteArray :=
  Id.run do
    let prefixBytes := bodyPrefix.toUTF8
    if prefixBytes.size >= fixedBodySize then
      return ByteArray.empty
    else
      return prefixBytes ++ repeatedByte (fixedBodySize - prefixBytes.size) (UInt8.ofNat 120)

def uploadBody : ByteArray := patternBytes uploadSize

/-! ## Formatting, CPU and statistics -/

def padLeft3 (n : Nat) : String :=
  Id.run do
    let text := toString n
    if text.length >= 3 then
      return text
    else
      match text.length with
      | 1 => return "00" ++ text
      | 2 => return "0" ++ text
      | _ => return text

def formatMillis3 (millis : Nat) : String :=
  s!"{millis / 1000}.{padLeft3 (millis % 1000)}"

def formatNanosSeconds3 (nanos : Nat) : String :=
  formatMillis3 ((nanos + 500000) / 1000000)

def formatRate3 (completed measureNanos : Nat) : String :=
  Id.run do
    if measureNanos == 0 then
      return "0.000"
    else
      let scaled := (completed * 1000000000000 + measureNanos / 2) / measureNanos
      return s!"{scaled / 1000}.{padLeft3 (scaled % 1000)}"

def percentile (sorted : Array Nat) (percent : Nat) : Nat :=
  Id.run do
    if sorted.isEmpty then
      return 0
    else
      let n := sorted.size
      let rank := (percent * n + 99) / 100
      let index := if rank == 0 then 0 else rank - 1
      return sorted[index.min (n - 1)]!

def parseSelfStatTicks (content : String) : Option Nat :=
  match content.splitOn ") " with
  | [] => none
  | parts =>
      let tail := parts.getLast!
      let fields := ((tail.splitOn " ").filter fun s => !s.isEmpty).toArray
      if fields.size < 13 then
        none
      else
        match fields[11]!.toNat?, fields[12]!.toNat? with
        | some userTicks, some systemTicks => some (userTicks + systemTicks)
        | _, _ => none

def readSelfCpuTicks : IO Nat := do
  let content ← IO.FS.readFile "/proc/self/stat"
  match parseSelfStatTicks content with
  | some ticks => pure ticks
  | none => throw (IO.userError "could not parse /proc/self/stat utime/stime ticks")

def formatCpuTicks (ticks : Nat) : String :=
  formatMillis3 (ticks * 10)

/-! ## Driver-owned body source instrumentation -/

structure SourceCounters where
  openCalls : Nat := 0
  nextCalls : Nat := 0
  openNs : Nat := 0
  nextNs : Nat := 0
deriving Inhabited

def SourceCounters.reset (mutex : Std.Mutex SourceCounters) : IO Unit :=
  mutex.atomically do
    set ({} : SourceCounters)

def SourceCounters.recordOpen (mutex : Std.Mutex SourceCounters) (nanos : Nat) : IO Unit :=
  mutex.atomically do
    let current ← get
    set { current with
      openCalls := current.openCalls + 1
      openNs := current.openNs + nanos }

def SourceCounters.recordNext (mutex : Std.Mutex SourceCounters) (nanos : Nat) : IO Unit :=
  mutex.atomically do
    let current ← get
    set { current with
      nextCalls := current.nextCalls + 1
      nextNs := current.nextNs + nanos }

def instrumentSource (mutex : Std.Mutex SourceCounters) (source : BodySource) : BodySource :=
  { length := source.length
    openReader := do
      let started ← IO.monoNanosNow
      let reader ← source.openReader
      let ended ← IO.monoNanosNow
      SourceCounters.recordOpen mutex (ended - started)
      pure { next := do
        let nextStarted ← IO.monoNanosNow
        let result ← reader.next
        let nextEnded ← IO.monoNanosNow
        SourceCounters.recordNext mutex (nextEnded - nextStarted)
        pure result } }

def uploadBodySource : BodySource :=
  { length := some uploadSize
    openReader := do
      let index ← IO.mkRef (0 : Nat)
      pure { next := do
        let i ← index.get
        index.set (i + 1)
        if i < uploadChunks then
          pure (.piece (uploadBody.extract (i * uploadChunkSize)
            ((i + 1) * uploadChunkSize)))
        else pure .end } }

/-! ## Operation outcomes and statistics -/

inductive OpOutcome where
  | ok
  | busy
  | failed (detail : String)

structure OpSample where
  outcome : OpOutcome := .ok
  runNs : Option Nat := none

structure WorkerStats where
  completed : Nat := 0
  failed : Nat := 0
  busy : Nat := 0
  samples : Array Nat := #[]
  runSamples : Array Nat := #[]
  runTotalNs : Nat := 0
  errors : Array String := #[]
deriving Inhabited

def appendErrors (left right : Array String) : Array String :=
  Id.run do
    let combined := left ++ right
    if combined.size <= 5 then return combined
    else return combined.extract 0 5

def WorkerStats.merge (left right : WorkerStats) : WorkerStats :=
  { completed := left.completed + right.completed
    failed := left.failed + right.failed
    busy := left.busy + right.busy
    samples := left.samples ++ right.samples
    runSamples := left.runSamples ++ right.runSamples
    runTotalNs := left.runTotalNs + right.runTotalNs
    errors := appendErrors left.errors right.errors }

def WorkerStats.attempted (stats : WorkerStats) : Nat :=
  stats.completed + stats.failed + stats.busy

def WorkerStats.record (stats : WorkerStats) (sample : OpSample)
    (counting : Bool) (latencyNanos : Nat) : WorkerStats :=
  match sample.outcome with
  | .ok =>
      if counting then
        let base := { stats with
          completed := stats.completed + 1
          samples := stats.samples.push latencyNanos }
        match sample.runNs with
        | some ns => { base with
            runSamples := base.runSamples.push ns
            runTotalNs := base.runTotalNs + ns }
        | none => base
      else stats
  | .busy =>
      { stats with busy := stats.busy + 1 }
  | .failed detail =>
      { stats with
          failed := stats.failed + 1
          errors := if stats.errors.size < 5 then stats.errors.push detail
                    else stats.errors }

/-! ## Response validation -/

def headerOf? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def checkContentLength (expected : Nat) (headers : Array Header) : Option String :=
  match headerOf? headers "content-length" with
  | none => none
  | some raw =>
      match raw.toNat? with
      | some value =>
          if value == expected then none
          else some s!"content-length {value} != expected body length {expected}"
      | none => some s!"invalid content-length {reprStr raw}"

def checkResponse (label : String) (expected : ByteArray) (response : Response) : OpOutcome :=
  if response.status.code != 200 then
    .failed s!"{label}: unexpected status {response.status.code}"
  else
    match checkContentLength expected.size response.headers with
    | some detail => .failed s!"{label}: {detail}"
    | none =>
        if response.body == expected then .ok
        else
          .failed s!"{label}: body length {response.body.size} != expected {expected.size}"

def mergeClose (primary : OpOutcome) (closeDetail? : Option String) : OpOutcome :=
  match primary, closeDetail? with
  | .failed detail, _ => .failed detail
  | .busy, some detail => .failed detail
  | .busy, none => .busy
  | .ok, some detail => .failed detail
  | .ok, none => .ok

/-! ## Request construction -/

def loopbackUrl (port : Nat) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }

def buildRequest (port : Nat) (workload : String)
    (sourceMutex : Std.Mutex SourceCounters) : IO Request := do
  let builder := Http.Client.RequestBuilder.new (loopbackUrl port)
  match workload with
  | "bodyless" | "small" | "handshake" => pure builder.build
  | "upload" =>
      let source := instrumentSource sourceMutex uploadBodySource
      pure ((builder.withMethod .post).withBodySource source).build
  | other =>
      throw (IO.userError s!"workload {reprStr other} is not applicable to TransportStd standalone")

def expectedBodyFor (workload : String) : ByteArray :=
  match workload with
  | "bodyless" | "handshake" => ByteArray.empty
  | "small" | "upload" => fixedBody
  | _ => ByteArray.empty

/-! ## Options, plan and row -/

structure Options where
  mode : String := ""
  execution : String := "interpreted"
  arm : String := ""
  port : Nat := 0
  protocol : String := ""
  workload : String := ""
  workers : Nat := 0
  maxConnections : String := ""
  m : Nat := 0
  concurrency : Nat := 0
  handshake : String := ""
  warmupMillis : Nat := 2000
  measureMillis : Nat := 5000
  clients : Nat := 0
  pendingLimit : Nat := 0
  requests : Nat := 0
  warmupRequests : Nat := 0
  metered : Bool := false
  help : Bool := false

structure Plan where
  mode : String := ""
  execution : String := "interpreted"
  arm : String := ""
  port : Nat := 0
  protocol : String := "h1"
  workload : String := ""
  handshake : String := "none"
  workers : Nat := 1
  declaredWorkers : Nat := 1
  maxConnectionsLabel : String := "1"
  m : Nat := 1
  concurrency : Nat := 1
  pendingLimit : Nat := 0
  warmupMillis : Nat := 0
  measureMillis : Nat := 0
  warmupNanos : Nat := 0
  measureNanos : Nat := 0
  requests : Nat := 0
  warmupRequests : Nat := 0

def usage : String :=
  "usage: Driver.lean --mode <profile|timing> --execution <interpreted|native> --arm std-standalone --port <n> --protocol h1 --workload <bodyless|small|upload|handshake> [--workers 1] [--max-connections 1] [--m 1] [--concurrency <n>] [--handshake <cold|reuse|none>] [--requests <n>] [--warmup-requests <n>] [--warmup-seconds <s>] [--measure-seconds <s>] [--clients 1] [--pending-limit <n>] [--help]"

private def parseNatural (flag value : String) : IO Nat := do
  match value.toNat? with
  | some n => pure n
  | none => throw (IO.userError s!"{flag} expects a natural number, got {reprStr value}")

private def digitsOnly (text : String) : Bool :=
  !text.isEmpty && text.toList.all fun c => c >= '0' && c <= '9'

def parseSecondsMillis (flag value : String) : IO Nat := do
  match value.splitOn "." with
  | [whole] =>
      if !digitsOnly whole then
        throw (IO.userError s!"{flag} expects seconds, got {reprStr value}")
      match whole.toNat? with
      | some n => pure (n * 1000)
      | none => throw (IO.userError s!"{flag} expects seconds, got {reprStr value}")
  | [whole, frac] =>
      if !digitsOnly whole || !digitsOnly frac || frac.length > 3 then
        throw (IO.userError s!"{flag} expects seconds with at most three decimals, got {reprStr value}")
      match whole.toNat?, frac.toNat? with
      | some w, some f =>
          let scale := match frac.length with | 1 => 100 | 2 => 10 | _ => 1
          pure (w * 1000 + f * scale)
      | _, _ => throw (IO.userError s!"{flag} expects seconds, got {reprStr value}")
  | _ => throw (IO.userError s!"{flag} expects seconds, got {reprStr value}")

private def parseArgsAux (args : List String) (options : Options) : IO Options := do
  match args with
  | [] => pure options
  | "--help" :: rest => parseArgsAux rest { options with help := true }
  | "-h" :: rest => parseArgsAux rest { options with help := true }
  | "--mode" :: value :: rest => parseArgsAux rest { options with mode := value }
  | "--execution" :: value :: rest => parseArgsAux rest { options with execution := value }
  | "--arm" :: value :: rest => parseArgsAux rest { options with arm := value }
  | "--port" :: value :: rest => do
      let port ← parseNatural "--port" value
      parseArgsAux rest { options with port := port }
  | "--protocol" :: value :: rest => parseArgsAux rest { options with protocol := value }
  | "--workload" :: value :: rest => parseArgsAux rest { options with workload := value }
  | "--workers" :: value :: rest => do
      let workers ← parseNatural "--workers" value
      parseArgsAux rest { options with workers := workers }
  | "--max-connections" :: value :: rest =>
      parseArgsAux rest { options with maxConnections := value }
  | "--m" :: value :: rest => do
      let m ← parseNatural "--m" value
      parseArgsAux rest { options with m := m }
  | "--concurrency" :: value :: rest => do
      let concurrency ← parseNatural "--concurrency" value
      parseArgsAux rest { options with concurrency := concurrency }
  | "--handshake" :: value :: rest => parseArgsAux rest { options with handshake := value }
  | "--warmup-seconds" :: value :: rest => do
      let millis ← parseSecondsMillis "--warmup-seconds" value
      parseArgsAux rest { options with warmupMillis := millis }
  | "--measure-seconds" :: value :: rest => do
      let millis ← parseSecondsMillis "--measure-seconds" value
      parseArgsAux rest { options with measureMillis := millis }
  | "--clients" :: value :: rest => do
      let clients ← parseNatural "--clients" value
      parseArgsAux rest { options with clients := clients }
  | "--pending-limit" :: value :: rest => do
      let pendingLimit ← parseNatural "--pending-limit" value
      parseArgsAux rest { options with pendingLimit := pendingLimit }
  | "--requests" :: value :: rest => do
      let requests ← parseNatural "--requests" value
      parseArgsAux rest { options with requests := requests }
  | "--warmup-requests" :: value :: rest => do
      let warmupRequests ← parseNatural "--warmup-requests" value
      parseArgsAux rest { options with warmupRequests := warmupRequests }
  | "--metered" :: rest => parseArgsAux rest { options with metered := true }
  | flag :: _ =>
      throw (IO.userError s!"unexpected argument {reprStr flag}\n{usage}")

def resolvePlan (options : Options) : IO Plan := do
  if options.help then
    pure {}
  else do
    if options.mode != "profile" && options.mode != "timing" then
      throw (IO.userError s!"--mode expects profile or timing, got {reprStr options.mode}\n{usage}")
    if options.execution != "interpreted" && options.execution != "native" then
      throw (IO.userError s!"--execution expects interpreted or native, got {reprStr options.execution}\n{usage}")
    if options.arm != "std-standalone" then
      throw (IO.userError s!"--arm expects std-standalone, got {reprStr options.arm}\n{usage}")
    if options.port == 0 || options.port > 65535 then
      throw (IO.userError s!"--port expects a port in 1..65535, got {options.port}")
    if options.protocol != "h1" then
      throw (IO.userError s!"TransportStd standalone plans HTTP/1.1 only; --protocol expects h1, got {reprStr options.protocol}")
    match options.workload with
    | "bodyless" | "small" | "upload" | "handshake" => pure ()
    | "streaming" | "duplex" | "subscription" | "backpressure" =>
        throw (IO.userError s!"--workload {options.workload} is not applicable to TransportStd standalone (no streaming or source-body route)")
    | other => throw (IO.userError s!"unknown workload {reprStr other}\n{usage}")
    let handshake ←
      match options.workload, options.handshake with
      | "handshake", "" => pure "cold"
      | "handshake", "cold" => pure "cold"
      | "handshake", "reuse" => pure "reuse"
      | "handshake", other =>
          throw (IO.userError s!"--workload handshake requires --handshake cold|reuse, got {reprStr other}")
      | _, "" => pure "none"
      | _, "none" => pure "none"
      | _, other =>
          throw (IO.userError s!"--handshake {reprStr other} applies only to --workload handshake")
    let workers ←
      if options.workers == 0 || options.workers == 1 then pure 1
      else throw (IO.userError "--workers for std-standalone must be 1")
    let maxLabel ←
      match options.maxConnections with
      | "" | "1" | "default" => pure "1"
      | other =>
          throw (IO.userError s!"std-standalone is fixed at --max-connections 1, got {reprStr other}")
    if options.m != 0 && options.m != 1 then
      throw (IO.userError "--m for std-standalone must be 1")
    if options.concurrency == 0 then
      throw (IO.userError "--concurrency expects a positive integer")
    let pendingLimit :=
      if options.pendingLimit == 0 then max 64 options.concurrency
      else options.pendingLimit
    if pendingLimit < options.concurrency then
      throw (IO.userError s!"--pending-limit {pendingLimit} is below offered concurrency {options.concurrency}")
    if options.clients != 0 && options.clients != 1 then
      throw (IO.userError "--clients for std-standalone must be 1")
    if options.metered then
      throw (IO.userError "--metered is only available for LeanIn arms; TransportStd has no LeanIn executor")
    if options.mode == "profile" then
      if options.requests == 0 then
        throw (IO.userError "--requests must be positive in profile mode")
    else if options.measureMillis == 0 then
      throw (IO.userError "--measure-seconds must be positive in timing mode")
    let warmupNanos := options.warmupMillis * 1000000
    let measureNanos := options.measureMillis * 1000000
    pure {
      mode := options.mode
      execution := options.execution
      arm := "std-standalone"
      port := options.port
      protocol := "h1"
      workload := options.workload
      handshake := handshake
      workers := workers
      declaredWorkers := 1
      maxConnectionsLabel := maxLabel
      m := 1
      concurrency := options.concurrency
      pendingLimit := pendingLimit
      warmupMillis := options.warmupMillis
      measureMillis := options.measureMillis
      warmupNanos := warmupNanos
      measureNanos := measureNanos
      requests := options.requests
      warmupRequests := options.warmupRequests }

/-! ## Driving the standalone client -/

def makeConfig (port : Nat) : IO TransportStd.Client.Config := do
  match Http.Client.Origin.ofUrl? (loopbackUrl port) with
  | none => throw (IO.userError s!"loopback port {port} has no canonical origin")
  | some origin =>
      pure { destination := { origin := origin, protocol := .http1 } }

def runBuffered (client : TransportStd.Client.Client) (request : Request)
    (expected : ByteArray) (label : String) : IO OpOutcome := do
  match ← TransportStd.Client.Client.run client request with
  | .ok response => pure (checkResponse label expected response)
  | .error failure => pure (.failed s!"{label}: {reprStr failure}")

def reusedOperation (plan : Plan) (sourceMutex : Std.Mutex SourceCounters)
    (client : TransportStd.Client.Client) (_seq : Nat) : IO OpSample := do
  let request ← buildRequest plan.port plan.workload sourceMutex
  let started ← IO.monoNanosNow
  let outcome ← runBuffered client request (expectedBodyFor plan.workload) plan.workload
  let ended ← IO.monoNanosNow
  pure { outcome := outcome, runNs := some (ended - started) }

def coldHandshakeOperation (plan : Plan) (sourceMutex : Std.Mutex SourceCounters)
    (config : TransportStd.Client.Config) (_seq : Nat) : IO OpSample := do
  let request ← buildRequest plan.port "handshake" sourceMutex
  match ← TransportStd.Client.Client.new config with
  | .error error => pure { outcome := .failed s!"handshake cold Client.new: {reprStr error}" }
  | .ok client => do
      let started ← IO.monoNanosNow
      let outcome ← runBuffered client request ByteArray.empty "handshake cold"
      let ended ← IO.monoNanosNow
      let closeDetail? ←
        match ← TransportStd.Client.Client.close client with
        | none => pure (none : Option String)
        | some error => pure (some s!"handshake cold Client.close: {reprStr error}")
      pure { outcome := mergeClose outcome closeDetail?, runNs := some (ended - started) }

partial def exactLoop (op : Nat → IO OpSample) (target : Nat) (counting : Bool)
    (seq : Nat) (stats : WorkerStats) : IO WorkerStats := do
  if seq >= target then
    pure stats
  else do
    let started ← IO.monoNanosNow
    let sample ← op seq
    let ended ← IO.monoNanosNow
    exactLoop op target counting (seq + 1)
      (stats.record sample counting (ended - started))

partial def timedLoop (op : Nat → IO OpSample) (endNanos : Nat) (counting : Bool)
    (seq : Nat) (stats : WorkerStats) : IO WorkerStats := do
  let now ← IO.monoNanosNow
  if now >= endNanos then
    pure stats
  else do
    let started ← IO.monoNanosNow
    let sample ← op seq
    let ended ← IO.monoNanosNow
    timedLoop op endNanos counting (seq + 1)
      (stats.record sample counting (ended - started))

def workerCountFor (total workers w : Nat) : Nat :=
  Id.run do
    let base := total / workers
    let rem := total % workers
    return base + (if w < rem then 1 else 0)

def runExactTasks (op : Nat → IO OpSample) (taskCount total : Nat)
    (counting : Bool) : IO WorkerStats := do
  if total == 0 then
    pure {}
  else do
    let mut tasks : Array (Task (Except IO.Error WorkerStats)) := #[]
    for t in [0:taskCount] do
      let quota := workerCountFor total taskCount t
      if quota > 0 then do
        let task ← IO.asTask (exactLoop op quota counting 0 {})
          _root_.Task.Priority.dedicated
        tasks := tasks.push task
    let mut totalStats : WorkerStats := {}
    for task in tasks do
      match ← IO.wait task with
      | .ok stats => totalStats := totalStats.merge stats
      | .error error =>
          totalStats := totalStats.record
            { outcome := .failed s!"worker task failed: {error}" } false 0
    pure totalStats

def runTimedTasks (op : Nat → IO OpSample) (taskCount : Nat) (endNanos : Nat)
    (counting : Bool) : IO WorkerStats := do
  let mut tasks : Array (Task (Except IO.Error WorkerStats)) := #[]
  for _ in [0:taskCount] do
    let task ← IO.asTask (timedLoop op endNanos counting 0 {})
      _root_.Task.Priority.dedicated
    tasks := tasks.push task
  let mut totalStats : WorkerStats := {}
  for task in tasks do
    match ← IO.wait task with
    | .ok stats => totalStats := totalStats.merge stats
    | .error error =>
        totalStats := totalStats.record
          { outcome := .failed s!"worker task failed: {error}" } false 0
  pure totalStats

partial def waitForLine (expected : String) : IO Unit := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then
    throw (IO.userError s!"expected {expected} on stdin before EOF")
  else if line.trimAscii.toString == expected then
    pure ()
  else
    waitForLine expected

def waitForStdinEof : IO Unit := do
  let _ ← (← IO.getStdin).readToEnd
  pure ()

structure InvResult where
  stats : WorkerStats := {}
  warmupNanos : Nat := 0
  measureNanos : Nat := 0
  wallNanos : Nat := 0
  preCpuTicks : Nat := 0
  windowCpuTicks : Nat := 0
  totalCpuTicks : Nat := 0
  source : SourceCounters := {}

def addStatsFailure (stats : WorkerStats) (detail : String) : WorkerStats :=
  stats.record { outcome := .failed detail } false 0

def closeReusedClient (client : TransportStd.Client.Client) (stats : WorkerStats) :
    IO WorkerStats := do
  match ← TransportStd.Client.Client.close client with
  | none => pure stats
  | some error => pure (addStatsFailure stats s!"Client.close: {reprStr error}")

def runStd (plan : Plan) (sourceMutex : Std.Mutex SourceCounters) :
    IO (Except String InvResult) := do
  let config ← makeConfig plan.port
  let coldHandshake := plan.workload == "handshake" && plan.handshake == "cold"
  if plan.mode == "profile" then do
    -- Warmup uses the reused client when applicable; a cold-handshake run constructs per op.
    let warmClient? ←
      if coldHandshake then pure none
      else do
        match ← TransportStd.Client.Client.new config with
        | .error error => throw (IO.userError s!"Client.new failed: {reprStr error}")
        | .ok client => pure (some client)
    let warmOp :=
      match warmClient?, coldHandshake with
      | some client, _ => fun seq => reusedOperation plan sourceMutex client seq
      | none, true => fun seq => coldHandshakeOperation plan sourceMutex config seq
      | none, false => fun _ => pure { outcome := .failed "missing client" }
    let warmStart ← IO.monoNanosNow
    let warmOut ← runExactTasks warmOp plan.concurrency plan.warmupRequests false
    let warmEnd ← IO.monoNanosNow
    if warmOut.failed > 0 then do
      match warmClient? with
      | some client => let _ ← TransportStd.Client.Client.close client
      | none => pure ()
      let detail := match warmOut.errors[0]? with | some d => d | none => "warmup failure"
      pure (.error s!"warmup failure: {detail}")
    else do
      IO.println "READY"
      (← IO.getStdout).flush
      waitForLine "GO"
      SourceCounters.reset sourceMutex
      let preTicks ← readSelfCpuTicks
      let measureStart ← IO.monoNanosNow
      let clientForMeasure? ←
        if coldHandshake then pure none
        else
          match warmClient? with
          | some client => pure (some client)
          | none => do
              match ← TransportStd.Client.Client.new config with
              | .error error => throw (IO.userError s!"Client.new failed: {reprStr error}")
              | .ok client => pure (some client)
      let measureOp :=
        match clientForMeasure?, coldHandshake with
        | some client, _ => fun seq => reusedOperation plan sourceMutex client seq
        | none, true => fun seq => coldHandshakeOperation plan sourceMutex config seq
        | none, false => fun _ => pure { outcome := .failed "missing client" }
      let measured ← runExactTasks measureOp plan.concurrency plan.requests true
      let measureEnd ← IO.monoNanosNow
      let endTicks ← readSelfCpuTicks
      IO.println s!"DONE requests={measured.attempted} completed={measured.completed} failed={measured.failed} busy={measured.busy}"
      (← IO.getStdout).flush
      waitForStdinEof
      let mut stats := measured
      match clientForMeasure? with
      | some client => stats ← closeReusedClient client stats
      | none => pure ()
      let windowTicks := if endTicks >= preTicks then endTicks - preTicks else 0
      let source ← sourceMutex.atomically do pure (← get)
      let elapsed := measureEnd - measureStart
      pure (.ok {
        stats := stats
        warmupNanos := warmEnd - warmStart
        measureNanos := elapsed
        wallNanos := elapsed
        preCpuTicks := preTicks
        windowCpuTicks := windowTicks
        totalCpuTicks := endTicks
        source := source })
  else do
    let clientOut : Except String (Option TransportStd.Client.Client) ←
      if coldHandshake then pure (.ok none)
      else do
        match ← TransportStd.Client.Client.new config with
        | .error error => pure (.error s!"Client.new failed: {reprStr error}")
        | .ok client => pure (.ok (some client))
    match clientOut with
    | .error detail => pure (.error detail)
    | .ok clientOption => do
        let op :=
          match clientOption, coldHandshake with
          | some client, _ => fun seq => reusedOperation plan sourceMutex client seq
          | none, true => fun seq => coldHandshakeOperation plan sourceMutex config seq
          | none, false => fun _ => pure { outcome := .failed "missing client" }
        let warmStart ← IO.monoNanosNow
        let warmEndNanos := warmStart + plan.warmupNanos
        let warmStats ← runTimedTasks op plan.concurrency warmEndNanos false
        SourceCounters.reset sourceMutex
        let preTicks ← readSelfCpuTicks
        let measureStart ← IO.monoNanosNow
        let measureEndNanos := measureStart + plan.measureNanos
        let measureStats ← runTimedTasks op plan.concurrency measureEndNanos true
        let measureEnd ← IO.monoNanosNow
        let endTicks ← readSelfCpuTicks
        let mut stats := { measureStats with
          failed := warmStats.failed + measureStats.failed
          busy := warmStats.busy + measureStats.busy
          errors := appendErrors warmStats.errors measureStats.errors }
        match clientOption with
        | some client => stats ← closeReusedClient client stats
        | none => pure ()
        let windowTicks := if endTicks >= preTicks then endTicks - preTicks else 0
        let source ← sourceMutex.atomically do pure (← get)
        pure (.ok {
          stats := stats
          warmupNanos := plan.warmupMillis * 1000000
          measureNanos := plan.measureMillis * 1000000
          wallNanos := measureEnd - measureStart
          preCpuTicks := preTicks
          windowCpuTicks := windowTicks
          totalCpuTicks := endTicks
          source := source })

/-! ## Row formatting and entry point -/

def formatRow (plan : Plan) (result : InvResult) : String :=
  Id.run do
    let stats := result.stats
    let sorted := stats.samples.qsort (fun a b => a < b)
    let p50 := percentile sorted 50
    let p99 := percentile sorted 99
    let sortedRun := stats.runSamples.qsort (fun a b => a < b)
    let runP50 := percentile sortedRun 50
    let reqS := formatRate3 stats.completed result.measureNanos
    let wallS := formatNanosSeconds3 result.wallNanos
    let warmS := formatNanosSeconds3 result.warmupNanos
    let measS := formatNanosSeconds3 result.measureNanos
    let windowCpu := formatCpuTicks result.windowCpuTicks
    let preCpu := formatCpuTicks result.preCpuTicks
    let totalCpu := formatCpuTicks result.totalCpuTicks
    return s!"cinv-client client=std mode={plan.mode} execution={plan.execution} protocol={plan.protocol} workload={plan.workload} arm={plan.arm} runtime=std workers={plan.workers} declared_workers={plan.declaredWorkers} connections=1 max_connections={plan.maxConnectionsLabel} m={plan.m} concurrency={plan.concurrency} pending_limit={plan.pendingLimit} handshake={plan.handshake} warmup_s={warmS} measure_s={measS} requests={stats.attempted} wall_s={wallS} completed={stats.completed} failed={stats.failed} busy={stats.busy} req_s={reqS} p50_ns={p50} p99_ns={p99} window_cpu_s={windowCpu} pre_window_cpu_s={preCpu} total_cpu_s={totalCpu} h2_open_p50_ns=0 h2_open_total_ns=0 h2_pull_p50_ns=0 h2_pull_total_ns=0 run_p50_ns={runP50} run_total_ns={stats.runTotalNs} source_open_calls={result.source.openCalls} source_next_calls={result.source.nextCalls} source_open_ns={result.source.openNs} source_next_ns={result.source.nextNs}"

def runMain (args : List String) : IO UInt32 := do
  try
    let options ← parseArgsAux args {}
    if options.help then
      IO.println usage
      pure 0
    else do
      let plan ← resolvePlan options
      let sourceMutex ← Std.Mutex.new ({} : SourceCounters)
      match ← runStd plan sourceMutex with
      | .error detail =>
          IO.eprintln s!"client-investigation-std driver: {detail}"
          pure 1
      | .ok result => do
          let row := formatRow plan result
          IO.println row
          (← IO.getStdout).flush
          for error in result.stats.errors do
            IO.eprintln s!"client-investigation-std driver failure: {error}"
          if plan.mode == "timing" then
            waitForStdinEof
          pure (if result.stats.failed > 0 then 1 else 0)
  catch error =>
    IO.eprintln s!"client-investigation-std driver: {error}"
    pure 2

end ClientInvestigationStd

def main (args : List String) : IO UInt32 :=
  ClientInvestigationStd.runMain args

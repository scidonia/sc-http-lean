/-
  Outbound HTTP/2 dispatcher benchmark: streams/sec and per-stream latency over one pinned
  connection.

  Actor: a benchmark driver that starts `bench-serving --mode h2-serve` with piped stdin, reads
  the `PORT <n>` line, invokes this executable with `--port <n>`, and closes the peer's stdin to
  end the run.

  Boundary: the executable's stdout (keyed `dispatcher-meta ...` lines, then one
  `dispatcher <arm> <pass> ...` line per measured pass), its exit status, and the loopback TCP
  connection it opens to `127.0.0.1:<port>` through the public `TransportLeanin.H2.Outbound`
  surface (`Outbound.connect` → `Session.openStream` → `StreamHandle.await` → `Session.close`).

  Measurement construction: every pass opens one freshly connected pinned session against the
  peer's fixed 200-byte `GET /` response and closes it cleanly at the end. The pass submits
  `--streams <n>` (default 200) bodyless `GET /` requests through `Session.openStream` from four
  dedicated non-owner OS threads: each thread opens one stream, awaits its handle to completion,
  and then opens its next stream, so at most four streams are outstanding on the one pinned
  connection and every submission is made off the carrier loop's owning thread. Per-stream
  latency is measured from just before `Session.openStream` until `StreamHandle.await` returns
  the complete response; p50 and p99 are nearest-rank percentiles over that pass's streams, and
  streams/sec is the pass's completed streams divided by the elapsed time from the first
  submission to the last completion.

  Arms: `baseline` and `worker0-contention`, alternating twice per run (baseline pass 1,
  worker0-contention pass 1, baseline pass 2, worker0-contention pass 2) after one discard
  baseline warmup pass. In `worker0-contention`, a saturator keeps the loop owner busy: it
  submits a handler-like work slice onto the loop owner's worker-0 pinned lane through
  `LeanIn.Sched.Executor.pushPinnedRaw`, the slice runs a fixed iteration count of
  `Http.H1.parseRequestHead` over a fixed in-memory request-head `ByteArray` built once at
  startup (no sockets and no allocation beyond what the parse itself performs), pumps one
  non-blocking loop iteration through `LeanIn.Runtime.Io.driveOnce`, and re-submits itself
  while the pass is running. The saturator stops when the pass completes.

  Bounds and failures: the pass wait and the session close are bounded by a 30-second timeout
  that is reported as a named failure; a connect refusal, stream refusal or typed stream failure,
  an unexpected status or body size, or a nonzero close note is a named failure and a nonzero
  exit. The figures are workstation development-loop baselines; canonical figures come from the
  leased reference gcloud instance.
-/
import Http.H1
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Time
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.H2.Outbound

open Http
open TransportLeanin

namespace DispatcherBench

/-- The executor capacity and worker count shape the outbound contracts use: a caller-owned
carrier loop on the driver thread, one worker lane for the connection. -/
abbrev BenchExecutor := LeanIn.Runtime.Executor 256

/-- The fixed request every stream sends. -/
def requestPath : String := "/"

/-- The peer's fixed response: status 200 with the 200-byte body `bench-serving` serves. -/
def expectedStatus : Nat := 200

def expectedBodySize : Nat := 200

/-- Streams submitted per pass when `--streams` is not given. -/
def defaultStreams : Nat := 200

/-- Dedicated non-owner OS threads submitting and awaiting streams in one pass. -/
def nonOwnerThreads : Nat := 4

/-- Measured passes per arm; arms alternate across the run. -/
def passesPerArm : Nat := 2

/-- Discard warmup passes before the first measured pass. -/
def warmupPasses : Nat := 1

/-- Bounded wait for one pass's streams and for closing the pass's session. -/
def passTimeoutMs : Nat := 30000

/-- The nominal worker-0 saturator slice length announced in the metadata. -/
def contentionSliceNanos : Nat := 100000

/-- The representative in-memory request head the worker-0 saturator parses repeatedly: the
benchmark's own bodyless `GET /` request with fixed representative fields, built once at
startup and reused. -/
def contentionRequestHead : ByteArray :=
  String.toUTF8 <|
    "GET / HTTP/1.1\r\n" ++
    "Host: 127.0.0.1\r\n" ++
    "User-Agent: bench-dispatcher/0.1\r\n" ++
    "Accept: */*\r\n" ++
    "Connection: keep-alive\r\n" ++
    "\r\n"

/-- Wire limits for the saturator's request-head parse. -/
def contentionLimits : Http.Wire.Limits := ({} : Http.Wire.Limits)

/-- Fixed `Http.H1.parseRequestHead` iterations per saturator slice: 24 iterations at the
calibrated ~4.0us per parse on the development workstation, about 97us per slice. -/
def contentionParseIterations : Nat := 24

/-- Check the saturator's fixed request head once at startup so every slice parses a valid head. -/
def validateContentionHead (head : ByteArray) : IO Unit :=
  match Http.H1.parseRequestHead contentionLimits head with
  | .ok (parsed, rest) =>
      if parsed.headers.size != 4 || rest.size != 0 then
        throw (IO.userError
          s!"saturator: fixed request head parsed with {parsed.headers.size} fields and {rest.size} remainder octets")
      else
        pure ()
  | .error error =>
      throw (IO.userError
        s!"saturator: fixed request head refused: {reprStr error}")

/-- The two measurement arms. -/
inductive Arm where
  | baseline
  | worker0Contention

def Arm.name : Arm → String
  | .baseline => "baseline"
  | .worker0Contention => "worker0-contention"

def arms : Array Arm := #[.baseline, .worker0Contention]

/-- The parsed command-line options: the required peer port, the per-pass stream count, and the
diagnostic metered-executor mode. -/
structure Options where
  port : Nat
  streams : Nat := defaultStreams
  metered : Bool := false

def usage : String :=
  "usage: bench-dispatcher --port <n> [--streams <n>] [--metered]"

private def parseNatural (flag value : String) : IO Nat := do
  match value.toNat? with
  | some n => pure n
  | none =>
      throw (IO.userError
        s!"{flag} expects a natural number, got {reprStr value}")

private def parseArgsAux (args : List String) (port? : Option Nat) (streams : Nat)
    (metered : Bool) : IO Options := do
  match args with
  | [] =>
      match port? with
      | some port => pure { port := port, streams := streams, metered := metered }
      | none =>
          throw (IO.userError s!"--port is required\n{usage}")
  | "--port" :: value :: rest => do
      let port ← parseNatural "--port" value
      parseArgsAux rest (some port) streams metered
  | "--streams" :: value :: rest => do
      let streams ← parseNatural "--streams" value
      parseArgsAux rest port? streams metered
  | "--metered" :: rest =>
      parseArgsAux rest port? streams true
  | arg :: _ =>
      throw (IO.userError
        s!"missing value or unexpected argument {reprStr arg}\n{usage}")

def parseArgs (args : List String) : IO Options := do
  let options ← parseArgsAux args none defaultStreams false
  if options.port == 0 || options.port > 65535 then
    throw (IO.userError
      s!"--port expects a port in 1..65535, got {options.port}")
  if options.streams == 0 then
    throw (IO.userError "--streams expects a positive integer, got 0")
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
def formatRate (streams durationNanos : Nat) : String :=
  if durationNanos == 0 then
    "0.00"
  else
    let scaled := (streams * 1_000_000_000 * 100) / durationNanos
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

private def padLeft6 (n : Nat) : String :=
  let text := toString n
  if text.length >= 6 then text
  else String.ofList (List.replicate (6 - text.length) '0') ++ text

/-- A ratio as a decimal with six fractional digits. -/
def formatFraction6 (numerator denominator : Nat) : String :=
  if denominator == 0 then "0.000000"
  else
    let scaled := (numerator * 1_000_000) / denominator
    s!"{scaled / 1_000_000}.{padLeft6 (scaled % 1_000_000)}"

/-- Nearest-rank percentile over an ascending-sorted array of nanosecond samples. -/
def percentile (sorted : Array Nat) (percent : Nat) : Nat :=
  if sorted.isEmpty then
    0
  else
    let n := sorted.size
    let rank := (percent * n + 99) / 100
    let index := if rank == 0 then 0 else rank - 1
    sorted[index.min (n - 1)]!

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

/-! ## Peer address and fixed request -/

def peerAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def streamRequest (port : Nat) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := requestPath } }

/-! ## Worker-0 saturator -/

/-- One handler-like slice on the loop owner's worker-0 pinned lane. The slice runs a fixed
number of `Http.H1.parseRequestHead` iterations over the fixed in-memory request head, pumps one
non-blocking loop iteration so I/O events and timers keep being dispatched while the owner is
saturated, and re-submits itself through `Executor.pushPinnedRaw` until the pass sets `stop`. -/
partial def contentionSlice (executor : BenchExecutor)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (stop : IO.Ref Bool)
    (head : ByteArray) : IO Unit := do
  if (← stop.get) then
    pure ()
  else do
    let mut parsed := 0
    for _ in [0:contentionParseIterations] do
      match Http.H1.parseRequestHead contentionLimits head with
      | .ok (requestHead, rest) =>
          if requestHead.headers.size == 4 && rest.size == 0 then
            parsed := parsed + 1
      | .error _ => pure ()
    if parsed != contentionParseIterations then
      throw (IO.userError
        s!"saturator: only {parsed} of {contentionParseIterations} parseRequestHead iterations parsed the fixed head")
    let _ ← LeanIn.Runtime.Io.driveOnce true
    if (← stop.get) then
      pure ()
    else
      BaseIO.toIO (LeanIn.Sched.Executor.pushPinnedRaw executor 0
        (LeanIn.Task.Item.sendable
          (LeanIn.Task.Item.ofAction
            (contentionSlice executor lp stop head))).val)

/-- Start the worker-0 saturator by submitting its first handler-like slice to the loop owner's
worker-0 pinned lane. -/
def startContention (executor : BenchExecutor)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (stop : IO.Ref Bool)
    (head : ByteArray) : IO Unit := do
  BaseIO.toIO (LeanIn.Sched.Executor.pushPinnedRaw executor 0
    (LeanIn.Task.Item.sendable
      (LeanIn.Task.Item.ofAction
        (contentionSlice executor lp stop head))).val)

/-! ## Per-stream measurement -/

/-- One stream's latency sample: the monotone nanosecond readings at submission and at complete
response return. -/
structure StreamSample where
  submitAt : Nat
  doneAt : Nat

/-- One non-owner worker thread's share of the pass: it opens and completes streams
`workerIndex, workerIndex + workerCount, …`, so every open and await runs off the carrier loop's
owning thread and at most one stream per worker is outstanding. -/
def runStreamWorker (session : TransportLeanin.H2.Outbound.Session) (port : Nat)
    (streams : Nat) (workerIndex : Nat) (workerCount : Nat) :
    IO (Except String (Array StreamSample)) := do
  let mut samples : Array StreamSample := #[]
  let mut index := workerIndex
  let mut failure? : Option String := none
  while index < streams && failure?.isNone do
    let submitAt ← IO.monoNanosNow
    match ← TransportLeanin.H2.Outbound.Session.openStream session (streamRequest port) with
    | .error failure =>
        failure? := some
          s!"stream {index}: Session.openStream returned typed failure {reprStr failure}"
    | .ok handle =>
        match ← TransportLeanin.H2.Outbound.StreamHandle.await handle with
        | .error failure =>
            failure? := some
              s!"stream {index}: StreamHandle.await returned typed failure {reprStr failure}"
        | .ok response =>
            let doneAt ← IO.monoNanosNow
            if response.status.code != expectedStatus then
              failure? := some
                s!"stream {index}: response status {response.status.code}, expected {expectedStatus}"
            else if response.body.size != expectedBodySize then
              failure? := some
                s!"stream {index}: response body {response.body.size} octets, expected {expectedBodySize}"
            else do
              samples := samples.push { submitAt := submitAt, doneAt := doneAt }
              index := index + workerCount
  match failure? with
  | some detail => pure (.error detail)
  | none => pure (.ok samples)

/-- One measured pass's summary. -/
structure PassResult where
  arm : Arm
  pass : Nat
  streams : Nat
  durationNanos : Nat
  p50Nanos : Nat
  p99Nanos : Nat

/-- Summarise one pass's stream samples into streams/sec and p50/p99 latencies, with pass
duration measured from the first submission to the last completion. -/
def summarisePass (arm : Arm) (pass : Nat) (samples : Array StreamSample) :
    IO (Except IO.Error PassResult) := do
  match samples[0]? with
  | none =>
      pure (.error (IO.userError s!"{arm.name} pass {pass}: no stream samples"))
  | some first => do
      let mut minSubmit := first.submitAt
      let mut maxDone := first.doneAt
      let mut latencies : Array Nat := #[]
      for sample in samples do
        if sample.submitAt < minSubmit then
          minSubmit := sample.submitAt
        if sample.doneAt > maxDone then
          maxDone := sample.doneAt
        latencies := latencies.push (sample.doneAt - sample.submitAt)
      let sorted := latencies.qsort (fun a b => a < b)
      let duration := maxDone - minSubmit
      pure (.ok
        { arm := arm
          pass := pass
          streams := samples.size
          durationNanos := duration
          p50Nanos := percentile sorted 50
          p99Nanos := percentile sorted 99 })

/-- Print one measured pass's keyed summary line. -/
def printPassResult (result : PassResult) : IO Unit := do
  IO.println s!"dispatcher {result.arm.name} {result.pass} streams_s={formatRate result.streams result.durationNanos} p50={formatLatencyNanos result.p50Nanos} p99={formatLatencyNanos result.p99Nanos}"
  (← IO.getStdout).flush

/-- Print one carrier snapshot row per worker, in worker order, read from the pass's executor
after the pass returns and before executor stop. Each field is an independent approximate read;
no value is part of the pass's measurement. -/
def printCarrierSnapshots (arm : Arm) (passNumber : Nat) (metered : Bool)
    (executor : BenchExecutor) : IO Unit := do
  let snapshots ← LeanIn.Sched.Executor.carrierSnapshots executor
  let mut index := 0
  for snapshot in snapshots do
    IO.println s!"dispatcher-carrier arm={arm.name} pass={passNumber} carrier={index} worker_index={snapshot.workerIndex} park_count={snapshot.parkCount} unpark_count={snapshot.unparkCount} queue_depth={snapshot.queueDepth} pinned_depth={snapshot.pinnedDepth} metered={metered} cadence=after-pass-before-executor-stop"
    index := index + 1

/-- Close the pass's session from a non-owner thread while the owner keeps the loop driven,
bounded by `timeoutMs`. -/
def awaitCloseBounded (session : TransportLeanin.H2.Outbound.Session)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (executor : BenchExecutor)
    (label : String) (timeoutMs : Nat) :
    IO (Except IO.Error (Option TransportLeanin.Error)) := do
  let done ← (IO.Promise.new : IO (IO.Promise
    (Except IO.Error (Option TransportLeanin.Error))))
  let _ ← IO.asTask (do
      let outcome : Except IO.Error (Option TransportLeanin.Error) ←
        try pure (.ok (← TransportLeanin.H2.Outbound.Session.close session))
        catch error => pure (.error error)
      done.resolve outcome) _root_.Task.Priority.dedicated
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let timeout := Std.Time.Millisecond.Offset.ofNat timeoutMs
  let waited : Except IO.Error (Option (Except IO.Error
      (Option TransportLeanin.Error))) ←
    try
      pure (.ok (← LeanIn.Runtime.runOn lp executor
        (LeanIn.Runtime.Time.withTimeout clock timeout
          (LeanIn.Runtime.Leaf.awaitPromiseE hooks done))))
    catch error => pure (.error error)
  match waited with
  | .error error => pure (.error error)
  | .ok none =>
      pure (.error (IO.userError
        s!"{label}: Session.close timed out after {timeoutMs}ms"))
  | .ok (some outcome) => pure outcome

/-! ## Pass execution -/

/-- Run one connected pass: submit the configured streams from the non-owner workers while the
owner drives the carrier loop until the pass promise settles (bounded by `passTimeoutMs`), then
close the session cleanly and summarise the samples. In the contention arm the worker-0
saturator runs while the streams run and is stopped when the pass wait returns. -/
def runConnectedPass (arm : Arm) (passNumber : Nat) (label : String) (options : Options)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (executor : BenchExecutor)
    (session : TransportLeanin.H2.Outbound.Session) (contentionHead : ByteArray) :
    IO (Except IO.Error PassResult) := do
  let workerCount := nonOwnerThreads.min options.streams
  let stopSaturator ← IO.mkRef false
  let resultsMutex ← Std.Mutex.new ([] : List (Except String (Array StreamSample)))
  let remaining ← Std.Mutex.new workerCount
  let passDone ← (IO.Promise.new : IO (IO.Promise (Except IO.Error Unit)))
  let resolved ← Std.Mutex.new false
  let finish (outcome : Except IO.Error Unit) : IO Unit := do
    let first ← resolved.atomically do
      let already ← get
      if already then
        pure false
      else do
        set true
        pure true
    if first then
      passDone.resolve outcome
  let recordWorker (index : Nat) : IO Unit := do
    let outcome : Except String (Array StreamSample) ←
      try runStreamWorker session options.port options.streams index workerCount
      catch error =>
        pure (.error s!"worker {index}: the stream worker threw: {error}")
    let error? ← resultsMutex.atomically do
      let current ← get
      let next := current ++ [outcome]
      set next
      pure (next.findSome? fun entry =>
        match entry with
        | .error detail => some detail
        | .ok _ => none)
    match error? with
    | some detail =>
        finish (.error (IO.userError s!"{label}: {detail}"))
    | none =>
        let left ← remaining.atomically do
          let n ← get
          let next := if n > 0 then n - 1 else 0
          set next
          pure next
        if left == 0 then
          finish (.ok ())
  match arm with
  | .baseline => pure ()
  | .worker0Contention => startContention executor lp stopSaturator contentionHead
  for index in [0:workerCount] do
    let _ ← IO.asTask (recordWorker index) _root_.Task.Priority.dedicated
  let waitHooks ← LeanIn.Runtime.Hooks.new
  let waitClock := LeanIn.Runtime.Clock.live waitHooks
  let timeout := Std.Time.Millisecond.Offset.ofNat passTimeoutMs
  let waited : Except IO.Error (Option (Except IO.Error Unit)) ←
    try
      pure (.ok (← LeanIn.Runtime.runOn lp executor
        (LeanIn.Runtime.Time.withTimeout waitClock timeout
          (LeanIn.Runtime.Leaf.awaitPromiseE waitHooks passDone))))
    catch error => pure (.error error)
  stopSaturator.set true
  match waited with
  | .error error => pure (.error error)
  | .ok none =>
      pure (.error (IO.userError
        s!"{label}: timed out after {passTimeoutMs}ms waiting for {options.streams} streams"))
  | .ok (some (.error error)) => pure (.error error)
  | .ok (some (.ok ())) => do
      let entries ← resultsMutex.atomically do pure (← get)
      if entries.length != workerCount then
        pure (.error (IO.userError
          s!"{label}: recorded {entries.length} worker results, expected {workerCount}"))
      else
        match entries.findSome? (fun entry =>
            match entry with
            | .error detail => some detail
            | .ok _ => none) with
        | some detail => pure (.error (IO.userError s!"{label}: {detail}"))
        | none => do
            let mut samples : Array StreamSample := #[]
            for entry in entries do
              match entry with
              | .ok streamSamples => samples := samples ++ streamSamples
              | .error _ => pure ()
            if samples.size != options.streams then
              pure (.error (IO.userError
                s!"{label}: collected {samples.size} stream samples, expected {options.streams}"))
            else
              let closeOutcome ← awaitCloseBounded session lp executor label passTimeoutMs
              match closeOutcome with
              | .error error => pure (.error error)
              | .ok (some closeError) =>
                  pure (.error (IO.userError
                    s!"{label}: Session.close returned {reprStr closeError}"))
              | .ok none =>
                  summarisePass arm passNumber samples

/-- Run one full pass on a fresh carrier loop, executor, and freshly connected pinned session
to `127.0.0.1:<port>`, closing the session cleanly at the end. -/
def measurePass (arm : Arm) (passNumber : Nat) (label : String) (options : Options)
    (contentionHead : ByteArray) :
    IO (Except IO.Error PassResult) := do
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let executor ←
      if options.metered then
        LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 1
      else
        LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let hooks ← LeanIn.Runtime.Hooks.new
    let clock := LeanIn.Runtime.Clock.live hooks
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let config : TransportLeanin.Config := { clientKind := .pinned }
    let outcome ←
      try
        match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
            (peerAddress options.port) with
        | .error error =>
            pure (.error (IO.userError
              s!"{label}: Outbound.connect to 127.0.0.1:{options.port} returned typed error {reprStr error}"))
        | .ok session =>
            runConnectedPass arm passNumber label options lp executor session contentionHead
      catch error => pure (.error error)
    if options.metered then
      let (ready, parked) ← LeanIn.Sched.Executor.observe executor
      let counters? ← LeanIn.Sched.Executor.metrics executor
      let durationNanos :=
        match outcome with
        | .ok result => result.durationNanos
        | .error _ => 0
      let carrierCount := match counters? with
        | some counters => toString counters.length
        | none => "none"
      IO.println s!"dispatcher-metrics arm={arm.name} pass={passNumber} ready={ready} parked={parked} carrier_count={carrierCount} metered=true cadence=after-pass-before-executor-stop"
      match counters? with
      | some counters =>
          let mut index := 0
          for counter in counters do
            IO.println s!"dispatcher-metrics arm={arm.name} pass={passNumber} carrier={index} tid={counter.tid} fired={counter.fired} busy_nanos={counter.busyNanos} busy_fraction={formatFraction6 counter.busyNanos durationNanos}"
            index := index + 1
      | none => pure ()
    printCarrierSnapshots arm passNumber options.metered executor
    executor.stop
    pure outcome

/-! ## Entry point -/

def run (options : Options) : IO UInt32 := do
  let contentionHead := contentionRequestHead
  validateContentionHead contentionHead
  let timestamp ← runMetaCommand "timestamp" "date" #["-u", "+%Y-%m-%dT%H:%M:%SZ"]
  let leanVersion ← runMetaCommand "lean_version" "lean" #["--version"]
  let gitHead ← runMetaCommand "git_head" "git" #["rev-parse", "--short", "HEAD"]
  let armNames := String.intercalate " " (arms.toList.map Arm.name)
  IO.println s!"dispatcher-meta timestamp={timestamp}"
  IO.println s!"dispatcher-meta lean_version={leanVersion}"
  IO.println s!"dispatcher-meta git_head={gitHead}"
  IO.println s!"dispatcher-meta streams={options.streams}"
  IO.println s!"dispatcher-meta arms={armNames}"
  IO.println s!"dispatcher-meta passes={passesPerArm}"
  IO.println s!"dispatcher-meta warmup_passes={warmupPasses}"
  IO.println s!"dispatcher-meta non_owner_threads={nonOwnerThreads}"
  IO.println s!"dispatcher-meta contention_slice_ns={contentionSliceNanos}"
  IO.println s!"dispatcher-meta saturator=worker-0 pinned lane handler-like work: {contentionParseIterations} parseRequestHead iterations over a fixed head buffer per ~100us slice (calibrated on this machine: ~97us per slice), one non-blocking loop drive per slice, re-submitted through Executor.pushPinnedRaw while the pass runs"
  IO.println s!"dispatcher-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance"
  (← IO.getStdout).flush
  for _ in [0:warmupPasses] do
    match ← measurePass .baseline 0 "warmup baseline" options contentionHead with
    | .ok _ => pure ()
    | .error error =>
        throw (IO.userError s!"bench-dispatcher: {error}")
  for passNumber in [1:(passesPerArm + 1)] do
    for arm in arms do
      let label := s!"{arm.name} pass {passNumber}"
      match ← measurePass arm passNumber label options contentionHead with
      | .ok result => printPassResult result
      | .error error =>
          throw (IO.userError s!"bench-dispatcher: {error}")
  LeanIn.Runtime.Io.stop
  pure 0

end DispatcherBench

open DispatcherBench

def main (args : List String) : IO UInt32 := do
  try
    let options ← parseArgs args
    let code ← run options
    (← IO.getStdout).flush
    (← IO.getStderr).flush
    IO.Process.exit code.toUInt8
  catch error =>
    IO.eprintln s!"bench-dispatcher: {error}"
    (← IO.getStderr).flush
    IO.Process.exit (1 : UInt8)

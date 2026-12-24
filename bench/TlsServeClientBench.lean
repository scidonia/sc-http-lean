/-
  Loopback client driver for the server-side TLS serving benchmark: one sequential client task on
  one configured `TransportLeanin.Client` connection issuing bodyless `GET /` requests and
  validating each response.

  Actor: one pinned task on one benchmark-owned `LeanIn.Sched.Executor` worker driving the public
  `TransportLeanin.Client` `run` entry against a loopback serving process on `<host>:<port>` over
  `http://` or `https://` with a trusted loopback CA.

  Boundary: public `TransportLeanin.Client` calls and returned responses, process observations
  from `/proc/self/stat` (CPU ticks), and wall time from `IO.monoNanosNow`. No client, pool or
  connection private state is named.

  Validation: every response must have status 200, version major 2 (`h2`) or 1 (`h1`) and a body of
  exactly 200 bytes; any mismatch or typed failure is counted in `failed` and reported on stderr,
  and the driver emits real observed values and asserts no measured value.

  Output: exactly one keyed `tlsclient` row on stdout with latency percentiles computed from the
  per-request `Client.run` durations.
-/
import TransportLeanin
import TransportLeanin.Client
import Http.Client.Config
import Http.Client.Request
import Http.Protocol
import Http.Session
import Http.Value
import Http.Wire.Types
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error

open Http
open TransportLeanin.Client

namespace TlsServeClientBench

structure Options where
  port : Nat := 0
  host : String := "localhost"
  scheme : String := ""
  protocol : String := ""
  route : String := ""
  requests : Nat := 100
  ca : String := ""
  clkTck : Nat := 100
  help : Bool := false

structure RunResult where
  completed : Nat := 0
  failed : Nat := 0
  wallNanos : Nat := 0
  cpuTicks : Nat := 0
  latencies : Array Nat := #[]
  errors : Array String := #[]

/-! ## Formatting and process observations -/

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

def formatNanosMicros3 (nanos : Nat) : String :=
  s!"{nanos / 1000}.{padLeft3 (nanos % 1000)}"

/-- Formats `num / den` with three decimal places (rounded half up). -/
def formatRatio3 (num den : Nat) : String :=
  Id.run do
    if den == 0 then
      return "0.000"
    else
      let scaled := (num * 1000 + den / 2) / den
      return s!"{scaled / 1000}.{padLeft3 (scaled % 1000)}"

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

def cpuDelta (after before : Nat) : Nat :=
  if after >= before then after - before else 0

/-! ## Executor, controls and pinned-task helpers -/

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def pinnedAsync {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync (LeanIn.Task.EAsync.ofAsync action))

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def runUnpinnedIO {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
    (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _ ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

/-! ## Request loop -/

def requestFor (opts : Options) : Request :=
  { method := .get
    url := { scheme := opts.scheme, host := opts.host, port := some opts.port, path := "/" } }

def expectedMajor (protocol : String) : Nat :=
  if protocol == "h2" then 2 else 1

def checkResponse (protocol : String) (response : Response) : Option String :=
  if response.status.code != 200 then
    some s!"status {response.status.code}, expected 200"
  else if response.version.major != expectedMajor protocol then
    some s!"version major {response.version.major}, expected {expectedMajor protocol}"
  else if response.body.size != 200 then
    some s!"body {response.body.size} bytes, expected 200"
  else
    none

/-- Runs `requests` sequential bodyless GET requests on the current pinned worker lane. -/
def runTask (client : Client) (opts : Options) : LeanIn.Task.Async RunResult := do
  let request := requestFor opts
  let mut result : RunResult := {}
  let cpuBefore ← LeanIn.Task.Async.ofIO readSelfCpuTicks
  let wallStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  for _ in [0:opts.requests] do
    let start ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    let outcome ← Client.run client request
    let finish ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    match outcome with
    | .ok response =>
        match checkResponse opts.protocol response with
        | none =>
            result := { result with
              completed := result.completed + 1
              latencies := result.latencies.push (finish - start) }
        | some detail =>
            let errors := if result.errors.size < 5 then result.errors.push detail else result.errors
            result := { result with failed := result.failed + 1, errors := errors }
    | .error failure =>
        let detail := s!"request failed: {reprStr failure}"
        let errors := if result.errors.size < 5 then result.errors.push detail else result.errors
        result := { result with failed := result.failed + 1, errors := errors }
  let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
  pure
    { result with
      wallNanos := wallEnd - wallStart
      cpuTicks := cpuDelta cpuAfter cpuBefore }

def makeConfig (opts : Options) : Config :=
  let pref : Http.Protocol.Preference := if opts.protocol == "h2" then .http2 else .http1
  let tls : Http.Client.TlsConfig :=
    if opts.scheme == "https" then { verification := { caFile := some opts.ca } } else {}
  { connection := { protocol := pref, tls := tls, recvChunkSize := 65536 },
    retry := { maxAttempts := 1 },
    maxBodyBytes := 4096,
    maxConnections := 1,
    pendingLimit := 64 }

def runBench (opts : Options) : IO RunResult := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let push := LeanIn.Runtime.sharedPush e
  let driver : LeanIn.Task.Async RunResult := do
    match ← LeanIn.Task.Async.ofIO (Client.new e (makeConfig opts) controls) with
    | .error err =>
        pure { failed := opts.requests, errors := #[s!"Client.new failed: {reprStr err}"] }
    | .ok client => do
        let body := pinnedAsync (runTask client opts)
        let started ← LeanIn.Runtime.Pinned.startOn e 0 body
        let mut result : RunResult := {}
        match started with
        | .error refusal =>
            result := { failed := opts.requests, errors := #[s!"Pinned.startOn refused: {reprStr refusal}"] }
        | .ok entry =>
            match ← LeanIn.Runtime.PinnedEntry.await entry with
            | .completed value => result := value
            | .failed cause =>
                result := { failed := opts.requests, errors := #[s!"pinned entry failed: {cause}"] }
            | .cancelled cause =>
                result := { failed := opts.requests, errors := #[s!"pinned entry cancelled: {cause}"] }
            | .laneStopped =>
                result := { failed := opts.requests, errors := #["pinned entry settled laneStopped"] }
        let closeOut ← runUnpinnedIO push (Client.close client)
        match closeOut with
        | none => pure ()
        | some err =>
            if result.errors.size < 5 then
              result := { result with errors := result.errors.push (s!"Client.close returned {reprStr err}") }
        pure result
  let (_, result) ← LeanIn.Runtime.runCarriers e 1 driver
  pure result

def percentile (sorted : Array Nat) (p : Nat) : Nat :=
  let n := sorted.size
  if n == 0 then 0
  else
    let rank := (p * n + 99) / 100
    let index := if rank == 0 then 0 else rank - 1
    sorted[index]!

def formatRow (opts : Options) (result : RunResult) : String :=
  let sorted := result.latencies.qsort (fun a b => a < b)
  let p50 := percentile sorted 50
  let p99 := percentile sorted 99
  let wallS := formatNanosSeconds3 result.wallNanos
  let reqPerS := formatRatio3 (result.completed * 1000000000) result.wallNanos
  let clientCpuS := formatRatio3 result.cpuTicks opts.clkTck
  s!"tlsclient route={opts.route} protocol={opts.protocol} scheme={opts.scheme} workload=bodyless requests={opts.requests} completed={result.completed} failed={result.failed} wall_s={wallS} req_per_s={reqPerS} p50_us={formatNanosMicros3 p50} p99_us={formatNanosMicros3 p99} client_cpu_s={clientCpuS} execution=native"

def usage : String :=
  "usage: bench-tls-serving-client --port <n> --host <name> --scheme <http|https> --protocol <h1|h2> --route <name> --requests <n> [--ca <path>] [--clk-tck <n>] [--help]"

private def parseNat (flag value : String) : Except String Nat :=
  match value.toNat? with
  | some n => .ok n
  | none => .error s!"{flag} expects a natural number, got {reprStr value}"

def parseArgsAux : List String → Options → Except String Options
  | [], opts => .ok opts
  | "--help" :: _, opts => .ok { opts with help := true }
  | "--port" :: value :: rest, opts => do
      let n ← parseNat "--port" value
      parseArgsAux rest { opts with port := n }
  | "--host" :: value :: rest, opts =>
      parseArgsAux rest { opts with host := value }
  | "--scheme" :: value :: rest, opts =>
      parseArgsAux rest { opts with scheme := value }
  | "--protocol" :: value :: rest, opts =>
      parseArgsAux rest { opts with protocol := value }
  | "--route" :: value :: rest, opts =>
      parseArgsAux rest { opts with route := value }
  | "--requests" :: value :: rest, opts => do
      let n ← parseNat "--requests" value
      parseArgsAux rest { opts with requests := n }
  | "--ca" :: value :: rest, opts =>
      parseArgsAux rest { opts with ca := value }
  | "--clk-tck" :: value :: rest, opts => do
      let n ← parseNat "--clk-tck" value
      parseArgsAux rest { opts with clkTck := n }
  | flag :: _ :: _, _ => .error s!"unknown or incomplete option: {reprStr flag}"
  | arg :: [], _ => .error s!"option requires a value: {reprStr arg}"

def validateOptions (opts : Options) : Except String Unit := do
  if opts.port == 0 || opts.port > 65535 then
    throw s!"--port must be in 1..65535, got {opts.port}"
  if opts.host.isEmpty then
    throw "--host must not be empty"
  if opts.scheme != "http" && opts.scheme != "https" then
    throw s!"--scheme must be http or https, got {reprStr opts.scheme}"
  if opts.protocol != "h2" && opts.protocol != "h1" then
    throw s!"--protocol must be h2 or h1, got {reprStr opts.protocol}"
  if opts.route.isEmpty then
    throw "--route must not be empty"
  if opts.requests == 0 then
    throw "--requests must be positive"
  if opts.clkTck == 0 then
    throw "--clk-tck must be positive"
  if opts.scheme == "https" && opts.ca.isEmpty then
    throw "--ca must name a CA file for https"

def runMain (args : List String) : IO UInt32 := do
  try
    match parseArgsAux args {} with
    | .error detail =>
        IO.eprintln s!"tls-serving-client: {detail}"
        IO.eprintln usage
        pure 2
    | .ok opts =>
        if opts.help then
          IO.println usage
          pure 0
        else
          match validateOptions opts with
          | .error detail =>
              IO.eprintln s!"tls-serving-client: {detail}"
              IO.eprintln usage
              pure 2
          | .ok () => do
              let result ← runBench opts
              IO.println (formatRow opts result)
              (← IO.getStdout).flush
              for error in result.errors do
                IO.eprintln s!"tls-serving-client failure: {error}"
              (← IO.getStderr).flush
              pure (if result.errors.isEmpty && result.failed == 0 &&
                  result.completed == opts.requests then 0 else 1)
  catch error =>
    IO.eprintln s!"tls-serving-client: {error}"
    pure 2

end TlsServeClientBench

def main (args : List String) : IO UInt32 :=
  TlsServeClientBench.runMain args

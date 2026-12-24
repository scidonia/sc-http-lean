/-
  Loopback adaptive ALPN HTTPS client benchmark driver for the public `TransportLeanin.Client`
  route: one `.negotiate` configuration whose first verified TLS handshake offers ALPN
  `["h2", "http/1.1"]`, driven against a loopback peer that selects `h2` in its `h2` mode or
  `http/1.1` in its `http1` mode. The caller names the expected response version major (2 for
  the h2-selected arm, 1 for the h1-selected arm).

  Actor: Lean caller tasks pinned on one benchmark-owned `LeanIn.Runtime.Executor` worker
  driving the public `TransportLeanin.Client` `run` entry against `tls-client-peer` on
  `127.0.0.1:<port>` over `https://localhost:<port>` with a trusted loopback CA. The
  `concurrency` pinned tasks each issue their share of the row's bodyless GET requests
  sequentially; all tasks share one `Client` and observe the same owner worker lane.

  Boundary: public `TransportLeanin.Client` calls and returned responses, the loopback
  peer's announced port and observed accepts, process observations from `/proc/self/stat`
  (CPU ticks), and wall time from `IO.monoNanosNow`. No client, pool or connection private
  state is named.

  Validation: every response must have status 200, the expected version major (2 for the
  h2-selected arm, 1 for the h1-selected arm) and an empty body; any mismatch or typed failure
  is counted in `failed` and reported on stderr, and the driver exits nonzero. The driver emits
  real observed values and asserts no measured value.

  Output: exactly one keyed `tlsdriver` row on stdout with latency percentiles computed from
  the per-request open-to-return durations. The caller adds the peer-observed connection
  count and emits the recorded `tlsbench` row.
-/
import TransportLeanin
import TransportLeanin.Client
import Http.Client.Config
import Http.Client.Request
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Value
import Http.Wire.Types
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex

open Http
open TransportLeanin.Client

namespace TlsClientBench

abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error

structure Options where
  port : Nat := 0
  host : String := "localhost"
  ca : String := ""
  protocol : String := ""
  expectedMajor : Nat := 0
  route : String := ""
  concurrency : Nat := 1
  requests : Nat := 100
  clkTck : Nat := 100
  help : Bool := false

structure TaskResult where
  completed : Nat := 0
  failed : Nat := 0
  latencies : Array Nat := #[]
  errors : Array String := #[]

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
    url := { scheme := "https", host := opts.host, port := some opts.port, path := "/bench" } }

def checkResponse (expected : Nat) (label : String) (response : Response) : Option String :=
  if response.status.code != 200 then
    some s!"{label}: status {response.status.code}, expected 200"
  else if response.version.major != expected then
    some s!"{label}: version major {response.version.major}, expected {expected}"
  else if response.body.size != 0 then
    some s!"{label}: body {response.body.size} bytes, expected 0"
  else
    none

/-- Runs `count` sequential bodyless GET requests on the current pinned worker lane. -/
def runTask (client : Client) (opts : Options) (label : String) (count : Nat) :
    LeanIn.Task.Async TaskResult := do
  let request := requestFor opts
  let mut result : TaskResult := {}
  for _ in [0:count] do
    let start ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    let outcome ← Client.run client request
    let finish ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    match outcome with
    | .ok response =>
        match checkResponse opts.expectedMajor label response with
        | none =>
            result := { result with
              completed := result.completed + 1
              latencies := result.latencies.push (finish - start) }
        | some detail =>
            let errors := if result.errors.size < 5 then result.errors.push detail else result.errors
            result := { result with failed := result.failed + 1, errors := errors }
    | .error failure =>
        let detail := s!"{label}: request failed: {reprStr failure}"
        let errors := if result.errors.size < 5 then result.errors.push detail else result.errors
        result := { result with failed := result.failed + 1, errors := errors }
  pure result

def taskCount (requests concurrency index : Nat) : Nat :=
  if index >= requests then 0
  else (requests - index + concurrency - 1) / concurrency

def protocolPreference (protocol : String) : Option Http.Protocol.Preference :=
  if protocol == "h2" then some .http2
  else if protocol == "h1" then some .http1
  else if protocol == "negotiate" then some .negotiate
  else none

def makeConfig (opts : Options) : Config :=
  let pref : Http.Protocol.Preference := (protocolPreference opts.protocol).getD .negotiate
  { connection := {
      protocol := pref
      tls := { verification := { caFile := some opts.ca } }
      recvChunkSize := 65536 }
    retry := { maxAttempts := 1 }
    maxBodyBytes := 4096
    maxConnections := opts.concurrency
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
        let cpuBefore ← LeanIn.Task.Async.ofIO readSelfCpuTicks
        let wallStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let mut starts : Array (Except String (LeanIn.Runtime.PinnedEntry TaskResult)) := #[]
        for index in [0:opts.concurrency] do
          let count := taskCount opts.requests opts.concurrency index
          let label := s!"task{index}"
          let body := pinnedAsync (runTask client opts label count)
          let started ← match ← LeanIn.Runtime.Pinned.startOn e 0 body with
            | .error refusal => pure (.error s!"Pinned.startOn refused: {reprStr refusal}")
            | .ok entry => pure (.ok entry)
          starts := starts.push started
        let mut completed := 0
        let mut failed := 0
        let mut latencies : Array Nat := #[]
        let mut errors : Array String := #[]
        for started in starts do
          match started with
          | .error detail =>
              errors := if errors.size < 5 then errors.push detail else errors
          | .ok entry =>
              match ← LeanIn.Runtime.PinnedEntry.await entry with
              | .completed result =>
                  completed := completed + result.completed
                  failed := failed + result.failed
                  latencies := latencies ++ result.latencies
                  for error in result.errors do
                    if errors.size < 5 then errors := errors.push error
              | .failed cause =>
                  failed := failed + 1
                  if errors.size < 5 then errors := errors.push s!"pinned entry failed: {cause}"
              | .cancelled cause =>
                  failed := failed + 1
                  if errors.size < 5 then errors := errors.push s!"pinned entry cancelled: {cause}"
              | .laneStopped =>
                  failed := failed + 1
                  if errors.size < 5 then errors := errors.push "pinned entry settled laneStopped"
        let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
        let closeOut ← runUnpinnedIO push (Client.close client)
        match closeOut with
        | none => pure ()
        | some err =>
            if errors.size < 5 then errors := errors.push s!"Client.close returned {reprStr err}"
        pure {
          completed := completed
          failed := failed
          wallNanos := wallEnd - wallStart
          cpuTicks := cpuDelta cpuAfter cpuBefore
          latencies := latencies
          errors := errors }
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
  s!"tlsdriver route={opts.route} protocol={opts.protocol} workload=bodyless concurrency={opts.concurrency} workers=1 requests={opts.requests} completed={result.completed} failed={result.failed} wall_s={wallS} req_per_s={reqPerS} p50_us={formatNanosMicros3 p50} p99_us={formatNanosMicros3 p99} client_cpu_s={clientCpuS} execution=interpreted"

def usage : String :=
  "usage: Driver.lean --port <n> --host <name> --ca <path> --protocol <negotiate|h2|h1> --expected-major <1|2> --route <name> --concurrency <n> --requests <n> [--clk-tck <n>] [--help]"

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
  | "--ca" :: value :: rest, opts =>
      parseArgsAux rest { opts with ca := value }
  | "--protocol" :: value :: rest, opts =>
      parseArgsAux rest { opts with protocol := value }
  | "--expected-major" :: value :: rest, opts => do
      let n ← parseNat "--expected-major" value
      parseArgsAux rest { opts with expectedMajor := n }
  | "--route" :: value :: rest, opts =>
      parseArgsAux rest { opts with route := value }
  | "--concurrency" :: value :: rest, opts => do
      let n ← parseNat "--concurrency" value
      parseArgsAux rest { opts with concurrency := n }
  | "--requests" :: value :: rest, opts => do
      let n ← parseNat "--requests" value
      parseArgsAux rest { opts with requests := n }
  | "--clk-tck" :: value :: rest, opts => do
      let n ← parseNat "--clk-tck" value
      parseArgsAux rest { opts with clkTck := n }
  | flag :: _ :: _, _ => .error s!"unknown or incomplete option: {reprStr flag}"
  | arg :: [], _ => .error s!"option requires a value: {reprStr arg}"

def validateOptions (opts : Options) : Except String Unit := do
  if opts.port == 0 || opts.port > 65535 then
    throw s!"--port must be in 1..65535, got {opts.port}"
  if opts.ca.isEmpty then
    throw "--ca must name a CA file"
  if opts.host.isEmpty then
    throw "--host must not be empty"
  if opts.protocol != "h2" && opts.protocol != "h1" && opts.protocol != "negotiate" then
    throw s!"--protocol must be negotiate, h2 or h1, got {reprStr opts.protocol}"
  if opts.expectedMajor != 1 && opts.expectedMajor != 2 then
    throw s!"--expected-major must be 1 or 2, got {opts.expectedMajor}"
  if (opts.protocol == "h2" && opts.expectedMajor != 2) ||
      (opts.protocol == "h1" && opts.expectedMajor != 1) then
    throw s!"--protocol {opts.protocol} is inconsistent with --expected-major {opts.expectedMajor}"
  if opts.route.isEmpty then
    throw "--route must not be empty"
  if opts.concurrency == 0 then
    throw "--concurrency must be positive"
  if opts.requests == 0 then
    throw "--requests must be positive"
  if opts.clkTck == 0 then
    throw "--clk-tck must be positive"

def runMain (args : List String) : IO UInt32 := do
  try
    match parseArgsAux args {} with
    | .error detail =>
        IO.eprintln s!"tls-client driver: {detail}"
        IO.eprintln usage
        pure 2
    | .ok opts =>
        if opts.help then
          IO.println usage
          pure 0
        else
          match validateOptions opts with
          | .error detail =>
              IO.eprintln s!"tls-client driver: {detail}"
              IO.eprintln usage
              pure 2
          | .ok () => do
              let result ← runBench opts
              IO.println (formatRow opts result)
              (← IO.getStdout).flush
              for error in result.errors do
                IO.eprintln s!"tls-client driver failure: {error}"
              pure (if result.errors.isEmpty && result.failed == 0 then 0 else 1)
  catch error =>
    IO.eprintln s!"tls-client driver: {error}"
    pure 2

end TlsClientBench

def main (args : List String) : IO UInt32 :=
  TlsClientBench.runMain args

import LeanIn

/-!
# Benchmark row formatting, percentiles, `/proc` observations, and pin status

Fixed key order for `h3bench-meta`, `h3bench`, and `h3bench-peer` rows. Measured values are
recorded and never asserted. All numeric fields are non-negative integers or fixed six-decimal
floats. `pin_status` is `provisional` while `packages/transport-quic/lakefile.lean` pins
`«quic-driver»` at `c0e1c747cc8051aea057573b5f2c1610e278fc1a` and `final` for any other pin.
-/

namespace TransportQuicBench

/-- Fixed `h3bench-meta` key order. -/
def metaKeys : List String :=
  ["timestamp", "host", "kernel", "arch", "nproc", "cpu_model", "lean_version",
   "lean_commit", "git_head", "leanin_quic_pin", "leanin_pin", "sc_tls_pin", "sc_crypto_pin",
   "pin_status", "pinning", "load_before", "load_after", "rounds", "warmup", "scenarios",
   "execution", "out_dir", "cadence", "caveat"]

/-- Fixed `h3bench-peer` field order after the summary prefix. -/
def peerSummaryKeys : List String :=
  ["accepted_connections", "requests", "request_body_bytes", "response_body_bytes",
   "resets", "stops"]

/-- The provisional pin of the leanin-quic driver used while final rows await the pin bump. -/
def provisionalQuicPin : String := "c0e1c747cc8051aea057573b5f2c1610e278fc1a"

/-- One measured benchmark row. -/
structure RowData where
  round : Nat := 1
  scenario : String
  arm : String
  concurrency : Nat := 1
  requests : Nat := 0
  completed : Nat := 0
  failed : Nat := 0
  cancelled : Nat := 0
  deadlineExceeded : Nat := 0
  reset : Nat := 0
  bodyBytes : Nat := 0
  uploadBytes : Nat := 0
  wallNs : Nat := 0
  p50Us : Nat := 0
  p99Us : Nat := 0
  handshakeUs : Nat := 0
  connections : Nat := 0
  handshakes : Nat := 0
  clientCpuTicks : Nat := 0
  clientRssPeakKib : Nat := 0
  pinStatus : String := "provisional"

/-- Nearest-rank percentile p over `durations`, in the same unit as the input (`p` in 0..100).
Empty input yields `0`. -/
def percentile (durations : List Nat) (p : Nat) : Nat :=
  let sorted := durations.mergeSort (· ≤ ·)
  let n := sorted.length
  if n == 0 then 0
  else
    let rank := (p * n + 99) / 100
    let rank := if rank == 0 then 1 else rank
    ((sorted.drop (rank - 1)).head?).getD 0

/-- Nanoseconds to whole microseconds. -/
def nsToUs (ns : Nat) : Nat := ns / 1000

/-- Fixed six-decimal rendering of a value already scaled by `10^6`. -/
def formatScaled6 (scaled : Nat) : String :=
  let whole := scaled / 1000000
  let frac := scaled % 1000000
  let fracText := toString frac
  let padded :=
    if fracText.length >= 6 then fracText
    else String.ofList (List.replicate (6 - fracText.length) '0') ++ fracText
  s!"{whole}.{padded}"

/-- Render nanoseconds as seconds with six decimals. -/
def formatWallSeconds (ns : Nat) : String :=
  formatScaled6 (ns / 1000)

/-- Render `completed / wall` requests per second with six decimals. -/
def formatRequestsPerSecond (completed : Nat) (wallNs : Nat) : String :=
  if wallNs == 0 then formatScaled6 0
  else
    let micro := (completed * 1000000 * 1000000000) / wallNs
    formatScaled6 micro

/-- Render `bodyBytes / wall / 1 MiB` with six decimals. -/
def formatMibPerSecond (bodyBytes : Nat) (wallNs : Nat) : String :=
  if wallNs == 0 then formatScaled6 0
  else
    let micro := (bodyBytes * 1000000 * 1000000000) / (wallNs * 1048576)
    formatScaled6 micro

/-- Render CPU ticks as seconds with six decimals. -/
def formatCpuSeconds (ticks : Nat) (clkTck : Nat) : String :=
  if clkTck == 0 then formatScaled6 0
  else formatScaled6 ((ticks * 1000000) / clkTck)

/-- Render one `h3bench-meta` line. -/
def renderMetaLine (key value : String) : String :=
  s!"h3bench-meta {key}={value}"

/-- Render one `h3bench` row in the fixed key order. -/
def renderRow (row : RowData) (clkTck : Nat) : String :=
  s!"h3bench round={row.round} scenario={row.scenario} arm={row.arm} concurrency={row.concurrency} requests={row.requests} completed={row.completed} failed={row.failed} cancelled={row.cancelled} deadline_exceeded={row.deadlineExceeded} reset={row.reset} body_bytes={row.bodyBytes} upload_bytes={row.uploadBytes} wall_s={formatWallSeconds row.wallNs} req_per_s={formatRequestsPerSecond row.completed row.wallNs} mib_per_s={formatMibPerSecond row.bodyBytes row.wallNs} p50_us={row.p50Us} p99_us={row.p99Us} handshake_us={row.handshakeUs} connections={row.connections} handshakes={row.handshakes} client_cpu_s={formatCpuSeconds row.clientCpuTicks clkTck} client_rss_peak_kib={row.clientRssPeakKib} execution=native pin_status={row.pinStatus}"

/-- Parse the combined user+system CPU ticks from one `/proc/<pid>/stat` line. -/
def parseProcStatTicks (text : String) : Option Nat :=
  let parts := text.splitOn ")"
  match parts.reverse with
  | [] => none
  | tail :: _ =>
      let tokens := (tail.splitOn " ").filter fun token => !token.isEmpty
      match tokens.drop 11 with
      | utime :: stime :: _ =>
          match utime.toNat?, stime.toNat? with
          | some u, some s => some (u + s)
          | _, _ => none
      | _ => none

/-- Read this process's cumulative CPU ticks from `/proc/self/stat`. -/
def selfCpuTicks : IO Nat := do
  let text ← IO.FS.readFile "/proc/self/stat"
  match parseProcStatTicks text with
  | some ticks => pure ticks
  | none => throw (IO.userError "could not parse /proc/self/stat CPU ticks")

/-- Parse the `VmHWM` peak resident set size in KiB from `/proc/<pid>/status` text. -/
def parseVmHwmKib (text : String) : Option Nat :=
  (text.splitOn "\n").findSome? fun line =>
    if line.startsWith "VmHWM:" then
      let rest := (line.drop 6).trimAscii.toString
      let tokens := (rest.splitOn " ").filter fun token => !token.isEmpty
      match tokens with
      | value :: _ => value.toNat?
      | [] => none
    else none

/-- Read this process's peak RSS (`VmHWM`) in KiB from `/proc/self/status`. -/
def selfRssPeakKib : IO Nat := do
  let text ← IO.FS.readFile "/proc/self/status"
  match parseVmHwmKib text with
  | some kib => pure kib
  | none => pure 0

/-- Read the clock-tick rate passed by the runner in `H3BENCH_CLK_TCK`, defaulting to 100. -/
def clockTicksPerSecond : IO Nat := do
  match ← IO.getEnv "H3BENCH_CLK_TCK" with
  | some value =>
      match value.trimAscii.toString.toNat? with
      | some ticks => if ticks == 0 then pure 100 else pure ticks
      | none => pure 100
  | none => pure 100

private def quicPinFromLakefileText (text : String) : Option String :=
  (text.splitOn "\n").findSome? fun line =>
    if line.contains "«quic-driver»" && line.contains "require" then
      let parts := line.splitOn "\""
      match parts with
      | _ :: _url :: _ :: pin :: _ => some pin.trimAscii.toString
      | _ => none
    else none

private partial def searchLakefilePin (dir : System.FilePath) (fuel : Nat) :
    IO (Option String) := do
  match fuel with
  | 0 => pure none
  | fuel + 1 =>
      let candidates : List System.FilePath :=
        [dir / "lakefile.lean", dir / "packages" / "transport-quic" / "lakefile.lean"]
      for candidate in candidates do
        if ← candidate.pathExists then
          let text ← IO.FS.readFile candidate
          match quicPinFromLakefileText text with
          | some pin => return some pin
          | none => pure ()
      match dir.parent with
      | some parent => searchLakefilePin parent (fuel - 1)
      | none => pure none

/-- Read the `«quic-driver»` pin from the package lakefile, walking up from the working
directory and the executable path. -/
def readQuicDriverPin : IO (Option String) := do
  let cwd ← IO.currentDir
  match ← searchLakefilePin cwd 8 with
  | some pin => pure (some pin)
  | none =>
      match (← IO.appPath).parent with
      | some start => searchLakefilePin start 12
      | none => pure none

private def resolvePinByPin : IO String := do
  match ← readQuicDriverPin with
  | some pin =>
      if pin == provisionalQuicPin then pure "provisional" else pure "final"
  | none => pure "provisional"

/-- Derive `provisional` for the `c0e1c74` pin and `final` for any other pin. `H3BENCH_PIN_STATUS`
from the runner takes precedence when set to one of those two values. -/
def resolvePinStatus : IO String := do
  match ← IO.getEnv "H3BENCH_PIN_STATUS" with
  | some value =>
      let trimmed := value.trimAscii.toString
      if trimmed == "final" || trimmed == "provisional" then pure trimmed
      else resolvePinByPin
  | none => resolvePinByPin

/-- Render the peer's summary line (the runner adds `round`, `peer_cpu_s`, and
`peer_rss_peak_kib`). -/
def renderPeerSummary (acceptedConnections requests requestBodyBytes responseBodyBytes
    resets stops : Nat) : String :=
  s!"h3bench-peer accepted_connections={acceptedConnections} requests={requests} request_body_bytes={requestBodyBytes} response_body_bytes={responseBodyBytes} resets={resets} stops={stops}"

end TransportQuicBench

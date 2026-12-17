/-
  Bench-side analyzer for the route's stage-timing and crossing-count dump.

  Actor: a benchmark driver that starts an instrumented `bench-serving --mode h2-serve` peer with
  `H2_STAGE_INSTRUMENT=<dump>` (the environment-gated route instrument, one single-line record per
  sampled request), drives it with `h2load`, closes the peer's stdin so the route writes its dump,
  and invokes this executable with `--dump <path> --load <h2load-raw> --pass <n>`.

  Boundary: the dump file the route wrote, the raw `h2load` output file, and this executable's
  stdout. Nothing inside the route or the runtime is reached.

  Measurement construction: `--dump` is parsed as `h2-stage key=value ...` single-line records
  (`request`, `connection`, `stream`, the monotonic nanosecond stage timestamps `accept`, `read`,
  `decode`, `stream-open`, `handler-start`, `handler-done`, `response-encode`, `write-complete`,
  and the route's per-request crossing counters `spawns`, `channel`, `outcome-awaits`). The
  connection `accept` timestamp is taken once per connection, so the per-request stages are
  measured from `read` onward: `read-decode`, `decode-stream-open`, `stream-open-handler-start`,
  `handler-start-handler-done`, `handler-done-response-encode`, `response-encode-write-complete`,
  and `route-span` (`write-complete - read`). The connection-scoped `accept` to first `read`
  interval is reported separately as `connection-setup` (one sample per connection). Per-stage
  p50 and p99 are nearest-rank; every latency line also carries the sample count and min/max.
  Crossing counters are reported per sampled request as min, mean, and max.

  Decomposition-v2 rows: the measured stage rows are labelled `route-counter` (the route's own
  stage instrument emitted the timestamp); the client-observed total is read from the raw `h2load`
  output (`request` row's median and p99), and `client-loopback` is that client total minus the
  route span, labelled `bench-side` (client stack, kernel loopback, scheduling outside the route
  timestamps); the `remainder` row is the route span minus the sum of the per-stage medians,
  labelled `not-instrumented` (the non-additivity of per-stage medians plus any route-span time
  not attributed by the stage medians). The three groups sum to the client-observed total. Only
  the actually-instrumented stage rows are subtracted from the route span; no mirror component is
  used as a denominator.

  Metadata: `timestamp`, `lean_version`, and `git_head` follow the other bench executables'
  keyed meta convention; the caveat line is printed unconditionally and records that these are
  workstation development-loop baselines and canonical figures come from the leased reference
  gcloud instance.
-/
import Std.Data.HashMap

namespace H2StageAnalyze

/-- One parsed `h2-stage` dump record. -/
structure Record where
  request : Nat
  connection : Nat
  stream : Nat
  accept : Nat
  read : Nat
  decode : Nat
  streamOpen : Nat
  handlerStart : Nat
  handlerDone : Nat
  responseEncode : Nat
  writeComplete : Nat
  spawns : Nat
  channel : Nat
  outcomeAwaits : Nat
deriving Repr

/-- Options for one analyzer invocation. -/
structure Options where
  dump : String
  load : String
  pass : Nat := 1

def usage : String :=
  "usage: bench-h2-stage --dump <path> --load <h2load-raw> [--pass <n>]"

private def parseNatural (flag value : String) : IO Nat := do
  match value.toNat? with
  | some n => pure n
  | none =>
      throw (IO.userError s!"{flag} expects a natural number, got {reprStr value}")

private def parseArgsAux (args : List String) (dump? : Option String) (load? : Option String)
    (pass : Nat) : IO Options := do
  match args with
  | [] =>
      match dump?, load? with
      | some dump, some load => pure { dump := dump, load := load, pass := pass }
      | none, _ => throw (IO.userError s!"--dump is required\n{usage}")
      | _, none => throw (IO.userError s!"--load is required\n{usage}")
  | "--dump" :: value :: rest => parseArgsAux rest (some value) load? pass
  | "--load" :: value :: rest => parseArgsAux rest dump? (some value) pass
  | "--pass" :: value :: rest => do
      let pass ← parseNatural "--pass" value
      parseArgsAux rest dump? load? pass
  | "-h" :: _ => throw (IO.userError usage)
  | "--help" :: _ => throw (IO.userError usage)
  | arg :: _ => throw (IO.userError s!"unknown argument {arg}\n{usage}")

def parseArgs (args : List String) : IO Options :=
  parseArgsAux args none none 1

private def fieldNat (fields : List (String × String)) (key : String) : Option Nat := do
  let value ← (fields.find? (fun entry => entry.1 == key)).map (fun entry => entry.2)
  String.toNat? value

/-- Parse one key=value dump line. Returns `none` for a line that is not a complete record. -/
def parseRecord (line : String) : Option Record := do
  let tokens := (line.splitOn " ").filter (· != "")
  match tokens with
  | "h2-stage" :: rest =>
      let mut fields : List (String × String) := []
      for token in rest do
        match token.splitOn "=" with
        | [key, value] => fields := fields ++ [(key, value)]
        | _ => pure ()
      let request ← fieldNat fields "request"
      let connection ← fieldNat fields "connection"
      let stream ← fieldNat fields "stream"
      let accept ← fieldNat fields "accept"
      let read ← fieldNat fields "read"
      let decode ← fieldNat fields "decode"
      let streamOpen ← fieldNat fields "stream-open"
      let handlerStart ← fieldNat fields "handler-start"
      let handlerDone ← fieldNat fields "handler-done"
      let responseEncode ← fieldNat fields "response-encode"
      let writeComplete ← fieldNat fields "write-complete"
      let spawns ← fieldNat fields "spawns"
      let channel ← fieldNat fields "channel"
      let outcomeAwaits ← fieldNat fields "outcome-awaits"
      pure
        { request := request, connection := connection, stream := stream, accept := accept,
          read := read, decode := decode, streamOpen := streamOpen,
          handlerStart := handlerStart, handlerDone := handlerDone,
          responseEncode := responseEncode, writeComplete := writeComplete,
          spawns := spawns, channel := channel, outcomeAwaits := outcomeAwaits }
  | _ => none

/-- Nearest-rank percentile over an ascending-sorted array of nanosecond samples. -/
def percentile (sorted : Array Nat) (percent : Nat) : Nat :=
  if sorted.isEmpty then
    0
  else
    let n := sorted.size
    let rank := (percent * n + 99) / 100
    let index := if rank == 0 then 0 else rank - 1
    sorted[index.min (n - 1)]!

private def padLeft2 (n : Nat) : String :=
  let text := toString n
  if text.length >= 2 then text else "0" ++ text

private def padLeft3 (n : Nat) : String :=
  let text := toString n
  if text.length >= 3 then text
  else if text.length == 2 then "0" ++ text
  else if text.length == 1 then "00" ++ text
  else text

private def padLeft6 (n : Nat) : String :=
  let text := toString n
  if text.length >= 6 then text
  else String.ofList (List.replicate (6 - text.length) '0') ++ text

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

def formatMean (sum count : Nat) : String :=
  if count == 0 then "0.00"
  else
    let scaled := (sum * 100) / count
    s!"{scaled / 100}.{padLeft2 (scaled % 100)}"

def formatFraction6 (numerator denominator : Nat) : String :=
  if denominator == 0 then "0.000000"
  else
    let scaled := (numerator * 1_000_000) / denominator
    s!"{scaled / 1_000_000}.{padLeft6 (scaled % 1_000_000)}"

/-- Parse a decimal number with an optional fractional part into a numerator and a power of ten. -/
private def parseDecimalScaled (text : String) : Option (Nat × Nat) := do
  match text.splitOn "." with
  | [whole] =>
      match whole.toNat? with
      | some n => pure (n, 1)
      | none => none
  | [whole, fraction] =>
      if fraction.isEmpty || !fraction.all Char.isDigit then none
      else
        match whole.toNat?, fraction.toNat? with
        | some w, some f => pure (w * 10 ^ fraction.length + f, 10 ^ fraction.length)
        | _, _ => none
  | _ => none

/-- Parse an `h2load` latency token (`211us`, `1.23ms`, `367ns`, `2.5s`) to nanoseconds. -/
def parseLatencyNanos (token : String) : Option Nat := do
  let chars := token.toList
  let suffix := String.ofList (chars.reverse.takeWhile Char.isAlpha).reverse
  let numberPart := String.ofList (chars.takeWhile (fun c => !Char.isAlpha c))
  let (scaled, denom) ← parseDecimalScaled numberPart
  let multiplier ← match suffix with
    | "ns" => some (1 : Nat)
    | "us" => some (1000 : Nat)
    | "ms" => some (1_000_000 : Nat)
    | "s" => some (1_000_000_000 : Nat)
    | _ => none
  pure (scaled * multiplier / denom)

/-- The client-observed request median and p99 from raw `h2load` output. -/
def parseH2load (text : String) : Option (Nat × Nat) := do
  let lines := text.splitOn "\n"
  let mut medianCol? : Option Nat := none
  let mut p99Col? : Option Nat := none
  let mut result? : Option (Nat × Nat) := none
  for line in lines do
    if result?.isNone then
      let tokens := (line.splitOn " ").filter (· != "")
      if medianCol?.isNone then
        let medianIdx? := tokens.findIdx? (· == "median")
        let p99Idx? := tokens.findIdx? (· == "p99")
        match medianIdx?, p99Idx? with
        | some m, some p => medianCol? := some m; p99Col? := some p
        | _, _ => pure ()
      else
        match medianCol?, p99Col? with
        | some m, some p =>
            if tokens.head? == some "request" then
              match tokens.findIdx? (· == ":") with
              | some colon =>
                  match tokens[colon + m + 1]?, tokens[colon + p + 1]? with
                  | some medianTok, some p99Tok =>
                      match parseLatencyNanos medianTok, parseLatencyNanos p99Tok with
                      | some medianNs, some p99Ns => result? := some (medianNs, p99Ns)
                      | _, _ => pure ()
                  | _, _ => pure ()
              | none => pure ()
        | _, _ => pure ()
  result?

private def summarize (samples : Array Nat) : Nat × Nat × Nat × Nat :=
  if samples.isEmpty then (0, 0, 0, 0)
  else
    let sorted := (samples.toList.mergeSort (· ≤ ·)).toArray
    let n := sorted.size
    (n, sorted[0]!, percentile sorted 50, percentile sorted 99)

private def sortedStats (samples : Array Nat) : Nat × Nat × Nat :=
  if samples.isEmpty then (0, 0, 0)
  else
    let sorted := (samples.toList.mergeSort (· ≤ ·)).toArray
    (sorted[0]!, sorted[sorted.size - 1]!, samples.foldl (fun acc n => acc + n) 0)

/-- The six per-request stages from `read` onward plus the route span, in pipeline order. -/
structure StageSpec where
  name : String
  duration : Record → Nat

def stageSpecs : Array StageSpec :=
  #[
    { name := "read-decode", duration := fun r => r.decode - r.read },
    { name := "decode-stream-open", duration := fun r => r.streamOpen - r.decode },
    { name := "stream-open-handler-start", duration := fun r => r.handlerStart - r.streamOpen },
    { name := "handler-start-handler-done", duration := fun r => r.handlerDone - r.handlerStart },
    { name := "handler-done-response-encode", duration := fun r => r.responseEncode - r.handlerDone },
    { name := "response-encode-write-complete",
      duration := fun r => r.writeComplete - r.responseEncode },
    { name := "route-span", duration := fun r => r.writeComplete - r.read }
  ]

def recordOrdered (r : Record) : Bool :=
  r.read != 0 && r.decode != 0 && r.streamOpen != 0 && r.handlerStart != 0 &&
    r.handlerDone != 0 && r.responseEncode != 0 && r.writeComplete != 0 &&
    r.read ≤ r.decode && r.decode ≤ r.streamOpen && r.streamOpen ≤ r.handlerStart &&
    r.handlerStart ≤ r.handlerDone && r.handlerDone ≤ r.responseEncode &&
    r.responseEncode ≤ r.writeComplete

/-- One connection's accept-to-first-read interval from the smallest sampled `read` it emitted. -/
def connectionSetup (records : Array Record) : Array Nat := Id.run do
  let mut byConnection : Std.HashMap Nat (Nat × Nat) := {}
  for r in records do
    if r.accept != 0 && r.read != 0 && r.accept ≤ r.read then
      match byConnection.get? r.connection with
      | none => byConnection := byConnection.insert r.connection (r.accept, r.read)
      | some (accept, firstRead) =>
          if r.read < firstRead then
            byConnection := byConnection.insert r.connection (accept, r.read)
  let mut samples : Array Nat := #[]
  for (_, (accept, firstRead)) in byConnection.toList do
    samples := samples.push (firstRead - accept)
  pure samples

structure CrossingSpec where
  name : String
  value : Record → Nat

def crossingSpecs : Array CrossingSpec :=
  #[
    { name := "spawns", value := fun r => r.spawns },
    { name := "channel", value := fun r => r.channel },
    { name := "outcome-awaits", value := fun r => r.outcomeAwaits }
  ]

def runMetaCommand (label cmd : String) (args : Array String) : IO String := do
  let stdout ← IO.Process.output { cmd := cmd, args := args }
  if stdout.exitCode != 0 then
    throw (IO.userError
      s!"{label}: command {cmd} exited {stdout.exitCode}: {stdout.stderr.trimAscii.toString}")
  match stdout.stdout.splitOn "\n" with
  | line :: _ =>
      if line.isEmpty then
        throw (IO.userError s!"{label}: command {cmd} printed no output")
      pure line
  | [] => throw (IO.userError s!"{label}: command {cmd} printed no output")

def run (options : Options) : IO UInt32 := do
  let dumpText ← IO.FS.readFile options.dump
  let loadText ← IO.FS.readFile options.load
  let mut records : Array Record := #[]
  let mut totalLines := 0
  for line in dumpText.splitOn "\n" do
    if !line.isEmpty then
      totalLines := totalLines + 1
      match parseRecord line with
      | some record => records := records.push record
      | none =>
          throw (IO.userError
            s!"bench-h2-stage: malformed dump record at line {totalLines}: {line}")
  let ordered := records.filter recordOrdered
  let connectionSamples := connectionSetup records
  let timestamp ← runMetaCommand "timestamp" "date" #["-u", "+%Y-%m-%dT%H:%M:%SZ"]
  let leanVersion ← runMetaCommand "lean_version" "lean" #["--version"]
  let gitHead ← runMetaCommand "git_head" "git" #["rev-parse", "--short", "HEAD"]
  let stageRowNames :=
    String.intercalate " " ((stageSpecs.map StageSpec.name).toList ++ ["connection-setup"])
  IO.println s!"stage-meta timestamp={timestamp}"
  IO.println s!"stage-meta lean_version={leanVersion}"
  IO.println s!"stage-meta git_head={gitHead}"
  IO.println s!"stage-meta pass={options.pass}"
  IO.println s!"stage-meta dump={options.dump}"
  IO.println s!"stage-meta load={options.load}"
  IO.println s!"stage-meta records={ordered.size}/{totalLines}"
  IO.println s!"stage-meta stage_rows={stageRowNames}"
  IO.println "stage-meta provenance=route-counter for the route stage timestamps and crossing counts; bench-side for the client-observed loopback/client row; not-instrumented for the remainder"
  IO.println "stage-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance"
  (← IO.getStdout).flush

  let mut stageP50 : List (String × Nat) := []
  let mut stageP99 : List (String × Nat) := []
  for spec in stageSpecs do
    let samples := ordered.map spec.duration
    let (count, _, p50, p99) := summarize samples
    let (minNs, maxNs, _) := sortedStats samples
    IO.println s!"stage latency {spec.name} pass={options.pass} samples={count} min={formatLatencyNanos minNs} p50={formatLatencyNanos p50} p99={formatLatencyNanos p99} max={formatLatencyNanos maxNs}"
    stageP50 := stageP50 ++ [(spec.name, p50)]
    stageP99 := stageP99 ++ [(spec.name, p99)]
  do
    let samples := connectionSamples
    let (count, _, p50, p99) := summarize samples
    let (minNs, maxNs, _) := sortedStats samples
    IO.println s!"stage latency connection-setup pass={options.pass} samples={count} min={formatLatencyNanos minNs} p50={formatLatencyNanos p50} p99={formatLatencyNanos p99} max={formatLatencyNanos maxNs}"
  for spec in crossingSpecs do
    let values := records.map spec.value
    let (minValue, maxValue, sum) := sortedStats values
    IO.println s!"stage crossing {spec.name} pass={options.pass} samples={values.size} mean={formatMean sum values.size} min={minValue} max={maxValue}"
  match parseH2load loadText with
  | none => throw (IO.userError s!"bench-h2-stage: could not read the request median/p99 from {options.load}")
  | some (clientP50, clientP99) => do
      IO.println s!"stage client pass={options.pass} p50={formatLatencyNanos clientP50} p99={formatLatencyNanos clientP99}"
      (← IO.getStdout).flush
      -- Decomposition-v2 rows: the seven measured route rows carry provenance route-counter; the
      -- client/loopback share is a separate bench-side row; the remainder is not-instrumented.
      let mut stageSumP50 := 0
      let mut stageSumP99 := 0
      for (name, p50) in stageP50 do
        if name != "route-span" then
          stageSumP50 := stageSumP50 + p50
      for (name, p99) in stageP99 do
        if name != "route-span" then
          stageSumP99 := stageSumP99 + p99
      let routeSpanP50 := (stageP50.find? (·.1 == "route-span")).map (·.2) |>.getD 0
      let routeSpanP99 := (stageP99.find? (·.1 == "route-span")).map (·.2) |>.getD 0
      for (name, p50) in stageP50 do
        let p99 := (stageP99.find? (·.1 == name)).map (·.2) |>.getD 0
        IO.println s!"stage decomposition {name} pass={options.pass} provenance=route-counter p50_ns={p50} p99_ns={p99}"
      let loopclientP50 : Int := Int.ofNat clientP50 - Int.ofNat routeSpanP50
      let loopclientP99 : Int := Int.ofNat clientP99 - Int.ofNat routeSpanP99
      IO.println s!"stage decomposition client-loopback pass={options.pass} provenance=bench-side p50_ns={loopclientP50} p99_ns={loopclientP99}"
      let remainderP50 : Int := Int.ofNat routeSpanP50 - Int.ofNat stageSumP50
      let remainderP99 : Int := Int.ofNat routeSpanP99 - Int.ofNat stageSumP99
      IO.println s!"stage decomposition remainder pass={options.pass} provenance=not-instrumented p50_ns={remainderP50} p99_ns={remainderP99}"
      (← IO.getStdout).flush
  pure 0

end H2StageAnalyze

open H2StageAnalyze

def main (args : List String) : IO UInt32 := do
  try
    let options ← parseArgs args
    let code ← run options
    (← IO.getStdout).flush
    (← IO.getStderr).flush
    IO.Process.exit code.toUInt8
  catch error =>
    IO.eprintln s!"bench-h2-stage: {error}"
    (← IO.getStderr).flush
    IO.Process.exit (1 : UInt8)

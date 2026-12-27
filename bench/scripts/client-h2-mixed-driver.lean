/-
  Loopback TLS mixed HTTP/2/HTTP/1.1 client benchmark driver for the public
  `TransportLeanin.Client` surface.

  Actor: Lean caller tasks pinned across one benchmark-owned `LeanIn.Runtime.Executor`
  (`--workers 1|2|4|8`), sharing one `TransportLeanin.Client` configured with
  `protocol := .negotiate` and `h2ReceiveWindow := { initialStreamWindowSize,
  connectionReceiveWindow, windowUpdateThreshold }`. Two loopback peers from
  `bench/scripts/http2-mixed-peer.c` serve HTTPS: the H1 peer selects ALPN `http/1.1`
  (`--h1-port`, Blob paths) and the H2 peer selects ALPN `h2` (`--h2-port`, Cosmos/large
  paths), so `.negotiate` selects HTTP/1.1 for the H1 origin and HTTP/2 for the H2 origin.

  Workloads:
    * `blob-small`: closed-loop `Client.run` GET `/blob/page` (4096 B) over HTTPS to the H1
      port, concurrency slots each taking their floor/remainder share of `--requests`.
    * `blob-large`: `.streaming` non-retaining (`retainBody := false`) GET `/blob/large`
      (body `--large-bytes`) to the H1 port, TTFB to `.head`, per-stream total latency and
      piece count; terminal metadata with empty body.
    * `cosmos-h2` / `cosmos-h1`: deterministic mix over `/cosmos/manifest100` (81920 B),
      `/cosmos/manifest500` (184320 B), `/cosmos/slice` (1048576 B), `/cosmos/title`
      (204800 B), `/cosmos/point` (3072 B) and `/cosmos/body` (400 B) with weights
      4:2:1:2:4:4, `.streaming` retaining over the H2 or H1 peer; expected version major 2
      for H2 and 1 for H1.
    * `mixed`: one shared Executor and Client; `--requests` closed-loop `/blob/page` small
      GETs at `--concurrency` on the H1 port concurrently with 2 `/blob/large` non-retaining
      H2 streams (coalesced when `--coalesce-chunk-size > 0`) and 4 Cosmos H2 queries; records
      small completions while large streams are active, maximum monotone gap between those
      completions, and large data pieces observed while small requests are in flight.
    * `coalesce`: H2 `.streaming` non-retaining `/blob/large` streams (`--requests`) with
      `coalesceChunkSize` none (0) or the configured value.

  Boundary: public `Client.run`, `Client.openStream` and `StreamHandle` operations
  (`next?`, `await`, `cancel`), the loopback peers, `/proc/self/stat` CPU ticks,
  `/proc/self/status` `VmRSS`/`VmHWM`, and `IO.monoNanosNow`. No client, pool or connection
  private state is named.

  Validation: every response is validated structurally for status 200, expected version
  major (1 for H1, 2 for H2), exact body length and the peer's deterministic byte pattern
  (byte i = i % 251) at sampled offsets (piece first/middle/last and full-body quarter/end
  samples), with no data loss. Any mismatch or typed failure increments `failed`, prints a
  diagnostic on stderr and makes the driver exit nonzero. No measured value is asserted.

  Output: exactly one keyed `h2mixdriver` row on stdout with the fixed key order; the caller
  adds peer observations and emits the recorded `h2mix` row.
-/
import TransportLeanin
import TransportLeanin.Client
import Http.Client.Config
import Http.Client.Request
import Http.H2.Connection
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

namespace ClientH2MixedBench

abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error
abbrev Push := LeanIn.Task.Item → BaseIO Unit

structure Options where
  h1Port : Nat := 0
  h2Port : Nat := 0
  host : String := "localhost"
  ca : String := ""
  workers : Nat := 1
  workload : String := ""
  concurrency : Nat := 1
  requests : Nat := 0
  maxConnections : Nat := 4
  pendingLimit : Nat := 64
  largeBytes : Nat := 16777216
  h2StreamWindow : Nat := 65535
  h2ConnectionWindow : Nat := 65535
  h2UpdateThreshold : Nat := 0
  coalesceChunkSize : Nat := 0
  clkTck : Nat := 100
  help : Bool := false

structure Result where
  completed : Nat := 0
  failed : Nat := 0
  latencies : Array Nat := #[]
  ttfbs : Array Nat := #[]
  pieces : Nat := 0
  bodyBytes : Nat := 0
  sawMajor1 : Nat := 0
  sawMajor2 : Nat := 0
  errors : Array String := #[]
  wallNanos : Nat := 0
  cpuTicks : Nat := 0
  rssBefore : Nat := 0
  rssAfter : Nat := 0
  rssPeak : Nat := 0
  opCount : Nat := 0
  largeActiveSmallDone : Nat := 0
  largeSmallMaxGapNanos : Nat := 0
  largePiecesDuringSmall : Nat := 0

structure StreamSuccess where
  ttfbNanos : Nat
  totalNanos : Nat
  pieces : Nat
  bytes : Nat
  major : Nat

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

def parseStatusKib (content : String) (key : String) : Option Nat :=
  Id.run do
    let prefixStr := key ++ ":"
    for line in content.splitOn "\n" do
      if line.startsWith prefixStr then
        let rest := (line.drop prefixStr.length).trimAscii.toString
        match rest.splitOn " " with
        | head :: _ => return head.toNat?
        | [] => return none
    return none

def readStatusKib (key : String) : IO Nat := do
  let content ← IO.FS.readFile "/proc/self/status"
  match parseStatusKib content key with
  | some value => pure value
  | none => throw (IO.userError s!"could not parse {key} from /proc/self/status")

def readRssKib : IO Nat := readStatusKib "VmRSS"
def readHwmKib : IO Nat := readStatusKib "VmHWM"

def cpuDelta (after before : Nat) : Nat :=
  if after >= before then after - before else 0

/-! ## Deterministic expected content and validation -/

def expectedByte (offset : Nat) : UInt8 :=
  UInt8.ofNat (offset % 251)

def sampleMatches (bytes : ByteArray) (offset : Nat) : Bool :=
  if bytes.isEmpty then
    false
  else
    let last := bytes.size - 1
    let mid := bytes.size / 2
    bytes[0]! == expectedByte offset
      && bytes[mid]! == expectedByte (offset + mid)
      && bytes[last]! == expectedByte (offset + last)

def sampleBody (bytes : ByteArray) (expectedLen : Nat) : Bool :=
  if bytes.size != expectedLen then
    false
  else if expectedLen == 0 then
    true
  else
    let offsets :=
      [0, expectedLen / 4, expectedLen / 2, (expectedLen * 3) / 4, expectedLen - 1]
    offsets.all fun off => bytes[off]! == expectedByte off

def describeEvent : Http.Session.StreamEvent → String
  | .head response => s!"head(status={response.status.code})"
  | .data bytes => s!"data({bytes.size} bytes)"
  | .trailers fields => s!"trailers({fields.size} fields)"
  | .end => "end"
  | .piece _ => "piece"
  | .message _ => "message"

def describeEventOpt : Option Http.Session.StreamEvent → String
  | none => "none"
  | some event => describeEvent event

def checkBuffered (label : String) (expectedMajor expectedLen : Nat)
    (response : Response) : Option String :=
  if response.status.code != 200 then
    some s!"{label}: status {response.status.code}, expected 200"
  else if response.version.major != expectedMajor then
    some s!"{label}: version major {response.version.major}, expected {expectedMajor}"
  else if response.body.size != expectedLen then
    some s!"{label}: body {response.body.size} bytes, expected {expectedLen}"
  else if !sampleBody response.body expectedLen then
    some s!"{label}: body pattern mismatch at sampled offsets"
  else
    none

def checkHead (label : String) (expectedMajor : Nat)
    (response : Http.StreamResponse) : Option String :=
  if response.status.code != 200 then
    some s!"{label}: head status {response.status.code}, expected 200"
  else if response.version.major != expectedMajor then
    some s!"{label}: head version major {response.version.major}, expected {expectedMajor}"
  else
    none

def checkTerminal (label : String) (retain : Bool) (expectedLen expectedMajor : Nat)
    (response : Response) : Option String :=
  if response.status.code != 200 then
    some s!"{label}: await status {response.status.code}, expected 200"
  else if response.version.major != expectedMajor then
    some s!"{label}: await version major {response.version.major}, expected {expectedMajor}"
  else if !retain then
    if response.body.size != 0 then
      some s!"{label}: non-retaining await body has {response.body.size} bytes, expected 0"
    else
      none
  else if response.body.size != expectedLen then
    some s!"{label}: retaining await body has {response.body.size} bytes, expected {expectedLen}"
  else if !sampleBody response.body expectedLen then
    some s!"{label}: retaining await body pattern mismatch at sampled offsets"
  else
    none

def accumulateSuccess (r : Result) (s : StreamSuccess) : Result :=
  let r := { r with
    completed := r.completed + 1
    latencies := r.latencies.push s.totalNanos
    ttfbs := r.ttfbs.push s.ttfbNanos
    pieces := r.pieces + s.pieces
    bodyBytes := r.bodyBytes + s.bytes }
  if s.major == 1 then
    { r with sawMajor1 := r.sawMajor1 + 1 }
  else if s.major == 2 then
    { r with sawMajor2 := r.sawMajor2 + 1 }
  else
    r

def appendErrors (a b : Array String) : Array String :=
  Id.run do
    let mut r := a
    for error in b do
      if r.size < 8 then
        r := r.push error
    return r

def accumulateFailure (r : Result) (detail : String) : Result :=
  { r with
    failed := r.failed + 1
    errors := appendErrors r.errors #[detail] }

def Result.merge (a b : Result) : Result :=
  { completed := a.completed + b.completed
    failed := a.failed + b.failed
    latencies := a.latencies ++ b.latencies
    ttfbs := a.ttfbs ++ b.ttfbs
    pieces := a.pieces + b.pieces
    bodyBytes := a.bodyBytes + b.bodyBytes
    sawMajor1 := a.sawMajor1 + b.sawMajor1
    sawMajor2 := a.sawMajor2 + b.sawMajor2
    errors := appendErrors a.errors b.errors }

/-! ## Workload specs -/

def effectiveRequests (opts : Options) : Nat :=
  if opts.requests > 0 then
    opts.requests
  else
    match opts.workload with
    | "blob-small" => 1000
    | "blob-large" => opts.concurrency
    | "cosmos-h2" => 120
    | "cosmos-h1" => 120
    | "mixed" => 400
    | "coalesce" => 4
    | _ => 1

def totalOpsFor (opts : Options) : Nat :=
  let base := effectiveRequests opts
  if opts.workload == "mixed" then base + 2 + 4 else base

def requestFor (opts : Options) (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "https", host := opts.host, port := some port, path := path } }

def makeConfig (opts : Options) : TransportLeanin.Client.Config :=
  let bodyBound := max (opts.largeBytes + 1048576) 2097152
  { connection := {
      protocol := .negotiate
      tls := { verification := { caFile := some opts.ca } }
      recvChunkSize := 65536
      h2ReceiveWindow := {
        initialStreamWindowSize := opts.h2StreamWindow
        connectionReceiveWindow := opts.h2ConnectionWindow
        windowUpdateThreshold := opts.h2UpdateThreshold } }
    retry := { maxAttempts := 1 }
    maxBodyBytes := bodyBound
    maxConnections := opts.maxConnections
    pendingLimit := opts.pendingLimit
    drainDeadlineMs := 5000 }

/-- Deterministic Cosmos path mix with weights 4:2:1:2:4:4 (17-slot cycle). -/
def cosmosPathFor (index : Nat) : String × Nat :=
  let r := index % 17
  if r < 4 then
    ("/cosmos/manifest100", 81920)
  else if r < 6 then
    ("/cosmos/manifest500", 184320)
  else if r < 7 then
    ("/cosmos/slice", 1048576)
  else if r < 9 then
    ("/cosmos/title", 204800)
  else if r < 13 then
    ("/cosmos/point", 3072)
  else
    ("/cosmos/body", 400)

def coalesceSpec (opts : Options) : String × Nat :=
  if opts.largeBytes >= 65536 then
    ("/blob/large", opts.largeBytes)
  else
    ("/cosmos/slice", 1048576)

/-! ## Request execution -/

def bufferedGet (client : Client) (opts : Options) (port : Nat) (path : String)
    (expectedLen expectedMajor : Nat) (label : String) :
    LeanIn.Task.Async (Except String StreamSuccess) := do
  let request := requestFor opts port path
  let start ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  match ← Client.run client request with
  | .error failure =>
      pure (.error s!"{label}: Client.run failed: {reprStr failure}")
  | .ok response =>
      let finish ← LeanIn.Task.Async.ofIO IO.monoNanosNow
      match checkBuffered label expectedMajor expectedLen response with
      | some detail => pure (.error detail)
      | none =>
          pure (.ok {
            ttfbNanos := finish - start
            totalNanos := finish - start
            pieces := 0
            bytes := expectedLen
            major := response.version.major })

partial def consumeBodyLoop (handle : StreamHandle) (expectedLen : Nat) (label : String)
    (offset pieces : Nat) (onPiece : Nat → LeanIn.Task.Async Unit) :
    LeanIn.Task.Async (Except String (Nat × Nat)) := do
  match ← StreamHandle.next? handle with
  | .error failure =>
      pure (.error s!"{label}: next? failed at offset {offset}: {reprStr failure}")
  | .ok none =>
      pure (.error s!"{label}: stream ended at offset {offset} before .end")
  | .ok (some (.data bytes)) =>
      if bytes.isEmpty then
        pure (.error s!"{label}: empty data piece at offset {offset}")
      else if offset + bytes.size > expectedLen then
        pure (.error s!"{label}: data past expected {expectedLen} bytes at offset {offset} ({bytes.size} bytes)")
      else if !sampleMatches bytes offset then
        pure (.error s!"{label}: piece endpoints at offset {offset} ({bytes.size} bytes) do not match the expected pattern")
      else do
        onPiece offset
        consumeBodyLoop handle expectedLen label (offset + bytes.size) (pieces + 1) onPiece
  | .ok (some (.trailers _)) =>
      consumeBodyLoop handle expectedLen label offset pieces onPiece
  | .ok (some (.end)) =>
      if offset != expectedLen then
        pure (.error s!"{label}: ended after {offset} bytes, expected {expectedLen}")
      else
        match ← StreamHandle.next? handle with
        | .error failure =>
            pure (.error s!"{label}: after end next? failed: {reprStr failure}")
        | .ok none => pure (.ok (pieces, offset))
        | .ok (some event) =>
            pure (.error s!"{label}: after end expected none, got {describeEvent event}")
  | .ok (some event) =>
      pure (.error s!"{label}: expected .data, .trailers or .end at offset {offset}, got {describeEvent event}")

def streamRequest (client : Client) (opts : Options) (port : Nat) (path : String)
    (expectedLen expectedMajor : Nat) (retain : Bool) (coalesce : Option Nat)
    (label : String) (onPiece : Nat → LeanIn.Task.Async Unit := fun _ => pure ()) :
    LeanIn.Task.Async (Except String StreamSuccess) := do
  let request := requestFor opts port path
  let streamOptions : Http.Session.StreamOptions :=
    { retainBody := retain, coalesceChunkSize := coalesce }
  let start ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  match ← Client.openStream client request .streaming (options := streamOptions) with
  | .error failure =>
      pure (.error s!"{label}: openStream failed: {reprStr failure}")
  | .ok handle =>
      match ← StreamHandle.next? handle with
      | .error failure => do
          let _ ← StreamHandle.cancel handle
          pure (.error s!"{label}: head next? failed: {reprStr failure}")
      | .ok none => do
          let _ ← StreamHandle.cancel handle
          pure (.error s!"{label}: stream ended with no head event")
      | .ok (some (.head head)) =>
          let headTime ← LeanIn.Task.Async.ofIO IO.monoNanosNow
          match checkHead label expectedMajor head with
          | some detail => do
              let _ ← StreamHandle.cancel handle
              pure (.error detail)
          | none =>
              match ← consumeBodyLoop handle expectedLen label 0 0 onPiece with
              | .error detail => do
                  let _ ← StreamHandle.cancel handle
                  pure (.error detail)
              | .ok (pieces, _) =>
                  match ← StreamHandle.await handle with
                  | .error failure =>
                      pure (.error s!"{label}: await failed: {reprStr failure}")
                  | .ok response =>
                      let endTime ← LeanIn.Task.Async.ofIO IO.monoNanosNow
                      match checkTerminal label retain expectedLen expectedMajor response with
                      | some detail => pure (.error detail)
                      | none =>
                          pure (.ok {
                            ttfbNanos := headTime - start
                            totalNanos := endTime - start
                            pieces := pieces
                            bytes := expectedLen
                            major := response.version.major })
      | .ok (some event) => do
          let _ ← StreamHandle.cancel handle
          pure (.error s!"{label}: expected .head, got {describeEvent event}")

/-! ## Per-workload jobs -/

def loopBuffered (client : Client) (opts : Options) (port : Nat) (path : String)
    (expectedLen expectedMajor : Nat) (seed count : Nat) :
    LeanIn.Task.Async Result := do
  let mut r : Result := {}
  for i in [0:count] do
    let label := s!"{opts.workload}:{seed}:{i}"
    match ← bufferedGet client opts port path expectedLen expectedMajor label with
    | .ok s => r := accumulateSuccess r s
    | .error detail => r := accumulateFailure r detail
  pure r

def loopStreaming (client : Client) (opts : Options) (port : Nat) (path : String)
    (expectedLen expectedMajor : Nat) (retain : Bool) (coalesce : Option Nat)
    (seed count : Nat) : LeanIn.Task.Async Result := do
  let mut r : Result := {}
  for i in [0:count] do
    let label := s!"{opts.workload}:{seed}:{i}"
    match ← streamRequest client opts port path expectedLen expectedMajor retain coalesce label with
    | .ok s => r := accumulateSuccess r s
    | .error detail => r := accumulateFailure r detail
  pure r

def loopCosmos (client : Client) (opts : Options) (port : Nat) (expectedMajor : Nat)
    (seed count : Nat) : LeanIn.Task.Async Result := do
  let mut r : Result := {}
  let conc := max opts.concurrency 1
  for i in [0:count] do
    let idx := seed + i * conc
    let (path, len) := cosmosPathFor idx
    let label := s!"{opts.workload}:{seed}:{i}"
    match ← streamRequest client opts port path len expectedMajor true none label with
    | .ok s => r := accumulateSuccess r s
    | .error detail => r := accumulateFailure r detail
  pure r

def simpleJob (client : Client) (opts : Options) (seed quota : Nat) :
    LeanIn.Task.Async Result := do
  match opts.workload with
  | "blob-small" =>
      loopBuffered client opts opts.h1Port "/blob/page" 4096 1 seed quota
  | "blob-large" =>
      loopStreaming client opts opts.h1Port "/blob/large" opts.largeBytes 1 false none seed quota
  | "cosmos-h2" =>
      loopCosmos client opts opts.h2Port 2 seed quota
  | "cosmos-h1" =>
      loopCosmos client opts opts.h1Port 1 seed quota
  | "coalesce" =>
      let (path, len) := coalesceSpec opts
      let coalesce := if opts.coalesceChunkSize > 0 then some opts.coalesceChunkSize else none
      loopStreaming client opts opts.h2Port path len 2 false coalesce seed quota
  | _ =>
      pure { failed := quota, errors := #[s!"unknown workload: {opts.workload}"] }

/-! ## Shared mixed-workload counters -/

structure MixedState where
  smallInFlight : Nat := 0
  largeActive : Nat := 0
  largeActiveSmallDone : Nat := 0
  maxSmallGapNanos : Nat := 0
  lastSmallDuringLarge : Option Nat := none
  largePiecesDuringSmall : Nat := 0

structure MixedCounters where
  lock : Std.Mutex MixedState

def MixedCounters.new : IO MixedCounters := do
  pure { lock := ← Std.Mutex.new ({ } : MixedState) }

def MixedCounters.smallStarted (c : MixedCounters) : IO Unit :=
  c.lock.atomically do
    let s ← get
    set { s with smallInFlight := s.smallInFlight + 1 }

def MixedCounters.smallTaskEnded (c : MixedCounters) : IO Unit :=
  c.lock.atomically do
    let s ← get
    set { s with smallInFlight := if s.smallInFlight > 0 then s.smallInFlight - 1 else 0 }

def MixedCounters.smallCompletion (c : MixedCounters) (now : Nat) : IO Unit :=
  c.lock.atomically do
    let s ← get
    if s.largeActive > 0 then
      let (newMax, newLast) :=
        match s.lastSmallDuringLarge with
        | some last =>
            let gap := if now >= last then now - last else 0
            (if gap > s.maxSmallGapNanos then gap else s.maxSmallGapNanos, some now)
        | none => (s.maxSmallGapNanos, some now)
      set { s with
        largeActiveSmallDone := s.largeActiveSmallDone + 1
        maxSmallGapNanos := newMax
        lastSmallDuringLarge := newLast }
    else
      set { s with lastSmallDuringLarge := none }

def MixedCounters.largeStarted (c : MixedCounters) : IO Unit :=
  c.lock.atomically do
    let s0 ← get
    let s := if s0.largeActive == 0 then { s0 with lastSmallDuringLarge := none } else s0
    set { s with largeActive := s.largeActive + 1 }

def MixedCounters.largeEnded (c : MixedCounters) : IO Unit :=
  c.lock.atomically do
    let s ← get
    let active := if s.largeActive > 0 then s.largeActive - 1 else 0
    set { s with
      largeActive := active
      lastSmallDuringLarge := if active == 0 then none else s.lastSmallDuringLarge }

def MixedCounters.largePiece (c : MixedCounters) : IO Unit :=
  c.lock.atomically do
    let s ← get
    if s.smallInFlight > 0 then
      set { s with largePiecesDuringSmall := s.largePiecesDuringSmall + 1 }
    else
      pure ()

def MixedCounters.snapshot (c : MixedCounters) : IO MixedState :=
  c.lock.atomically get

def mixedSmallJob (client : Client) (opts : Options) (counters : MixedCounters)
    (seed quota : Nat) : LeanIn.Task.Async Result := do
  if quota == 0 then
    pure {}
  else do
    LeanIn.Task.Async.ofIO (counters.smallStarted)
    let mut r : Result := {}
    for i in [0:quota] do
      let label := s!"mixed-small:{seed}:{i}"
      match ← bufferedGet client opts opts.h1Port "/blob/page" 4096 1 label with
      | .ok s =>
          r := accumulateSuccess r s
          let now ← LeanIn.Task.Async.ofIO IO.monoNanosNow
          LeanIn.Task.Async.ofIO (counters.smallCompletion now)
      | .error detail => r := accumulateFailure r detail
    LeanIn.Task.Async.ofIO (counters.smallTaskEnded)
    pure r

def mixedLargeJob (client : Client) (opts : Options) (counters : MixedCounters)
    (idx : Nat) : LeanIn.Task.Async Result := do
  LeanIn.Task.Async.ofIO (counters.largeStarted)
  let coalesce := if opts.coalesceChunkSize > 0 then some opts.coalesceChunkSize else none
  let outcome ← streamRequest client opts opts.h2Port "/blob/large" opts.largeBytes 2 false
    coalesce s!"mixed-large:{idx}" (fun _ => LeanIn.Task.Async.ofIO (counters.largePiece))
  LeanIn.Task.Async.ofIO (counters.largeEnded)
  match outcome with
  | .ok s => pure (accumulateSuccess {} s)
  | .error detail => pure (accumulateFailure {} detail)

def mixedCosmosJob (client : Client) (opts : Options) (idx : Nat) :
    LeanIn.Task.Async Result := do
  let (path, len) := cosmosPathFor idx
  match ← streamRequest client opts opts.h2Port path len 2 true none s!"mixed-cosmos:{idx}" with
  | .ok s => pure (accumulateSuccess {} s)
  | .error detail => pure (accumulateFailure {} detail)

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

def runUnpinnedIO {α : Type} (push : Push) (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _ ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def workerCountFor (total workers w : Nat) : Nat :=
  Id.run do
    let base := total / workers
    let rem := total % workers
    return base + (if w < rem then 1 else 0)

def awaitEntries (entries : Array (String × Nat × Except String (LeanIn.Runtime.PinnedEntry Result))) :
    LeanIn.Task.Async Result := do
  let mut merged : Result := {}
  for entry in entries do
    let (label, weight, started) := entry
    match started with
    | .error detail =>
        merged := merged.merge { failed := weight, errors := #[s!"{label}: {detail}"] }
    | .ok pinnedEntry =>
        match ← LeanIn.Runtime.PinnedEntry.await pinnedEntry with
        | .completed result => merged := merged.merge result
        | .failed cause =>
            merged := merged.merge
              { failed := weight, errors := #[s!"{label}: pinned entry failed: {cause}"] }
        | .cancelled cause =>
            merged := merged.merge
              { failed := weight, errors := #[s!"{label}: pinned entry cancelled: {cause}"] }
        | .laneStopped =>
            merged := merged.merge
              { failed := weight, errors := #[s!"{label}: pinned entry settled laneStopped"] }
  pure merged

def runSimple {cap : Nat} (e : LeanIn.Runtime.Executor cap) (client : Client)
    (opts : Options) : LeanIn.Task.Async Result := do
  let requests := effectiveRequests opts
  let concurrency := opts.concurrency
  let rssBefore ← LeanIn.Task.Async.ofIO readRssKib
  let cpuBefore ← LeanIn.Task.Async.ofIO readSelfCpuTicks
  let wallStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let mut entries : Array (String × Nat × Except String (LeanIn.Runtime.PinnedEntry Result)) := #[]
  let mut offset := 0
  for w in [0:opts.workers] do
    let count := workerCountFor concurrency opts.workers w
    if count > 0 then
      let body := pinnedAsync (do
        let mut tasks : Array (LeanIn.Task.Task Result) := #[]
        for j in [0:count] do
          let jobIdx := offset + j
          let quota := workerCountFor requests concurrency jobIdx
          let t ← LeanIn.Task.Async.spawn (simpleJob client opts jobIdx quota)
          tasks := tasks.push t
        let mut merged : Result := {}
        for t in tasks do
          merged := merged.merge (← LeanIn.Task.Async.await t)
        pure merged)
      match ← LeanIn.Runtime.Pinned.startOn e w body with
      | .error refusal =>
          entries := entries.push
            (s!"worker{w}", count, .error s!"Pinned.startOn worker {w} refused: {reprStr refusal}")
      | .ok pinnedEntry => entries := entries.push (s!"worker{w}", count, .ok pinnedEntry)
    offset := offset + count
  let merged ← awaitEntries entries
  let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
  let rssAfter ← LeanIn.Task.Async.ofIO readRssKib
  let rssPeak ← LeanIn.Task.Async.ofIO readHwmKib
  pure { merged with
    wallNanos := wallEnd - wallStart
    cpuTicks := cpuDelta cpuAfter cpuBefore
    rssBefore := rssBefore
    rssAfter := rssAfter
    rssPeak := rssPeak
    opCount := requests }

def runMixed {cap : Nat} (e : LeanIn.Runtime.Executor cap) (client : Client)
    (opts : Options) : LeanIn.Task.Async Result := do
  let counters ← LeanIn.Task.Async.ofIO MixedCounters.new
  let smallRequests := effectiveRequests opts
  let smallConcurrency := opts.concurrency
  let rssBefore ← LeanIn.Task.Async.ofIO readRssKib
  let cpuBefore ← LeanIn.Task.Async.ofIO readSelfCpuTicks
  let wallStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let mut entries : Array (String × Nat × Except String (LeanIn.Runtime.PinnedEntry Result)) := #[]
  let mut offset := 0
  for w in [0:opts.workers] do
    let count := workerCountFor smallConcurrency opts.workers w
    if count > 0 then
      let body := pinnedAsync (do
        let mut tasks : Array (LeanIn.Task.Task Result) := #[]
        for j in [0:count] do
          let jobIdx := offset + j
          let quota := workerCountFor smallRequests smallConcurrency jobIdx
          let t ← LeanIn.Task.Async.spawn (mixedSmallJob client opts counters jobIdx quota)
          tasks := tasks.push t
        let mut merged : Result := {}
        for t in tasks do
          merged := merged.merge (← LeanIn.Task.Async.await t)
        pure merged)
      match ← LeanIn.Runtime.Pinned.startOn e w body with
      | .error refusal =>
          entries := entries.push
            (s!"mixed-small-w{w}", count,
              .error s!"Pinned.startOn worker {w} refused: {reprStr refusal}")
      | .ok pinnedEntry =>
          entries := entries.push (s!"mixed-small-w{w}", count, .ok pinnedEntry)
    offset := offset + count
  for idx in [0:2] do
    let w := idx % opts.workers
    let body := pinnedAsync (mixedLargeJob client opts counters idx)
    match ← LeanIn.Runtime.Pinned.startOn e w body with
    | .error refusal =>
        entries := entries.push
          (s!"mixed-large-{idx}", 1,
            .error s!"Pinned.startOn worker {w} refused: {reprStr refusal}")
    | .ok pinnedEntry => entries := entries.push (s!"mixed-large-{idx}", 1, .ok pinnedEntry)
  for idx in [0:4] do
    let w := idx % opts.workers
    let body := pinnedAsync (mixedCosmosJob client opts idx)
    match ← LeanIn.Runtime.Pinned.startOn e w body with
    | .error refusal =>
        entries := entries.push
          (s!"mixed-cosmos-{idx}", 1,
            .error s!"Pinned.startOn worker {w} refused: {reprStr refusal}")
    | .ok pinnedEntry => entries := entries.push (s!"mixed-cosmos-{idx}", 1, .ok pinnedEntry)
  let merged ← awaitEntries entries
  let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
  let rssAfter ← LeanIn.Task.Async.ofIO readRssKib
  let rssPeak ← LeanIn.Task.Async.ofIO readHwmKib
  let snapshot ← LeanIn.Task.Async.ofIO (counters.snapshot)
  pure { merged with
    wallNanos := wallEnd - wallStart
    cpuTicks := cpuDelta cpuAfter cpuBefore
    rssBefore := rssBefore
    rssAfter := rssAfter
    rssPeak := rssPeak
    opCount := smallRequests + 2 + 4
    largeActiveSmallDone := snapshot.largeActiveSmallDone
    largeSmallMaxGapNanos := snapshot.maxSmallGapNanos
    largePiecesDuringSmall := snapshot.largePiecesDuringSmall }

def execute (opts : Options) : IO Result := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 opts.workers
  let controls ← freshControlsIO e
  let push := LeanIn.Runtime.sharedPush e
  let driver : LeanIn.Task.Async Result := do
    match ← LeanIn.Task.Async.ofIO (Client.new e (makeConfig opts) controls) with
    | .error err =>
        let n := totalOpsFor opts
        pure { failed := n, opCount := n, errors := #[s!"Client.new failed: {reprStr err}"] }
    | .ok client => do
        let result ←
          if opts.workload == "mixed" then
            runMixed e client opts
          else
            runSimple e client opts
        let closeOut ← runUnpinnedIO push (Client.close client)
        match closeOut with
        | none => pure result
        | some err =>
            pure { result with
              errors := appendErrors result.errors #[s!"Client.close returned {reprStr err}"] }
  let (_, result) ← LeanIn.Runtime.runCarriers e opts.workers driver
  pure result

/-! ## Row formatting and entry point -/

def routeFor (opts : Options) : String :=
  match opts.workload with
  | "blob-small" => "h1"
  | "blob-large" => "h1"
  | "cosmos-h2" => "h2"
  | "cosmos-h1" => "h1"
  | "mixed" => "mixed"
  | "coalesce" => "h2"
  | _ => "none"

def observedProtocol (result : Result) : String :=
  if result.sawMajor1 > 0 && result.sawMajor2 > 0 then
    "mixed"
  else if result.sawMajor2 > 0 then
    "h2"
  else if result.sawMajor1 > 0 then
    "http1"
  else
    "none"

def percentile (sorted : Array Nat) (p : Nat) : Nat :=
  let n := sorted.size
  if n == 0 then
    0
  else
    let rank := (p * n + 99) / 100
    let index := if rank == 0 then 0 else rank - 1
    sorted[index]!

def formatRow (opts : Options) (result : Result) : String :=
  let sortedLatencies := result.latencies.qsort (fun a b => a < b)
  let sortedTtfbs := result.ttfbs.qsort (fun a b => a < b)
  let p50 := percentile sortedLatencies 50
  let p99 := percentile sortedLatencies 99
  let ttfb50 := percentile sortedTtfbs 50
  let ttfb99 := percentile sortedTtfbs 99
  let wallS := formatNanosSeconds3 result.wallNanos
  let mibPerS := formatRatio3 (result.bodyBytes * 1000000000) (result.wallNanos * 1048576)
  let requestsPerS := formatRatio3 (result.completed * 1000000000) result.wallNanos
  let piecesPerStream := formatRatio3 result.pieces result.completed
  let clientCpuS := formatRatio3 result.cpuTicks opts.clkTck
  let cpuSPerMib := formatRatio3 (result.cpuTicks * 1048576) (opts.clkTck * result.bodyBytes)
  s!"h2mixdriver workload={opts.workload} route={routeFor opts} protocol={observedProtocol result} workers={opts.workers} concurrency={opts.concurrency} max_connections={opts.maxConnections} pending_limit={opts.pendingLimit} requests={result.opCount} completed={result.completed} failed={result.failed} body_bytes={result.bodyBytes} total_bytes={result.bodyBytes} wall_s={wallS} mib_per_s={mibPerS} requests_per_s={requestsPerS} ttfb_p50_us={formatNanosMicros3 ttfb50} ttfb_p99_us={formatNanosMicros3 ttfb99} p50_us={formatNanosMicros3 p50} p99_us={formatNanosMicros3 p99} pieces_per_stream={piecesPerStream} piece_count={result.pieces} rss_before_kib={result.rssBefore} rss_after_kib={result.rssAfter} rss_peak_kib={result.rssPeak} client_cpu_s={clientCpuS} cpu_s_per_mib={cpuSPerMib} large_active_small_done={result.largeActiveSmallDone} large_small_max_gap_us={formatNanosMicros3 result.largeSmallMaxGapNanos} large_pieces_during_small={result.largePiecesDuringSmall} coalesce_chunk_size={opts.coalesceChunkSize} h2_stream_window={opts.h2StreamWindow} h2_connection_window={opts.h2ConnectionWindow} h2_update_threshold={opts.h2UpdateThreshold} execution=interpreted"

def usage : String :=
  "usage: Driver.lean --h1-port <n> --h2-port <n> --host <name> --ca <path> " ++
  "--workers <1|2|4|8> --workload <blob-small|blob-large|cosmos-h2|cosmos-h1|mixed|coalesce> " ++
  "--concurrency <n> --requests <n> --max-connections <n> --pending-limit <n> " ++
  "--large-bytes <n> --h2-stream-window <n> --h2-connection-window <n> " ++
  "--h2-update-threshold <n> --coalesce-chunk-size <n> --clkTck <n> [--help]"

private def parseNat (flag value : String) : Except String Nat :=
  match value.toNat? with
  | some n => .ok n
  | none => .error s!"{flag} expects a natural number, got {reprStr value}"

def parseArgsAux : List String → Options → Except String Options
  | [], opts => .ok opts
  | "--help" :: _, opts => .ok { opts with help := true }
  | "-h" :: _, opts => .ok { opts with help := true }
  | "--h1-port" :: value :: rest, opts => do
      let n ← parseNat "--h1-port" value
      parseArgsAux rest { opts with h1Port := n }
  | "--h2-port" :: value :: rest, opts => do
      let n ← parseNat "--h2-port" value
      parseArgsAux rest { opts with h2Port := n }
  | "--host" :: value :: rest, opts =>
      parseArgsAux rest { opts with host := value }
  | "--ca" :: value :: rest, opts =>
      parseArgsAux rest { opts with ca := value }
  | "--workers" :: value :: rest, opts => do
      let n ← parseNat "--workers" value
      parseArgsAux rest { opts with workers := n }
  | "--workload" :: value :: rest, opts =>
      parseArgsAux rest { opts with workload := value }
  | "--concurrency" :: value :: rest, opts => do
      let n ← parseNat "--concurrency" value
      parseArgsAux rest { opts with concurrency := n }
  | "--requests" :: value :: rest, opts => do
      let n ← parseNat "--requests" value
      parseArgsAux rest { opts with requests := n }
  | "--max-connections" :: value :: rest, opts => do
      let n ← parseNat "--max-connections" value
      parseArgsAux rest { opts with maxConnections := n }
  | "--pending-limit" :: value :: rest, opts => do
      let n ← parseNat "--pending-limit" value
      parseArgsAux rest { opts with pendingLimit := n }
  | "--large-bytes" :: value :: rest, opts => do
      let n ← parseNat "--large-bytes" value
      parseArgsAux rest { opts with largeBytes := n }
  | "--h2-stream-window" :: value :: rest, opts => do
      let n ← parseNat "--h2-stream-window" value
      parseArgsAux rest { opts with h2StreamWindow := n }
  | "--h2-connection-window" :: value :: rest, opts => do
      let n ← parseNat "--h2-connection-window" value
      parseArgsAux rest { opts with h2ConnectionWindow := n }
  | "--h2-update-threshold" :: value :: rest, opts => do
      let n ← parseNat "--h2-update-threshold" value
      parseArgsAux rest { opts with h2UpdateThreshold := n }
  | "--coalesce-chunk-size" :: value :: rest, opts => do
      let n ← parseNat "--coalesce-chunk-size" value
      parseArgsAux rest { opts with coalesceChunkSize := n }
  | "--clkTck" :: value :: rest, opts => do
      let n ← parseNat "--clkTck" value
      parseArgsAux rest { opts with clkTck := n }
  | flag :: _ :: _, _ => .error s!"unknown or incomplete option: {reprStr flag}"
  | arg :: [], _ => .error s!"option requires a value: {reprStr arg}"

def validateOptions (opts : Options) : Except String Unit := do
  if opts.h1Port == 0 || opts.h1Port > 65535 then
    throw s!"--h1-port must be in 1..65535, got {opts.h1Port}"
  if opts.h2Port == 0 || opts.h2Port > 65535 then
    throw s!"--h2-port must be in 1..65535, got {opts.h2Port}"
  if opts.host.isEmpty then
    throw "--host must not be empty"
  if opts.ca.isEmpty then
    throw "--ca must name a CA file"
  if !(opts.workers == 1 || opts.workers == 2 || opts.workers == 4 || opts.workers == 8) then
    throw s!"--workers must be 1, 2, 4 or 8, got {opts.workers}"
  if !(opts.workload == "blob-small" || opts.workload == "blob-large" ||
      opts.workload == "cosmos-h2" || opts.workload == "cosmos-h1" ||
      opts.workload == "mixed" || opts.workload == "coalesce") then
    throw s!"--workload must be blob-small, blob-large, cosmos-h2, cosmos-h1, mixed or coalesce, got {reprStr opts.workload}"
  if opts.concurrency == 0 then
    throw "--concurrency must be positive"
  if opts.maxConnections == 0 then
    throw "--max-connections must be positive"
  if opts.pendingLimit == 0 then
    throw "--pending-limit must be positive"
  if opts.largeBytes == 0 then
    throw "--large-bytes must be positive"
  if opts.h2StreamWindow < 1 || opts.h2StreamWindow > 2147483647 then
    throw s!"--h2-stream-window must be in 1..2147483647, got {opts.h2StreamWindow}"
  if opts.h2ConnectionWindow < 65535 || opts.h2ConnectionWindow > 2147483647 then
    throw s!"--h2-connection-window must be in 65535..2147483647, got {opts.h2ConnectionWindow}"
  if opts.h2UpdateThreshold > 2147483647 then
    throw s!"--h2-update-threshold must be in 0..2147483647, got {opts.h2UpdateThreshold}"
  if opts.coalesceChunkSize > 2147483647 then
    throw s!"--coalesce-chunk-size must be in 0..2147483647, got {opts.coalesceChunkSize}"
  if opts.clkTck == 0 then
    throw "--clkTck must be positive"

def runMain (args : List String) : IO UInt32 := do
  try
    match parseArgsAux args {} with
    | .error detail =>
        IO.eprintln s!"client-h2-mixed driver: {detail}"
        IO.eprintln usage
        pure 2
    | .ok opts =>
        if opts.help then
          IO.println usage
          pure 0
        else
          match validateOptions opts with
          | .error detail =>
              IO.eprintln s!"client-h2-mixed driver: {detail}"
              IO.eprintln usage
              pure 2
          | .ok () => do
              if opts.workload == "coalesce" then
                let (path, len) := coalesceSpec opts
                IO.eprintln s!"client-h2-mixed driver: coalesce path={path} body_bytes={len}"
              let result ← execute opts
              IO.println (formatRow opts result)
              (← IO.getStdout).flush
              for error in result.errors do
                IO.eprintln s!"client-h2-mixed driver failure: {error}"
              pure (if result.errors.isEmpty && result.failed == 0 then 0 else 1)
  catch error =>
    IO.eprintln s!"client-h2-mixed driver: {error}"
    pure 2

end ClientH2MixedBench

def main (args : List String) : IO UInt32 :=
  ClientH2MixedBench.runMain args

/-
  Loopback HTTP/2 client streaming benchmark driver for the public `TransportLeanin.Client`
  route: default retaining `.streaming` (`options := {}`), opt-in non-retaining
  (`options := { retainBody := false }`), and additive retaining/non-retaining coalescing modes
  (`coalesceChunkSize := some 65536`).

  Actor: `N` Lean caller tasks pinned on one benchmark-owned `LeanIn.Runtime.Executor` worker,
  sharing one `TransportLeanin.Client` with `protocol := .http2` and `maxConnections := 1`, so
  all streams in a row travel over the worker's single HTTP/2 connection against the loopback
  peer `http2-streaming-peer` on `127.0.0.1:<port>` (or `localhost` with a loopback CA on the
  optional TLS route).

  Workloads: `sse` (one `/sse/<index>` streaming request per task, `--frames` DATA pieces of
  `--frame-bytes` with final `usage`/`done` trailers), `large` (one `/large/<index>` body of
  `--body-bytes` in `--chunk-bytes` DATA frames with `x-checksum`/`x-tail` trailers) and `paused`
  (one paused `/paused-a` stream that reads `.head` and waits on a deterministic Join signal
  while the sibling `/paused-b` stream completes on the same connection, then resumes and
  drains).

  Boundary: public `TransportLeanin.Client.openStream` and `StreamHandle` operations
  (`next?`, `await`, `cancel`), the loopback peer, process observations from `/proc/self/stat`
  (CPU ticks) and `/proc/self/status` (`VmRSS`, `VmHWM`), and wall time from `IO.monoNanosNow`.
  No client, pool or connection private state is named.

  Validation: structural and deterministic without holding the whole expected body: exact head
  status 200, version major 2 and exact headers; ordered non-empty `.data` pieces whose sizes
  sum to the configured body bytes and whose first/middle/last bytes match the deterministic
  SSE or repeated-chunk pattern at their offsets; exact trailers; `.end`; a following `.ok none`;
  and the terminal `await` (full patterned body for `retain` and `retain-coalesce`, empty body
  with exact metadata and trailers for `no-retain` and `no-retain-coalesce`). Any mismatch or
  failure increments `failed`, is reported on stderr
  and exits nonzero. The driver emits real observed values and asserts no measured value.

  Output: exactly one keyed `h2driver` row on stdout; the caller adds the peer-observed accept
  count and emits the recorded `h2bench` row.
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

namespace ClientHttp2StreamingBench

abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error
abbrev Push := LeanIn.Task.Item → BaseIO Unit

structure Options where
  port : Nat := 0
  host : String := "127.0.0.1"
  scheme : String := "http"
  ca : String := ""
  workload : String := ""
  mode : String := ""
  route : String := ""
  streams : Nat := 1
  frames : Nat := 256
  frameBytes : Nat := 128
  bodyBytes : Nat := 0
  chunkBytes : Nat := 16384
  intervalMs : Nat := 1
  clkTck : Nat := 100
  help : Bool := false

structure Spec where
  workload : String
  streamIndex : Nat
  path : String
  label : String
  headers : List (String × String)
  trailers : List (String × String)
  bodyBytes : Nat

structure RunResult where
  workload : String := ""
  mode : String := ""
  route : String := ""
  wallNanos : Nat := 0
  cpuTicks : Nat := 0
  rssBeforeKib : Nat := 0
  rssPausedKib : Nat := 0
  rssAfterKib : Nat := 0
  rssPeakKib : Nat := 0
  completed : Nat := 0
  failed : Nat := 0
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

/-! ## Deterministic expected content -/

def patternByte (p : Nat) : UInt8 :=
  UInt8.ofNat ((p * 7 + 3) % 251)

def chunkChecksum (chunkBytes : Nat) : UInt64 :=
  Id.run do
    let mut sum : UInt64 := 0
    for i in [0:chunkBytes] do
      sum := sum + UInt64.ofNat (patternByte i).toNat
    return sum

def ssePrefix (streamIdx frameIdx : Nat) : String :=
  if frameIdx % 2 == 0 then
    "data: {\"token\":\"t" ++ toString frameIdx ++ "\",\"stream\":\"" ++ toString streamIdx ++
      "\"}\n\n"
  else
    ": keep-alive " ++ toString frameIdx ++ "\n"

def expectedSseByte (streamIdx frameBytes offset : Nat) : UInt8 :=
  let frameIdx := offset / frameBytes
  let pos := offset % frameBytes
  let pfx := (ssePrefix streamIdx frameIdx).toUTF8
  if pos < pfx.size then
    pfx[pos]!
  else
    UInt8.ofNat (97 + ((frameIdx + pos) % 26))

def expectedByteFor (opts : Options) (spec : Spec) (offset : Nat) : UInt8 :=
  if spec.workload == "sse" then
    expectedSseByte spec.streamIndex opts.frameBytes offset
  else
    patternByte (offset % opts.chunkBytes)

def sampleMatchesAt (bytes : ByteArray) (expectedAt : Nat → UInt8) (offset : Nat) : Bool :=
  if bytes.isEmpty then
    false
  else
    let lastPos := bytes.size - 1
    let midPos := bytes.size / 2
    bytes[0]! == expectedAt offset
      && bytes[lastPos]! == expectedAt (offset + lastPos)
      && bytes[midPos]! == expectedAt (offset + midPos)

def headerPairs (headers : Array Header) : List (String × String) :=
  headers.toList.map fun header => (header.name, header.value)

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

def makeSpec (opts : Options) (chunkSum : UInt64) (workload : String) (idx : Nat) : Spec :=
  if workload == "sse" then
    let total := opts.frames * opts.frameBytes
    { workload := "sse"
      streamIndex := idx
      path := "/sse/" ++ toString idx
      label := "sse" ++ toString idx
      headers :=
        [("content-type", "text/event-stream"), ("x-stream-id", "sse-" ++ toString idx)]
      trailers := [("usage", toString total), ("done", "DONE")]
      bodyBytes := total }
  else
    let body := opts.bodyBytes
    let chunks := body / opts.chunkBytes
    let checksum := chunkSum * UInt64.ofNat chunks
    let tail := if workload == "paused-a" then "paused-a" else
      if workload == "paused-b" then "paused-b" else "large"
    let role := if workload == "paused-a" then "paused-a" else
      if workload == "paused-b" then "paused-b" else "large-" ++ toString idx
    let path := if workload == "paused-a" then "/paused-a" else
      if workload == "paused-b" then "/paused-b" else "/large/" ++ toString idx
    { workload := workload
      streamIndex := idx
      path := path
      label := role
      headers :=
        [("content-type", "application/octet-stream"),
         ("content-range", "bytes 0-" ++ toString (body - 1) ++ "/" ++ toString body),
         ("x-stream-id", role)]
      trailers := [("x-checksum", toString checksum), ("x-tail", tail)]
      bodyBytes := body }

/-! ## Validation and stream consumption -/

def checkHead (label : String) (spec : Spec) (response : Http.StreamResponse) : Option String :=
  if response.status.code != 200 then
    some s!"{label}: head status {response.status.code}, expected 200"
  else if response.version.major != 2 then
    some s!"{label}: head version major {response.version.major}, expected 2"
  else if headerPairs response.headers != spec.headers then
    some s!"{label}: head headers {reprStr (headerPairs response.headers)}, expected {reprStr spec.headers}"
  else
    none

def checkRetainedUnits (opts : Options) (spec : Spec) (body : ByteArray) : Bool :=
  Id.run do
    let unitSize := if spec.workload == "sse" then opts.frameBytes else opts.chunkBytes
    let unitCount := if spec.workload == "sse" then opts.frames else spec.bodyBytes / opts.chunkBytes
    let mut ok := true
    for unit in [0:unitCount] do
      let start := unit * unitSize
      if start + unitSize > body.size then
        ok := false
      else if body[start]! != expectedByteFor opts spec start ||
          body[start + unitSize - 1]! != expectedByteFor opts spec (start + unitSize - 1) then
        ok := false
    return ok

def checkTerminal (opts : Options) (spec : Spec) (label : String)
    (response : Response) : Option String :=
  if response.status.code != 200 then
    some s!"{label}: await status {response.status.code}, expected 200"
  else if response.version.major != 2 then
    some s!"{label}: await version major {response.version.major}, expected 2"
  else if headerPairs response.headers != spec.headers then
    some s!"{label}: await headers {reprStr (headerPairs response.headers)}, expected {reprStr spec.headers}"
  else if headerPairs response.trailers != spec.trailers then
    some s!"{label}: await trailers {reprStr (headerPairs response.trailers)}, expected {reprStr spec.trailers}"
  else if opts.mode == "no-retain" || opts.mode == "no-retain-coalesce" then
    if response.body.size != 0 then
      some s!"{label}: non-retaining await body has {response.body.size} bytes, expected 0"
    else
      none
  else
    if response.body.size != spec.bodyBytes then
      some s!"{label}: retaining await body has {response.body.size} bytes, expected {spec.bodyBytes}"
    else if !sampleMatchesAt response.body (expectedByteFor opts spec) 0 then
      some s!"{label}: retaining await body endpoint bytes do not match the expected pattern"
    else if !checkRetainedUnits opts spec response.body then
      some s!"{label}: retaining await body unit-boundary bytes do not match the expected pattern"
    else
      none

partial def consumeUntilTrailers (opts : Options) (spec : Spec) (label : String)
    (handle : StreamHandle) (offset : Nat) :
    LeanIn.Task.Async (Except String (Array Header)) := do
  match ← StreamHandle.next? handle with
  | .error failure =>
      pure (.error s!"{label}: body: next? failed at offset {offset}: {reprStr failure}")
  | .ok none =>
      pure (.error s!"{label}: body: stream ended at offset {offset} before trailers")
  | .ok (some (.data bytes)) =>
      if bytes.isEmpty then
        pure (.error s!"{label}: body: empty data piece at offset {offset}")
      else if offset + bytes.size > spec.bodyBytes then
        pure (.error s!"{label}: body: data past expected {spec.bodyBytes} bytes at offset {offset} ({bytes.size} bytes)")
      else if !sampleMatchesAt bytes (expectedByteFor opts spec) offset then
        pure (.error s!"{label}: body: piece endpoints at offset {offset} ({bytes.size} bytes) do not match the expected pattern")
      else
        consumeUntilTrailers opts spec label handle (offset + bytes.size)
  | .ok (some (.trailers fields)) =>
      if offset != spec.bodyBytes then
        pure (.error s!"{label}: body: trailers after {offset} bytes, expected {spec.bodyBytes}")
      else
        pure (.ok fields)
  | .ok (some event) =>
      pure (.error s!"{label}: body: expected .data or .trailers at offset {offset}, got {describeEvent event}")

def consumeAfterHead (opts : Options) (spec : Spec) (label : String)
    (handle : StreamHandle) : LeanIn.Task.Async (Except String Unit) := do
  match ← consumeUntilTrailers opts spec label handle 0 with
  | .error detail => do
      let _ ← StreamHandle.cancel handle
      pure (.error detail)
  | .ok fields =>
      if headerPairs fields != spec.trailers then do
        let _ ← StreamHandle.cancel handle
        pure (.error s!"{label}: trailers {reprStr (headerPairs fields)}, expected {reprStr spec.trailers}")
      else
        match ← StreamHandle.next? handle with
        | .error failure => do
            let _ ← StreamHandle.cancel handle
            pure (.error s!"{label}: end: next? failed: {reprStr failure}")
        | .ok (some .end) =>
            match ← StreamHandle.next? handle with
            | .error failure => do
                let _ ← StreamHandle.cancel handle
                pure (.error s!"{label}: after end: next? failed: {reprStr failure}")
            | .ok none =>
                match ← StreamHandle.await handle with
                | .error failure => pure (.error s!"{label}: await failed: {reprStr failure}")
                | .ok response =>
                    match checkTerminal opts spec label response with
                    | some detail => pure (.error detail)
                    | none => pure (.ok ())
            | .ok event => do
                let _ ← StreamHandle.cancel handle
                pure (.error s!"{label}: after end: expected none, got {describeEventOpt event}")
        | .ok event => do
            let _ ← StreamHandle.cancel handle
            pure (.error s!"{label}: expected .end, got {describeEventOpt event}")

def consumeFromHead (opts : Options) (spec : Spec) (label : String)
    (handle : StreamHandle) : LeanIn.Task.Async (Except String Unit) := do
  match ← StreamHandle.next? handle with
  | .error failure =>
      pure (.error s!"{label}: head: next? failed: {reprStr failure}")
  | .ok none =>
      pure (.error s!"{label}: head: stream ended with no events")
  | .ok (some (.head response)) =>
      match checkHead label spec response with
      | some detail => do
          let _ ← StreamHandle.cancel handle
          pure (.error detail)
      | none => consumeAfterHead opts spec label handle
  | .ok (some event) => do
      let _ ← StreamHandle.cancel handle
      pure (.error s!"{label}: expected .head, got {describeEvent event}")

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

def startPinnedAction {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (action : LeanIn.Task.Async α) :
    LeanIn.Task.Async (Except String (LeanIn.Runtime.PinnedEntry α)) := do
  match ← LeanIn.Runtime.Pinned.startOn e worker (pinnedAsync action) with
  | .error refusal =>
      pure (.error s!"Pinned.startOn {worker} refused: {reprStr refusal}")
  | .ok entry => pure (.ok entry)

def awaitEntry {α : Type} (entry : LeanIn.Runtime.PinnedEntry α) :
    LeanIn.Task.Async (Except String α) := do
  match ← LeanIn.Runtime.PinnedEntry.await entry with
  | .completed value => pure (.ok value)
  | .failed cause => pure (.error s!"the pinned entry failed: {cause}")
  | .cancelled cause => pure (.error s!"the pinned entry was cancelled: {cause}")
  | .laneStopped => pure (.error "the pinned entry settled laneStopped")

def awaitUnitEntry (entry : LeanIn.Runtime.PinnedEntry (Except String Unit)) :
    LeanIn.Task.Async (Except String Unit) := do
  match ← awaitEntry entry with
  | .error detail => pure (.error detail)
  | .ok inner => pure inner

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def runUnpinnedIO {α : Type} (push : Push) (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _ ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

structure Signal where
  cell : LeanIn.Task.Join Unit

def Signal.new : IO Signal := do
  pure ⟨← LeanIn.Task.Join.new (α := Unit)⟩

def Signal.resolve (signal : Signal) (push : Push) : IO Unit := do
  LeanIn.Task.Join.resolveFirst signal.cell push ()

def Signal.await (signal : Signal) : LeanIn.Task.Async Unit :=
  awaitJoinCell signal.cell

def streamOptions (mode : String) : Http.Session.StreamOptions :=
  match mode with
  | "no-retain" => { retainBody := false }
  | "retain-coalesce" => { coalesceChunkSize := some 65536 }
  | "no-retain-coalesce" => { retainBody := false, coalesceChunkSize := some 65536 }
  | _ => {}

def requestFor (opts : Options) (path : String) : Request :=
  { method := .get
    url := { scheme := opts.scheme, host := opts.host, port := some opts.port, path := path } }

def makeConfig (opts : Options) : TransportLeanin.Client.Config :=
  let bodyBound := max (opts.bodyBytes + 1048576) (opts.frames * opts.frameBytes + 1048576)
  let ca? := if opts.scheme == "https" then some opts.ca else none
  { connection := {
      protocol := .http2
      tls := { verification := { caFile := ca? } }
      recvChunkSize := 65536 }
    retry := { maxAttempts := 1 }
    maxBodyBytes := bodyBound
    maxConnections := 1
    pendingLimit := 64
    drainDeadlineMs := 5000 }

/-! ## Task bodies -/

def streamTask (client : Client) (opts : Options) (chunkSum : UInt64) (workload : String)
    (idx : Nat) : LeanIn.Task.Async (Except String Unit) := do
  let spec := makeSpec opts chunkSum workload idx
  match ← Client.openStream client (requestFor opts spec.path) .streaming
      (options := streamOptions opts.mode) with
  | .error failure =>
      pure (.error s!"{spec.label}: openStream failed: {reprStr failure}")
  | .ok handle =>
      consumeFromHead opts spec spec.label handle

def pausedATask (client : Client) (opts : Options) (chunkSum : UInt64) (push : Push)
    (headReady : Signal) (releaseA : Signal) : LeanIn.Task.Async (Except String Unit) := do
  let spec := makeSpec opts chunkSum "paused-a" 0
  match ← Client.openStream client (requestFor opts spec.path) .streaming
      (options := streamOptions opts.mode) with
  | .error failure => do
      let _ ← LeanIn.Task.Async.ofIO (Signal.resolve headReady push)
      pure (.error s!"{spec.label}: openStream failed: {reprStr failure}")
  | .ok handle =>
      match ← StreamHandle.next? handle with
      | .error failure => do
          let _ ← LeanIn.Task.Async.ofIO (Signal.resolve headReady push)
          pure (.error s!"{spec.label}: head: next? failed: {reprStr failure}")
      | .ok none => do
          let _ ← LeanIn.Task.Async.ofIO (Signal.resolve headReady push)
          pure (.error s!"{spec.label}: head: stream ended with no events")
      | .ok (some (.head response)) =>
          match checkHead spec.label spec response with
          | some detail => do
              let _ ← StreamHandle.cancel handle
              let _ ← LeanIn.Task.Async.ofIO (Signal.resolve headReady push)
              pure (.error detail)
          | none => do
              let _ ← LeanIn.Task.Async.ofIO (Signal.resolve headReady push)
              let _ ← Signal.await releaseA
              consumeAfterHead opts spec spec.label handle
      | .ok (some event) => do
          let _ ← StreamHandle.cancel handle
          let _ ← LeanIn.Task.Async.ofIO (Signal.resolve headReady push)
          pure (.error s!"{spec.label}: expected .head, got {describeEvent event}")

def summarize (outcomes : Array (Except String Unit)) : Nat × Nat × Array String :=
  Id.run do
    let mut completed := 0
    let mut failed := 0
    let mut errors : Array String := #[]
    for outcome in outcomes do
      match outcome with
      | .ok () => completed := completed + 1
      | .error detail =>
          failed := failed + 1
          if errors.size < 8 then errors := errors.push detail
    return (completed, failed, errors)

def runPaused (client : Client) (opts : Options) (chunkSum : UInt64) (e : LeanIn.Runtime.Executor 256)
    (push : Push) : LeanIn.Task.Async RunResult := do
  let base : RunResult := {
    workload := opts.workload
    mode := opts.mode
    route := opts.route }
  let rssBefore ← LeanIn.Task.Async.ofIO readRssKib
  let cpuBefore ← LeanIn.Task.Async.ofIO readSelfCpuTicks
  let wallStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let headReady ← LeanIn.Task.Async.ofIO Signal.new
  let releaseA ← LeanIn.Task.Async.ofIO Signal.new
  let actionA := pausedATask client opts chunkSum push headReady releaseA
  match ← startPinnedAction e 0 actionA with
  | .error detail =>
      let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
      let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
      let rssAfter ← LeanIn.Task.Async.ofIO readRssKib
      let rssPeak ← LeanIn.Task.Async.ofIO readHwmKib
      pure { base with
        wallNanos := wallEnd - wallStart
        cpuTicks := cpuDelta cpuAfter cpuBefore
        rssBeforeKib := rssBefore
        rssAfterKib := rssAfter
        rssPeakKib := rssPeak
        completed := 0
        failed := 2
        errors := #[detail] }
  | .ok entryA => do
      let _ ← Signal.await headReady
      let specB := makeSpec opts chunkSum "paused-b" 1
      let actionB : LeanIn.Task.Async (Except String Unit) := do
        match ← Client.openStream client (requestFor opts specB.path) .streaming
            (options := streamOptions opts.mode) with
        | .error failure => pure (.error s!"{specB.label}: openStream failed: {reprStr failure}")
        | .ok handle => consumeFromHead opts specB specB.label handle
      match ← startPinnedAction e 0 actionB with
      | .error detailB => do
          let _ ← LeanIn.Task.Async.ofIO (Signal.resolve releaseA push)
          let aOut ← awaitUnitEntry entryA
          let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
          let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
          let rssAfter ← LeanIn.Task.Async.ofIO readRssKib
          let rssPeak ← LeanIn.Task.Async.ofIO readHwmKib
          let rssPaused ← LeanIn.Task.Async.ofIO readRssKib
          let (completed, failed, errors) := summarize #[aOut, .error detailB]
          pure { base with
            wallNanos := wallEnd - wallStart
            cpuTicks := cpuDelta cpuAfter cpuBefore
            rssBeforeKib := rssBefore
            rssPausedKib := rssPaused
            rssAfterKib := rssAfter
            rssPeakKib := rssPeak
            completed := completed
            failed := failed
            errors := errors }
      | .ok entryB => do
          let bOut ← awaitUnitEntry entryB
          let rssPaused ← LeanIn.Task.Async.ofIO readRssKib
          let _ ← LeanIn.Task.Async.ofIO (Signal.resolve releaseA push)
          let aOut ← awaitUnitEntry entryA
          let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
          let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
          let rssAfter ← LeanIn.Task.Async.ofIO readRssKib
          let rssPeak ← LeanIn.Task.Async.ofIO readHwmKib
          let (completed, failed, errors) := summarize #[aOut, bOut]
          pure { base with
            wallNanos := wallEnd - wallStart
            cpuTicks := cpuDelta cpuAfter cpuBefore
            rssBeforeKib := rssBefore
            rssPausedKib := rssPaused
            rssAfterKib := rssAfter
            rssPeakKib := rssPeak
            completed := completed
            failed := failed
            errors := errors }

def runBench (opts : Options) (chunkSum : UInt64) : IO RunResult := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let push := LeanIn.Runtime.sharedPush e
  let driver : LeanIn.Task.Async RunResult := do
    match ← LeanIn.Task.Async.ofIO (Client.new e (makeConfig opts) controls) with
    | .error err =>
        let base : RunResult := {
          workload := opts.workload
          mode := opts.mode
          route := opts.route }
        pure { base with
          failed := if opts.workload == "paused" then 2 else opts.streams
          errors := #[s!"Client.new failed: {reprStr err}"] }
    | .ok client => do
        let result ←
          if opts.workload == "paused" then
            runPaused client opts chunkSum e push
          else do
            let rssBefore ← LeanIn.Task.Async.ofIO readRssKib
            let cpuBefore ← LeanIn.Task.Async.ofIO readSelfCpuTicks
            let wallStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
            let mut started : Array (Except String (LeanIn.Runtime.PinnedEntry (Except String Unit))) := #[]
            for idx in [0:opts.streams] do
              let action := streamTask client opts chunkSum opts.workload idx
              let entry ← startPinnedAction e 0 action
              started := started.push entry
            let mut outcomes : Array (Except String Unit) := #[]
            for entry in started do
              match entry with
              | .error detail => outcomes := outcomes.push (.error detail)
              | .ok pinned => outcomes := outcomes.push (← awaitUnitEntry pinned)
            let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
            let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
            let rssAfter ← LeanIn.Task.Async.ofIO readRssKib
            let rssPeak ← LeanIn.Task.Async.ofIO readHwmKib
            let (completed, failed, errors) := summarize outcomes
            let base : RunResult := {
              workload := opts.workload
              mode := opts.mode
              route := opts.route }
            pure { base with
              wallNanos := wallEnd - wallStart
              cpuTicks := cpuDelta cpuAfter cpuBefore
              rssBeforeKib := rssBefore
              rssAfterKib := rssAfter
              rssPeakKib := rssPeak
              completed := completed
              failed := failed
              errors := errors }
        let closeOut ← runUnpinnedIO push (Client.close client)
        match closeOut with
        | none => pure result
        | some err =>
            pure { result with
              errors :=
                if result.errors.size < 8 then
                  result.errors.push s!"Client.close returned {reprStr err}"
                else result.errors }
  let (_, result) ← LeanIn.Runtime.runCarriers e 1 driver
  pure result

/-! ## Row formatting and entry point -/

def formatRow (opts : Options) (result : RunResult) : String :=
  let streams :=
    match opts.workload with
    | "paused" => 2
    | _ => opts.streams
  let activeStreams := if opts.workload == "paused" then 1 else streams
  let pausedStreams := if opts.workload == "paused" then 1 else 0
  let framesPerStream :=
    if opts.workload == "sse" then opts.frames else opts.bodyBytes / opts.chunkBytes
  let totalFrames := if opts.workload == "paused" then 2 * framesPerStream
    else streams * framesPerStream
  let bodyPerStream :=
    if opts.workload == "sse" then opts.frames * opts.frameBytes else opts.bodyBytes
  let totalBytes := streams * bodyPerStream
  let wallS := formatNanosSeconds3 result.wallNanos
  let mibPerS := formatRatio3 (totalBytes * 1000000000) (result.wallNanos * 1048576)
  let framesPerS := formatRatio3 (totalFrames * 1000000000) result.wallNanos
  let clientCpuS := formatRatio3 result.cpuTicks opts.clkTck
  let cpuSPerMib := formatRatio3 (result.cpuTicks * 1048576) (opts.clkTck * totalBytes)
  s!"h2driver workload={opts.workload} mode={opts.mode} route={opts.route} streams={streams} active_streams={activeStreams} paused_streams={pausedStreams} frames_per_stream={framesPerStream} total_frames={totalFrames} body_bytes_per_stream={bodyPerStream} total_bytes={totalBytes} wall_s={wallS} mib_per_s={mibPerS} frames_per_s={framesPerS} client_cpu_s={clientCpuS} cpu_s_per_mib={cpuSPerMib} rss_before_kib={result.rssBeforeKib} rss_paused_kib={result.rssPausedKib} rss_after_kib={result.rssAfterKib} rss_peak_kib={result.rssPeakKib} execution=interpreted chunk_bytes={opts.chunkBytes} interval_ms={opts.intervalMs} completed={result.completed} failed={result.failed}"

def usage : String :=
  "usage: Driver.lean --port <n> --host <name> --scheme <http|https> --ca <path> --workload <sse|large|paused> --mode <retain|no-retain|retain-coalesce|no-retain-coalesce> --route <client-1w-h2c|client-1w-tls-h2> --streams <n> --frames <n> --frame-bytes <n> --body-bytes <n> --chunk-bytes <n> --interval-ms <n> --clkTck <n> [--help]"

private def parseNat (flag value : String) : Except String Nat :=
  match value.toNat? with
  | some n => .ok n
  | none => .error s!"{flag} expects a natural number, got {reprStr value}"

def parseArgsAux : List String → Options → Except String Options
  | [], opts => .ok opts
  | "--help" :: _, opts => .ok { opts with help := true }
  | "-h" :: _, opts => .ok { opts with help := true }
  | "--port" :: value :: rest, opts => do
      let n ← parseNat "--port" value
      parseArgsAux rest { opts with port := n }
  | "--host" :: value :: rest, opts =>
      parseArgsAux rest { opts with host := value }
  | "--scheme" :: value :: rest, opts =>
      parseArgsAux rest { opts with scheme := value }
  | "--ca" :: value :: rest, opts =>
      parseArgsAux rest { opts with ca := value }
  | "--workload" :: value :: rest, opts =>
      parseArgsAux rest { opts with workload := value }
  | "--mode" :: value :: rest, opts =>
      parseArgsAux rest { opts with mode := value }
  | "--route" :: value :: rest, opts =>
      parseArgsAux rest { opts with route := value }
  | "--streams" :: value :: rest, opts => do
      let n ← parseNat "--streams" value
      parseArgsAux rest { opts with streams := n }
  | "--frames" :: value :: rest, opts => do
      let n ← parseNat "--frames" value
      parseArgsAux rest { opts with frames := n }
  | "--frame-bytes" :: value :: rest, opts => do
      let n ← parseNat "--frame-bytes" value
      parseArgsAux rest { opts with frameBytes := n }
  | "--body-bytes" :: value :: rest, opts => do
      let n ← parseNat "--body-bytes" value
      parseArgsAux rest { opts with bodyBytes := n }
  | "--chunk-bytes" :: value :: rest, opts => do
      let n ← parseNat "--chunk-bytes" value
      parseArgsAux rest { opts with chunkBytes := n }
  | "--interval-ms" :: value :: rest, opts => do
      let n ← parseNat "--interval-ms" value
      parseArgsAux rest { opts with intervalMs := n }
  | "--clkTck" :: value :: rest, opts => do
      let n ← parseNat "--clkTck" value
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
  if opts.workload != "sse" && opts.workload != "large" && opts.workload != "paused" then
    throw s!"--workload must be sse, large or paused, got {reprStr opts.workload}"
  if opts.mode != "retain" && opts.mode != "no-retain" &&
      opts.mode != "retain-coalesce" && opts.mode != "no-retain-coalesce" then
    throw s!"--mode must be retain, no-retain, retain-coalesce or no-retain-coalesce, got {reprStr opts.mode}"
  if opts.route != "client-1w-h2c" && opts.route != "client-1w-tls-h2" then
    throw s!"--route must be client-1w-h2c or client-1w-tls-h2, got {reprStr opts.route}"
  if opts.route == "client-1w-h2c" && opts.scheme != "http" then
    throw "--route client-1w-h2c requires --scheme http"
  if opts.route == "client-1w-tls-h2" && opts.scheme != "https" then
    throw "--route client-1w-tls-h2 requires --scheme https"
  if opts.scheme == "https" && opts.ca.isEmpty then
    throw "--ca must name a CA file for https"
  if opts.streams == 0 then
    throw "--streams must be positive"
  if opts.frames == 0 then
    throw "--frames must be positive"
  if opts.frameBytes == 0 then
    throw "--frame-bytes must be positive"
  if opts.chunkBytes == 0 || opts.chunkBytes > 16384 then
    throw s!"--chunk-bytes must be in 1..16384, got {opts.chunkBytes}"
  if opts.clkTck == 0 then
    throw "--clkTck must be positive"
  if opts.workload == "large" || opts.workload == "paused" then
    if opts.bodyBytes == 0 then
      throw "--body-bytes must be positive for large and paused workloads"
    if opts.bodyBytes % opts.chunkBytes != 0 then
      throw s!"--body-bytes {opts.bodyBytes} is not a multiple of --chunk-bytes {opts.chunkBytes}"
  if opts.workload == "paused" && opts.streams != 2 then
    throw s!"paused workload requires --streams 2, got {opts.streams}"

def runMain (args : List String) : IO UInt32 := do
  try
    match parseArgsAux args {} with
    | .error detail =>
        IO.eprintln s!"client-http2-streaming driver: {detail}"
        IO.eprintln usage
        pure 2
    | .ok opts =>
        if opts.help then
          IO.println usage
          pure 0
        else
          match validateOptions opts with
          | .error detail =>
              IO.eprintln s!"client-http2-streaming driver: {detail}"
              IO.eprintln usage
              pure 2
          | .ok () => do
              let chunkSum := chunkChecksum opts.chunkBytes
              let result ← runBench opts chunkSum
              IO.println (formatRow opts result)
              (← IO.getStdout).flush
              for error in result.errors do
                IO.eprintln s!"client-http2-streaming driver failure: {error}"
              pure (if result.errors.isEmpty && result.failed == 0 then 0 else 1)
  catch error =>
    IO.eprintln s!"client-http2-streaming driver: {error}"
    pure 2

end ClientHttp2StreamingBench

def main (args : List String) : IO UInt32 :=
  ClientHttp2StreamingBench.runMain args

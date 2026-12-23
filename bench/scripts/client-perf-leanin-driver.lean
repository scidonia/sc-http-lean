/-
  Focused loopback measurement driver for the public `TransportLeanin.Client` surfaces.

  Actor: Lean worker tasks on a benchmark-owned `LeanIn.Runtime.Executor` with one carrier
  lane per worker, driving the public `Client`, `Standalone` and `OriginPool` entry points
  against the `anchor-hyper` loopback peer at `127.0.0.1:<port>` for one fixed-duration
  warmup and measured window.

  Boundary: public `TransportLeanin.Client` calls, public `Http.*` request/stream values and
  the loopback wire traffic; no private client, pool or connection state is named.

  Construction:
    * `lean-client-n<k>` constructs one public `Client` on a benchmark-owned executor with
      `k` worker lanes. Offered concurrency is distributed across the worker lanes, so each
      worker lazily creates its own `(worker, PoolKey)` backend: one H2 connection per worker
      under the peer's advertised stream cap, or an H1 pool bounded per worker by
      `--max-connections` (default/1/2/4) with `--pending-limit` above offered concurrency.
    * `lean-standalone` constructs one public `Standalone` on worker lane 0 and drives all
      offered concurrency from that owner lane.
    * `lean-originpool` constructs one public `OriginPool` and two public `Client` handles
      sharing it on worker lane 0 (`--clients 2`); both handles resolve to the one shared
      `(worker, PoolKey)` entry, and the pool is closed after both clients.
    * `handshake` `cold` constructs a fresh `Standalone` connection/session per operation on
      the operation's worker lane (LeanIn fresh-connection construction); `reuse` retains
      the arm's configured client/pool across requests.

  Workloads match `bench/anchor-hyper`:
    bodyless, small, upload, streaming, duplex (h2), subscription (h2), handshake
    (cold/reuse), backpressure. H1 carries whole responses through `Client.run` /
    `Standalone.run`; H2 incremental responses use `openStream` with `.duplex` for
    streaming, duplex and backpressure, and `.subscription` for subscription. Every full
    response is validated for status 200, exact body bytes, chunk count/pattern and
    Content-Length when present; any mismatch or failure fails the arm.

  Backpressure construction: the peer's deterministic 256 KiB response exceeds the default
  64 KiB HTTP/2 receiving window. The production HTTP/2 core bounds one response at 1024
  frames, and its per-frame WINDOW_UPDATE lets hyper split 512-byte chunks into many smaller
  frames at the window boundary; a full 256 KiB `.duplex` read therefore ends in
  `Http.H2.ProtocolError.tooManyFrames 1024`. The H2 LeanIn backpressure operation consumes
  and validates exactly 98304 bytes (96 KiB: past the window, below the frame cap) against
  the byte-k%251 pattern, then cleanly cancels the stream; its row ends with
  `backpressure_prefix_bytes=98304 backpressure_cancel=true` so it is not read as full-body
  completion. Each H2 backpressure prefix operation uses a fresh arm-specific client instance
  for its worker lane (`Standalone` for `lean-standalone`, `Client` for `lean-client-n*`, and
  `OriginPool` with its two `Client` handles for `lean-originpool`, recorded as
  `handshake=cold`) and closes it, because a cancelled response leaves in-flight frames that
  fragment the next stream's frames on a reused connection. H1 LeanIn backpressure keeps full
  256 KiB body consumption.

  Output: exactly one keyed `cperf-client` row on stdout after the measured window, then the
  process waits for stdin EOF before exiting (so the orchestrator can sample process CPU).
  Exit status is nonzero when any operation failed. Measured values are recorded, never
  asserted.
-/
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

namespace ClientPerfLeanin

/-! ## Workload constants and deterministic bodies -/

def fixedBodySize : Nat := 200
def bodyPrefix : String := "sc-http-lean bench-serving fixed 200-byte response body "
def chunkSize : Nat := 512
def chunkCount : Nat := 8
def uploadSize : Nat := 4096
def backpressureSize : Nat := 262144
def patternMod : Nat := 251

def repeatedByte (n : Nat) (value : UInt8) : ByteArray :=
  ByteArray.mk (Array.replicate n value)

def patternBytes (len : Nat) : ByteArray :=
  ByteArray.mk ((Array.range len).map fun i => UInt8.ofNat (i % patternMod))

def chunkedBytes (chunks size base : Nat) : ByteArray :=
  ByteArray.mk ((Array.range (chunks * size)).map fun i =>
    UInt8.ofNat (base + i / size))

def fixedBody : ByteArray :=
  Id.run do
    let prefixBytes := bodyPrefix.toUTF8
    if prefixBytes.size >= fixedBodySize then
      return ByteArray.empty
    else
      return prefixBytes ++ repeatedByte (fixedBodySize - prefixBytes.size) (UInt8.ofNat 120)

def uploadBody : ByteArray := patternBytes uploadSize
def backpressureBody : ByteArray := patternBytes backpressureSize
def streamingBody : ByteArray := chunkedBytes chunkCount chunkSize 0x41
def subscriptionBody : ByteArray := chunkedBytes chunkCount chunkSize 0x61
def duplexResponseBody : ByteArray := chunkedBytes chunkCount chunkSize 0x71

/-! ## Formatting and statistics -/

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

/-! ## Bounded log histogram sampler -/

def samplerSubBuckets : Nat := 16
def samplerOctaves : Nat := 32
def samplerOverflowBucket : Nat := 1 + samplerSubBuckets * samplerOctaves
def samplerBuckets : Nat := samplerOverflowBucket + 1
def samplerKind : String := "bounded-log-histogram"

def latencyBucket (nanos : Nat) : Nat :=
  if nanos == 0 then
    0
  else
    let octave := Nat.log2 nanos
    if octave >= samplerOctaves then
      samplerOverflowBucket
    else
      let base := 1 <<< octave
      let offset := nanos - base
      let sub := (offset * samplerSubBuckets) / base
      1 + octave * samplerSubBuckets + sub

def bucketUpperBound (bucket maxNanos : Nat) : Nat :=
  if bucket == 0 then
    0
  else if bucket == samplerOverflowBucket then
    maxNanos
  else
    let idx := bucket - 1
    let octave := idx / samplerSubBuckets
    let sub := idx % samplerSubBuckets
    let base := 1 <<< octave
    let upper := base + ((sub + 1) * base) / samplerSubBuckets
    min upper maxNanos

structure Histogram where
  counts : Array Nat := Array.replicate samplerBuckets 0
  count : Nat := 0
  sum : Nat := 0
  max : Nat := 0
deriving Inhabited

def Histogram.merge (left right : Histogram) : Histogram :=
  { counts := (Array.range samplerBuckets).map fun i =>
      left.counts[i]! + right.counts[i]!
    count := left.count + right.count
    sum := left.sum + right.sum
    max := Nat.max left.max right.max }

def Histogram.insert (hist : Histogram) (nanos : Nat) : Histogram :=
  let idx := latencyBucket nanos
  { counts := hist.counts.set! idx (hist.counts[idx]! + 1)
    count := hist.count + 1
    sum := hist.sum + nanos
    max := Nat.max hist.max nanos }

def Histogram.quantile (hist : Histogram) (percent : Nat) : Nat :=
  Id.run do
    if hist.count == 0 then
      return 0
    else
      let rank := (percent * hist.count + 99) / 100
      let target := if rank == 0 then 0 else rank - 1
      let mut cumulative := 0
      for i in [0:samplerBuckets] do
        cumulative := cumulative + hist.counts[i]!
        if cumulative > target then
          return bucketUpperBound i hist.max
      return hist.max

structure HistogramCells where
  buckets : Array (IO.Ref Nat)
  countRef : IO.Ref Nat
  sumRef : IO.Ref Nat
  maxRef : IO.Ref Nat

def HistogramCells.new : IO HistogramCells := do
  let bucketRefs ← (List.range samplerBuckets).mapM fun _ => IO.mkRef (0 : Nat)
  let countRef ← IO.mkRef (0 : Nat)
  let sumRef ← IO.mkRef (0 : Nat)
  let maxRef ← IO.mkRef (0 : Nat)
  pure { buckets := bucketRefs.toArray, countRef := countRef, sumRef := sumRef, maxRef := maxRef }

def HistogramCells.record (cells : HistogramCells) (nanos : Nat) : IO Unit := do
  let idx := latencyBucket nanos
  let bucketRef ← match cells.buckets[idx]? with
    | some r => pure r
    | none => throw (IO.userError s!"sampler bucket {idx} out of range")
  let current ← bucketRef.get
  bucketRef.set (current + 1)
  let count ← cells.countRef.get
  cells.countRef.set (count + 1)
  let sum ← cells.sumRef.get
  cells.sumRef.set (sum + nanos)
  let currentMax ← cells.maxRef.get
  if nanos > currentMax then
    cells.maxRef.set nanos

def HistogramCells.snapshot (cells : HistogramCells) : IO Histogram := do
  let counts ← cells.buckets.toList.mapM fun r => r.get
  pure {
    counts := counts.toArray
    count := ← cells.countRef.get
    sum := ← cells.sumRef.get
    max := ← cells.maxRef.get }

inductive OpOutcome where
  | ok
  | busy
  | failed (detail : String)

structure WorkerStats where
  completed : Nat := 0
  failed : Nat := 0
  busy : Nat := 0
  samples : Histogram := {}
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
    samples := left.samples.merge right.samples
    errors := appendErrors left.errors right.errors }

def WorkerStats.record (stats : WorkerStats) (outcome : OpOutcome)
    (counting : Bool) (latencyNanos : Nat) : WorkerStats :=
  match outcome with
  | .ok =>
      if counting then
        { stats with
            completed := stats.completed + 1
            samples := stats.samples.insert latencyNanos }
      else stats
  | .busy =>
      { stats with busy := stats.busy + 1 }
  | .failed detail =>
      { stats with
          failed := stats.failed + 1
          errors := if stats.errors.size < 5 then stats.errors.push detail
                    else stats.errors }

structure PerfCells where
  completedRef : IO.Ref Nat
  failedRef : IO.Ref Nat
  busyRef : IO.Ref Nat
  errorsRef : IO.Ref (Array String)
  samples : HistogramCells

def PerfCells.new : IO PerfCells := do
  let completedRef ← IO.mkRef (0 : Nat)
  let failedRef ← IO.mkRef (0 : Nat)
  let busyRef ← IO.mkRef (0 : Nat)
  let errorsRef ← IO.mkRef (#[] : Array String)
  let samples ← HistogramCells.new
  pure {
    completedRef := completedRef
    failedRef := failedRef
    busyRef := busyRef
    errorsRef := errorsRef
    samples := samples }

def PerfCells.record (cells : PerfCells) (outcome : OpOutcome)
    (counting : Bool) (latencyNanos : Nat) : IO Unit := do
  match outcome with
  | .ok =>
      if counting then do
        let completed ← cells.completedRef.get
        cells.completedRef.set (completed + 1)
        cells.samples.record latencyNanos
  | .busy => do
      let busy ← cells.busyRef.get
      cells.busyRef.set (busy + 1)
  | .failed detail => do
      let failed ← cells.failedRef.get
      cells.failedRef.set (failed + 1)
      let errors ← cells.errorsRef.get
      if errors.size < 5 then
        cells.errorsRef.set (errors.push detail)

def PerfCells.snapshot (cells : PerfCells) : IO WorkerStats := do
  pure {
    completed := ← cells.completedRef.get
    failed := ← cells.failedRef.get
    busy := ← cells.busyRef.get
    samples := ← cells.samples.snapshot
    errors := ← cells.errorsRef.get }

structure PerfResult where
  stats : WorkerStats := {}
  wallNanos : Nat := 0
  preCpuTicks : Nat := 0
  windowCpuTicks : Nat := 0
  totalCpuTicks : Nat := 0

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

def isBusyClientError (error : TransportLeanin.Client.Error) : Bool :=
  match error with
  | .busy _ => true
  | _ => false

def classifyFailure (label : String)
    (failure : Http.Session.Failure TransportLeanin.Client.Error) : OpOutcome :=
  match failure with
  | .transport error =>
      if isBusyClientError error then .busy
      else .failed s!"{label}: {reprStr failure}"
  | _ => .failed s!"{label}: {reprStr failure}"

def classifyStreamFailure (label : String)
    (failure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) : OpOutcome :=
  match failure with
  | .stream (.transport error) =>
      if isBusyClientError error then .busy
      else .failed s!"{label}: {reprStr failure}"
  | _ => .failed s!"{label}: {reprStr failure}"

def errorOutcome (label : String) (error : TransportLeanin.Client.Error) : OpOutcome :=
  match error with
  | .busy _ => .busy
  | _ => .failed s!"{label}: {reprStr error}"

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

/-- The incremental duplex request body source: eight 512-byte pieces, piece `i` being 512
copies of `0x31 + i`, with a total declared length of 4096 octets and a fresh cursor per
attempt. -/
def duplexBodySource : BodySource :=
  { length := some (chunkCount * chunkSize)
    openReader := do
      let index ← IO.mkRef (0 : Nat)
      pure { next := do
        let i ← index.get
        index.set (i + 1)
        if i < chunkCount then
          pure (.piece (repeatedByte chunkSize (UInt8.ofNat (0x31 + i))))
        else pure .end } }

def buildRequest (port : Nat) (workload : String) : IO Request := do
  let builder := Http.Client.RequestBuilder.new (loopbackUrl port)
  match workload with
  | "bodyless" | "small" | "streaming" | "subscription" | "handshake" | "backpressure" =>
      pure builder.build
  | "upload" =>
      pure ((builder.withMethod .post).withBody uploadBody).build
  | "duplex" =>
      pure ((builder.withMethod .post).withBodySource duplexBodySource).build
  | other =>
      throw (IO.userError s!"unknown workload {reprStr other}")

/-! ## Stream validation -/

structure StreamCursor where
  offset : Nat := 0
  pieces : Nat := 0

def validateStreamEvent (kind : Http.Session.StreamKind) (expected : ByteArray)
    (strictChunks : Bool) (cursor : StreamCursor)
    (event : Http.Session.StreamEvent) : Except String StreamCursor :=
  Id.run do
    let bytes? :=
      match kind, event with
      | .subscription, .message bytes => some bytes
      | .subscription, _ => none
      | _, .piece (.data bytes) => some bytes
      | _, _ => none
    match bytes? with
    | none => return .error s!"unexpected stream event at piece {cursor.pieces}"
    | some bytes =>
        if strictChunks then
          let totalChunks := expected.size / chunkSize
          if cursor.pieces >= totalChunks then
            return .error s!"unexpected extra stream chunk at index {cursor.pieces}"
          else if bytes.size != chunkSize then
            return .error s!"chunk {cursor.pieces} has {bytes.size} bytes, expected {chunkSize}"
          else
            let expectedChunk := expected.extract (cursor.pieces * chunkSize)
              ((cursor.pieces + 1) * chunkSize)
            if bytes == expectedChunk then
              return .ok { offset := cursor.offset + bytes.size, pieces := cursor.pieces + 1 }
            else return .error s!"chunk {cursor.pieces} bytes mismatch"
        else
          if cursor.offset + bytes.size > expected.size then
            return .error s!"response body exceeds expected length {expected.size}"
          else
            let expectedPiece := expected.extract cursor.offset (cursor.offset + bytes.size)
            if bytes == expectedPiece then
              return .ok { offset := cursor.offset + bytes.size, pieces := cursor.pieces + 1 }
            else return .error s!"response body mismatch at offset {cursor.offset}"

/-- The deterministic backpressure response is 256 KiB, but the production HTTP/2 core's
per-stream response bound is 1024 frames and its per-frame WINDOW_UPDATE lets hyper split
512-byte chunks into many smaller frames once the 64 KiB window is crossed. LeanIn HTTP/2
backpressure therefore consumes and validates exactly this 96 KiB prefix (crossing the
default window and forcing WINDOW_UPDATE) and cleanly cancels the stream. -/
def backpressurePrefixBytes : Nat := 98304

partial def pullStreamEvents (label : String) (kind : Http.Session.StreamKind)
    (expected : ByteArray) (strictChunks : Bool) (byteLimit? : Option Nat)
    (handle : StreamHandle) (cursor : StreamCursor) :
    LeanIn.Task.Async (Except OpOutcome StreamCursor) := do
  match ← StreamHandle.next? handle with
  | .error failure => pure (.error (classifyStreamFailure label failure))
  | .ok none => pure (.ok cursor)
  | .ok (some event) =>
      match validateStreamEvent kind expected strictChunks cursor event with
      | .error detail => pure (.error (.failed s!"{label}: {detail}"))
      | .ok next =>
          match byteLimit? with
          | some limit =>
              if next.offset >= limit then pure (.ok next)
              else pullStreamEvents label kind expected strictChunks byteLimit? handle next
          | none => pullStreamEvents label kind expected strictChunks byteLimit? handle next

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def finishStream (label : String) (kind : Http.Session.StreamKind)
    (expected : ByteArray) (strictChunks complete : Bool) (handle : StreamHandle) :
    LeanIn.Task.Async OpOutcome := do
  let byteLimit? := if strictChunks then none else some backpressurePrefixBytes
  match ← pullStreamEvents label kind expected strictChunks byteLimit? handle {} with
  | .error outcome => do
      let _ ← StreamHandle.cancel handle
      pure outcome
  | .ok cursor =>
      if !strictChunks then
        if cursor.offset != backpressurePrefixBytes then do
          let _ ← StreamHandle.cancel handle
          pure (.failed s!"{label}: consumed prefix {cursor.offset} bytes, expected {backpressurePrefixBytes}")
        else
          match ← StreamHandle.cancel handle with
          | .ok () => pure (.ok : OpOutcome)
          | .error failure => pure (classifyStreamFailure label failure)
      else
        let completeTail? :=
          if cursor.offset != expected.size then
            some s!"received {cursor.offset} bytes, expected {expected.size}"
          else if cursor.pieces != expected.size / chunkSize then
            some s!"received {cursor.pieces} chunks, expected {expected.size / chunkSize}"
          else none
        match completeTail? with
        | some detail => do
            let _ ← StreamHandle.cancel handle
            pure (.failed s!"{label}: {detail}")
        | none => do
          let completeOutcome ←
            if complete then
              match ← StreamHandle.complete handle with
              | .ok () => pure (.ok : OpOutcome)
              | .error failure => pure (classifyStreamFailure label failure)
            else
              pure (.ok : OpOutcome)
          match completeOutcome with
          | .ok =>
              match ← StreamHandle.await handle with
              | .error failure => pure (classifyStreamFailure label failure)
              | .ok response => pure (checkResponse label expected response)
          | other => pure other

def runH2Stream (label : String) (kind : Http.Session.StreamKind)
    (expected : ByteArray) (strictChunks : Bool)
    (openAction : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) StreamHandle))
    (complete : Bool) : LeanIn.Task.Async OpOutcome := do
  match ← openAction with
  | .error failure => pure (classifyStreamFailure label failure)
  | .ok handle => finishStream label kind expected strictChunks complete handle

/-! ## Workload driver over a public run/openStream surface -/

def runWorkload (port : Nat) (protocol : String) (workload : String)
    (runBuffered : Request → LeanIn.Task.Async
      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))
    (openStream : Request → Http.Session.StreamKind → LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) StreamHandle)) :
    LeanIn.Task.Async OpOutcome := do
  match workload with
  | "bodyless" | "handshake" =>
      let request ← LeanIn.Task.Async.ofIO (buildRequest port workload)
      match ← runBuffered request with
      | .ok response => pure (checkResponse workload ByteArray.empty response)
      | .error failure => pure (classifyFailure workload failure)
  | "small" =>
      let request ← LeanIn.Task.Async.ofIO (buildRequest port workload)
      match ← runBuffered request with
      | .ok response => pure (checkResponse workload fixedBody response)
      | .error failure => pure (classifyFailure workload failure)
  | "upload" =>
      let request ← LeanIn.Task.Async.ofIO (buildRequest port workload)
      match ← runBuffered request with
      | .ok response => pure (checkResponse workload fixedBody response)
      | .error failure => pure (classifyFailure workload failure)
  | "streaming" =>
      if protocol == "h1" then
        let request ← LeanIn.Task.Async.ofIO (buildRequest port workload)
        match ← runBuffered request with
        | .ok response => pure (checkResponse workload streamingBody response)
        | .error failure => pure (classifyFailure workload failure)
      else do
        let request ← LeanIn.Task.Async.ofIO (buildRequest port workload)
        runH2Stream workload .duplex streamingBody true
          (openStream request .duplex) false
  | "backpressure" =>
      if protocol == "h1" then
        let request ← LeanIn.Task.Async.ofIO (buildRequest port workload)
        match ← runBuffered request with
        | .ok response => pure (checkResponse workload backpressureBody response)
        | .error failure => pure (classifyFailure workload failure)
      else do
        let request ← LeanIn.Task.Async.ofIO (buildRequest port workload)
        runH2Stream workload .duplex backpressureBody false
          (openStream request .duplex) false
  | "duplex" =>
      let request ← LeanIn.Task.Async.ofIO (buildRequest port workload)
      runH2Stream workload .duplex duplexResponseBody true
        (openStream request .duplex) false
  | "subscription" =>
      let request ← LeanIn.Task.Async.ofIO (buildRequest port workload)
      runH2Stream workload .subscription subscriptionBody true
        (openStream request .subscription) true
  | other =>
      pure (.failed s!"unknown workload {reprStr other}")

/-- A fresh connection/session handshake operation on the calling owner lane: construct a new
`Standalone`, run one bodyless request, validate the empty 200 response, and close it. -/
def coldHandshakeOperation {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Standalone.Config) (controls : IO TransportLeanin.Controls)
    (port : Nat) :
    LeanIn.Task.Async OpOutcome := do
  let request := (Http.Client.RequestBuilder.new (loopbackUrl port)).build
  match ← Standalone.new e config controls with
  | .error error => pure (errorOutcome "handshake cold Standalone.new" error)
  | .ok standalone => do
      let runOutcome ←
        match ← Standalone.run standalone request with
        | .ok response => pure (checkResponse "handshake cold" ByteArray.empty response)
        | .error failure => pure (classifyFailure "handshake cold" failure)
      let closeDetail? ←
        match ← Standalone.close standalone with
        | .ok none => pure (none : Option String)
        | .ok (some error) => pure (some s!"standalone close note: {reprStr error}")
        | .error error => pure (some s!"standalone close failed: {reprStr error}")
      pure (mergeClose runOutcome closeDetail?)

/-! ## Options, plan and row -/

structure Options where
  arm : String := ""
  port : Nat := 0
  protocol : String := ""
  workload : String := ""
  workers : Nat := 0
  maxConnections : String := "default"
  m : Nat := 0
  concurrency : Nat := 0
  handshake : String := ""
  warmupMillis : Nat := 2000
  measureMillis : Nat := 5000
  clients : Nat := 0
  pendingLimit : Nat := 0
  help : Bool := false

structure Plan where
  arm : String := ""
  port : Nat := 0
  protocol : String := ""
  workload : String := ""
  handshake : String := "none"
  workers : Nat := 1
  declaredWorkers : Nat := 1
  clients : Nat := 1
  maxConnectionsLabel : String := "default"
  effectiveMaxConnections : Nat := 1
  m : Nat := 1
  concurrency : Nat := 1
  pendingLimit : Nat := 0
  connections : Nat := 1
  warmupMillis : Nat := 0
  measureMillis : Nat := 0
  warmupNanos : Nat := 0
  measureNanos : Nat := 0

def usage : String :=
  "usage: Driver.lean --arm <lean-client-n1|lean-client-n2|lean-client-n4|lean-client-n8|lean-standalone|lean-originpool> --port <n> --protocol <h1|h2> --workload <bodyless|small|upload|streaming|duplex|subscription|handshake|backpressure> [--workers <n>] [--max-connections <default|n>] [--m <n>] [--concurrency <n>] [--handshake <cold|reuse|none>] [--warmup-seconds <s>] [--measure-seconds <s>] [--clients <n>] [--pending-limit <n>] [--help]"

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
  | "--arm" :: value :: rest =>
      parseArgsAux rest { options with arm := value }
  | "--port" :: value :: rest => do
      let port ← parseNatural "--port" value
      parseArgsAux rest { options with port := port }
  | "--protocol" :: value :: rest =>
      parseArgsAux rest { options with protocol := value }
  | "--workload" :: value :: rest =>
      parseArgsAux rest { options with workload := value }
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
  | "--handshake" :: value :: rest =>
      parseArgsAux rest { options with handshake := value }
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
  | flag :: _ =>
      throw (IO.userError s!"unexpected argument {reprStr flag}\n{usage}")

private def armWorkers (arm : String) : IO Nat := do
  match arm with
  | "lean-client-n1" => pure 1
  | "lean-client-n2" => pure 2
  | "lean-client-n4" => pure 4
  | "lean-client-n8" => pure 8
  | "lean-standalone" => pure 1
  | "lean-originpool" => pure 1
  | other => throw (IO.userError s!"unknown arm {reprStr other}\n{usage}")

private def validateWorkload (workload : String) : IO Unit := do
  match workload with
  | "bodyless" | "small" | "upload" | "streaming" | "duplex" | "subscription"
  | "handshake" | "backpressure" => pure ()
  | other => throw (IO.userError s!"unknown workload {reprStr other}\n{usage}")

def resolvePlan (options : Options) : IO Plan := do
  if options.help then
    pure {}
  else do
    if options.arm.isEmpty then
      throw (IO.userError s!"--arm is required\n{usage}")
    let declared := ← armWorkers options.arm
    let workers ←
      if options.workers == 0 then pure declared
      else if options.workers == declared then pure declared
      else throw (IO.userError s!"--workers {options.workers} does not match arm {options.arm} ({declared})")
    if options.port == 0 || options.port > 65535 then
      throw (IO.userError s!"--port expects a port in 1..65535, got {options.port}")
    if options.protocol != "h1" && options.protocol != "h2" then
      throw (IO.userError s!"--protocol expects h1 or h2, got {reprStr options.protocol}")
    validateWorkload options.workload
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
    if options.protocol == "h1" &&
        (options.workload == "duplex" || options.workload == "subscription") then
      throw (IO.userError s!"--workload {options.workload} requires --protocol h2")
    let (maxLabel, effectiveMax) ←
      match options.maxConnections with
      | "default" => pure ("default", 1)
      | raw =>
          match raw.toNat? with
          | some value =>
              if value == 0 then
                throw (IO.userError "--max-connections expects default or a positive integer")
              else pure (toString value, value)
          | none =>
              throw (IO.userError s!"--max-connections expects default or a positive integer, got {reprStr raw}")
    let m ←
      if options.protocol == "h1" then
        if options.m == 0 || options.m == 1 then pure 1
        else throw (IO.userError "--m for h1 must be 1")
      else
        if options.m == 0 then pure 8
        else pure options.m
    if options.concurrency == 0 then
      throw (IO.userError "--concurrency expects a positive integer")
    let pendingLimit :=
      if options.pendingLimit == 0 then max 64 options.concurrency
      else options.pendingLimit
    if pendingLimit < options.concurrency then
      throw (IO.userError s!"--pending-limit {pendingLimit} is below offered concurrency {options.concurrency}")
    let clients ←
      if options.arm == "lean-originpool" then
        if options.clients == 0 || options.clients == 2 then pure 2
        else throw (IO.userError "--clients for lean-originpool must be 2")
      else
        if options.clients == 0 || options.clients == 1 then pure 1
        else throw (IO.userError "--clients for this arm must be 1")
    if options.measureMillis == 0 then
      throw (IO.userError "--measure-seconds must be positive")
    let connections :=
      if options.protocol == "h1" then
        match options.arm with
        | "lean-standalone" | "lean-originpool" => effectiveMax
        | _ => workers * effectiveMax
      else
        match options.arm with
        | "lean-standalone" | "lean-originpool" => 1
        | _ => workers
    let warmupNanos := options.warmupMillis * 1000000
    let measureNanos := options.measureMillis * 1000000
    pure {
      arm := options.arm
      port := options.port
      protocol := options.protocol
      workload := options.workload
      handshake := handshake
      workers := workers
      declaredWorkers := declared
      clients := clients
      maxConnectionsLabel := maxLabel
      effectiveMaxConnections := effectiveMax
      m := m
      concurrency := options.concurrency
      pendingLimit := pendingLimit
      connections := connections
      warmupMillis := options.warmupMillis
      measureMillis := options.measureMillis
      warmupNanos := warmupNanos
      measureNanos := measureNanos }

def workerCountFor (concurrency workers w : Nat) : Nat :=
  Id.run do
    let base := concurrency / workers
    let rem := concurrency % workers
    return base + (if w < rem then 1 else 0)

def joinComma (parts : List String) : String :=
  match parts with
  | [] => ""
  | x :: xs => xs.foldl (fun acc s => acc ++ "," ++ s) x

def laneLoopCounts (plan : Plan) : List (Nat × Nat) :=
  if plan.arm == "lean-standalone" || plan.arm == "lean-originpool" then
    [(0, plan.concurrency)]
  else
    (List.range plan.workers).map fun w =>
      (w, workerCountFor plan.concurrency plan.workers w)

def laneLoopsToken (plan : Plan) : String :=
  joinComma ((laneLoopCounts plan).map fun entry => s!"{entry.1}:{entry.2}")

def taskCountFor (plan : Plan) : Nat :=
  (laneLoopCounts plan).foldl (fun acc entry => acc + entry.2) 0

def formatRow (plan : Plan) (result : PerfResult) (totalWallNanos : Nat) : String :=
  Id.run do
    let stats := result.stats
    let p50 := stats.samples.quantile 50
    let p99 := stats.samples.quantile 99
    let reqS := formatRate3 stats.completed plan.measureNanos
    let wallS := formatMillis3 ((result.wallNanos + 500000) / 1000000)
    let totalWallS := formatNanosSeconds3 totalWallNanos
    let warmS := formatMillis3 plan.warmupMillis
    let measS := formatMillis3 plan.measureMillis
    let windowCpu := formatCpuTicks result.windowCpuTicks
    let preCpu := formatCpuTicks result.preCpuTicks
    let totalCpu := formatCpuTicks result.totalCpuTicks
    let freshPrefix := plan.protocol == "h2" && plan.workload == "backpressure"
    let handshakeLabel := if freshPrefix then "cold" else plan.handshake
    let suffix :=
      if freshPrefix then
        s!" backpressure_prefix_bytes={backpressurePrefixBytes} backpressure_cancel=true"
      else ""
    return s!"cperf-client client=leanin protocol={plan.protocol} workload={plan.workload} runtime=leanin workers={plan.workers} declared_workers={plan.declaredWorkers} connections={plan.connections} max_connections={plan.maxConnectionsLabel} m={plan.m} concurrency={plan.concurrency} pending_limit={plan.pendingLimit} handshake={handshakeLabel} warmup_s={warmS} measure_s={measS} wall_s={wallS} completed={stats.completed} failed={stats.failed} busy={stats.busy} req_s={reqS} p50_ns={p50} p99_ns={p99} window_cpu_s={windowCpu} pre_window_cpu_s={preCpu} total_cpu_s={totalCpu} total_wall_s={totalWallS} max_ns={stats.samples.max} sampler_kind={samplerKind} sampler_buckets={samplerBuckets} task_count={taskCountFor plan} lane_loops={laneLoopsToken plan}{suffix}"

/-! ## Runtime helpers and per-arm driving -/

def protocolPreference (protocol : String) : Http.Protocol.Preference :=
  if protocol == "h2" then .http2 else .http1

def makeStandaloneConfig (port : Nat) (protocol : String)
    (maxConnections pendingLimit : Nat) : IO Standalone.Config := do
  match Http.Client.Origin.ofUrl? (loopbackUrl port) with
  | none => throw (IO.userError s!"loopback port {port} has no canonical origin")
  | some origin =>
      pure {
        destination :=
          { origin := origin, protocol := protocolPreference protocol }
        maxConnections := maxConnections
        pendingLimit := pendingLimit }

def makeClientConfig (protocol : String) (maxConnections pendingLimit : Nat)
    (pool? : Option OriginPool := none) : TransportLeanin.Client.Config :=
  { connection := { protocol := protocolPreference protocol }
    maxConnections := maxConnections
    pendingLimit := pendingLimit
    pool := pool? }

def pinnedAsync {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync action))

def runUnpinnedIO {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
    (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _task ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

partial def phaseLoopGo (op : Nat → LeanIn.Task.Async OpOutcome)
    (endNanos : Nat) (counting : Bool) (seq : Nat) (cells : PerfCells) :
    LeanIn.Task.Async WorkerStats := do
  let now ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  if now >= endNanos then
    LeanIn.Task.Async.ofIO cells.snapshot
  else do
    let started ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    let outcome ← op seq
    let ended ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    LeanIn.Task.Async.ofIO (cells.record outcome counting (ended - started))
    phaseLoopGo op endNanos counting (seq + 1) cells

def phaseLoop (op : Nat → LeanIn.Task.Async OpOutcome)
    (endNanos : Nat) (counting : Bool) (seq : Nat) :
    LeanIn.Task.Async WorkerStats := do
  let cells ← LeanIn.Task.Async.ofIO PerfCells.new
  phaseLoopGo op endNanos counting seq cells

def runPhaseProgram (op : Nat → LeanIn.Task.Async OpOutcome)
    (endNanos : Nat) (counting : Bool) (count : Nat) :
    LeanIn.Task.Async WorkerStats := do
  let mut tasks : Array (LeanIn.Task.Task WorkerStats) := #[]
  for _ in [0:count] do
    let task ← LeanIn.Task.Async.spawn (phaseLoop op endNanos counting 0)
    tasks := tasks.push task
  let mut total : WorkerStats := {}
  for task in tasks do
    let stats ← LeanIn.Task.Async.await task
    total := total.merge stats
  pure total

def combinePhases (warm measure : WorkerStats) : WorkerStats :=
  { measure with
      failed := warm.failed + measure.failed
      busy := warm.busy + measure.busy
      errors := appendErrors warm.errors measure.errors }

def makePerfResult (warm measure : WorkerStats)
    (measureStart measureEnd preTicks endTicks : Nat) : PerfResult :=
  let windowTicks := if endTicks >= preTicks then endTicks - preTicks else 0
  { stats := combinePhases warm measure
    wallNanos := measureEnd - measureStart
    preCpuTicks := preTicks
    windowCpuTicks := windowTicks
    totalCpuTicks := endTicks }

def runUnpinnedPhasesFrom (plan : Plan) (warmEnd : Nat)
    (op : Nat → LeanIn.Task.Async OpOutcome) : LeanIn.Task.Async PerfResult := do
  let warmStats ← runPhaseProgram op warmEnd false plan.concurrency
  let preTicks ← LeanIn.Task.Async.ofIO readSelfCpuTicks
  let measureStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let measureEndNanos := measureStart + plan.measureNanos
  let measureStats ← runPhaseProgram op measureEndNanos true plan.concurrency
  let measureEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let endTicks ← LeanIn.Task.Async.ofIO readSelfCpuTicks
  pure (makePerfResult warmStats measureStats measureStart measureEnd preTicks endTicks)

def runPinnedPhase {cap : Nat} (plan : Plan) (e : LeanIn.Runtime.Executor cap)
    (op : Nat → LeanIn.Task.Async OpOutcome)
    (endNanos : Nat) (counting : Bool) :
    LeanIn.Task.Async (Except String WorkerStats) := do
  let mut entries : Array (LeanIn.Runtime.PinnedEntry WorkerStats) := #[]
  for w in [0:plan.workers] do
    let count := workerCountFor plan.concurrency plan.workers w
    if count > 0 then do
      let body := pinnedAsync (runPhaseProgram op endNanos counting count)
      match ← LeanIn.Runtime.Pinned.startOn e w body with
      | .error refusal =>
          return .error s!"Pinned.startOn worker {w} refused: {reprStr refusal}"
      | .ok entry => entries := entries.push entry
  let mut total : WorkerStats := {}
  for entry in entries do
    match ← LeanIn.Runtime.PinnedEntry.await entry with
    | .completed stats => total := total.merge stats
    | .failed cause => return .error s!"worker entry failed: {cause}"
    | .cancelled cause => return .error s!"worker entry cancelled: {cause}"
    | .laneStopped => return .error "worker entry settled laneStopped"
  pure (.ok total)

def runPinnedPhasesFrom {cap : Nat} (plan : Plan) (e : LeanIn.Runtime.Executor cap)
    (warmEnd : Nat) (op : Nat → LeanIn.Task.Async OpOutcome) :
    LeanIn.Task.Async (Except String PerfResult) := do
  match ← runPinnedPhase plan e op warmEnd false with
  | .error detail => pure (.error detail)
  | .ok warmStats => do
      let preTicks ← LeanIn.Task.Async.ofIO readSelfCpuTicks
      let measureStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
      let measureEndNanos := measureStart + plan.measureNanos
      match ← runPinnedPhase plan e op measureEndNanos true with
      | .error detail => pure (.error detail)
      | .ok measureStats => do
          let measureEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
          let endTicks ← LeanIn.Task.Async.ofIO readSelfCpuTicks
          pure (.ok (makePerfResult warmStats measureStats measureStart measureEnd preTicks endTicks))

/-- Build the operation closure for one client arm. `choose` selects the public `Client`
handle per operation sequence (single handle for `lean-client-n*`, alternating handles for
`lean-originpool`). -/
def clientOperation (plan : Plan) (choose : Nat → Client) (seq : Nat) :
    LeanIn.Task.Async OpOutcome := do
  let client := choose seq
  let runBuffered := fun request => TransportLeanin.Client.Client.run client request
  let openStream := fun request kind =>
    TransportLeanin.Client.Client.openStream client request kind
  runWorkload plan.port plan.protocol plan.workload runBuffered openStream

def standaloneOperation (plan : Plan) (standalone : Standalone) (seq : Nat) :
    LeanIn.Task.Async OpOutcome := do
  let _ := seq
  let runBuffered := fun request => TransportLeanin.Client.Standalone.run standalone request
  let openStream := fun request kind =>
    TransportLeanin.Client.Standalone.openStream standalone request kind
  runWorkload plan.port plan.protocol plan.workload runBuffered openStream

/-- `lean-standalone` H2 backpressure prefix operation on a fresh connection: a cancelled
256 KiB response leaves in-flight frames on a reused connection that fragment the next
stream's frames, so each operation constructs a fresh worker-bound `Standalone`, opens a
`.duplex` stream with a bodyless request, validates exactly 98304 bytes, cancels the handle,
and closes it. -/
def freshStandaloneBackpressureOperation {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Standalone.Config) (controls : IO TransportLeanin.Controls)
    (port : Nat) :
    LeanIn.Task.Async OpOutcome := do
  match ← Standalone.new e config controls with
  | .error error => pure (errorOutcome "backpressure Standalone.new" error)
  | .ok standalone => do
      let request ← LeanIn.Task.Async.ofIO (buildRequest port "backpressure")
      let outcome ← runH2Stream "backpressure" .duplex backpressureBody false
        (Standalone.openStream standalone request .duplex) false
      let closeDetail? ←
        match ← Standalone.close standalone with
        | .ok none => pure (none : Option String)
        | .ok (some error) => pure (some s!"backpressure standalone close note: {reprStr error}")
        | .error error => pure (some s!"backpressure standalone close failed: {reprStr error}")
      pure (mergeClose outcome closeDetail?)

/-- `lean-client-n*`: a fresh public `Client` on the operation's worker lane per operation,
closed from an unpinned task. The executor carries the arm's `n` worker lanes. -/
def freshClientBackpressureOperation {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : TransportLeanin.Client.Config) (controls : IO TransportLeanin.Controls)
    (port : Nat) (push : LeanIn.Task.Item → BaseIO Unit) :
    LeanIn.Task.Async OpOutcome := do
  match ← LeanIn.Task.Async.ofIO
    (TransportLeanin.Client.Client.new e config controls) with
  | .error error => pure (errorOutcome "backpressure Client.new" error)
  | .ok client => do
      let request ← LeanIn.Task.Async.ofIO (buildRequest port "backpressure")
      let outcome ← runH2Stream "backpressure" .duplex backpressureBody false
        (TransportLeanin.Client.Client.openStream client request .duplex) false
      match ← runUnpinnedIO push (TransportLeanin.Client.Client.close client) with
      | none => pure outcome
      | some error =>
          pure (mergeClose outcome (some s!"backpressure Client.close: {reprStr error}"))

/-- `lean-originpool`: a fresh public `OriginPool` plus its two referencing `Client` handles
per operation, streaming through one pooled handle (alternating handles by operation
sequence), then closing both clients and the pool. -/
def freshOriginPoolBackpressureOperation {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls) (plan : Plan)
    (push : LeanIn.Task.Item → BaseIO Unit) (seq : Nat) :
    LeanIn.Task.Async OpOutcome := do
  let pool ← LeanIn.Task.Async.ofIO
    (TransportLeanin.Client.OriginPool.new e controls)
  let config := makeClientConfig plan.protocol plan.effectiveMaxConnections
    plan.pendingLimit (some pool)
  match ← LeanIn.Task.Async.ofIO
    (TransportLeanin.Client.Client.new e config controls) with
  | .error error => do
      LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close pool)
      pure (errorOutcome "backpressure OriginPool Client.new A" error)
  | .ok clientA =>
      match ← LeanIn.Task.Async.ofIO
        (TransportLeanin.Client.Client.new e config controls) with
      | .error error => do
          let _ ← runUnpinnedIO push (TransportLeanin.Client.Client.close clientA)
          LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close pool)
          pure (errorOutcome "backpressure OriginPool Client.new B" error)
      | .ok clientB => do
          let chosen := if seq % 2 == 0 then clientA else clientB
          let request ← LeanIn.Task.Async.ofIO (buildRequest plan.port "backpressure")
          let outcome ← runH2Stream "backpressure" .duplex backpressureBody false
            (TransportLeanin.Client.Client.openStream chosen request .duplex) false
          let mut result := outcome
          match ← runUnpinnedIO push (TransportLeanin.Client.Client.close clientA) with
          | none => pure ()
          | some error =>
              result := mergeClose result
                (some s!"backpressure OriginPool Client.close A: {reprStr error}")
          match ← runUnpinnedIO push (TransportLeanin.Client.Client.close clientB) with
          | none => pure ()
          | some error =>
              result := mergeClose result
                (some s!"backpressure OriginPool Client.close B: {reprStr error}")
          LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close pool)
          pure result

def runLeanin (plan : Plan) : IO (Except String PerfResult) := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 plan.workers
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock ← pure (LeanIn.Runtime.Clock.live hooks)
  let controls : IO TransportLeanin.Controls :=
    TransportLeanin.Controls.withoutStop hooks clock
  let push := LeanIn.Runtime.sharedPush e
  let coldHandshake := plan.workload == "handshake" && plan.handshake == "cold"
  let freshH2Backpressure := plan.protocol == "h2" && plan.workload == "backpressure"
  if plan.arm == "lean-standalone" then
    let config ← makeStandaloneConfig plan.port plan.protocol
      plan.effectiveMaxConnections plan.pendingLimit
    let driver : LeanIn.Task.Async (Except String PerfResult) := do
      let warmStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
      let warmEnd := warmStart + plan.warmupNanos
      if coldHandshake then
        let result ← runUnpinnedPhasesFrom plan warmEnd
          (fun _ => coldHandshakeOperation e config controls plan.port)
        pure (.ok result)
      else if freshH2Backpressure then
        let result ← runUnpinnedPhasesFrom plan warmEnd
          (fun _ => freshStandaloneBackpressureOperation e config controls plan.port)
        pure (.ok result)
      else
        match ← Standalone.new e config controls with
        | .error error =>
            pure (.error s!"Standalone.new failed: {reprStr error}")
        | .ok standalone => do
            let result ← runUnpinnedPhasesFrom plan warmEnd
              (standaloneOperation plan standalone)
            let closeDetail? ←
              match ← Standalone.close standalone with
              | .ok none => pure (none : Option String)
              | .ok (some error) => pure (some s!"standalone close note: {reprStr error}")
              | .error error => pure (some s!"standalone close failed: {reprStr error}")
            let result := match closeDetail? with
              | none => result
              | some detail =>
                  { result with stats := result.stats.record (.failed detail) false 0 }
            pure (.ok result)
    let (_, outcome) ← LeanIn.Runtime.runCarriers e 1 driver
    pure outcome
  else if plan.arm == "lean-originpool" then
    if freshH2Backpressure then
      let driver : LeanIn.Task.Async (Except String PerfResult) := do
        let warmStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let warmEnd := warmStart + plan.warmupNanos
        let op := freshOriginPoolBackpressureOperation e controls plan push
        let result ← runUnpinnedPhasesFrom plan warmEnd op
        pure (.ok result)
      let (_, outcome) ← LeanIn.Runtime.runCarriers e 1 driver
      pure outcome
    else
      let driver : LeanIn.Task.Async (Except String PerfResult) := do
        let pool ← LeanIn.Task.Async.ofIO
          (TransportLeanin.Client.OriginPool.new e controls)
        let config := makeClientConfig plan.protocol plan.effectiveMaxConnections
          plan.pendingLimit (some pool)
        let clientAOut ← LeanIn.Task.Async.ofIO
          (TransportLeanin.Client.Client.new e config controls)
        let clientBOut ← LeanIn.Task.Async.ofIO
          (TransportLeanin.Client.Client.new e config controls)
        match clientAOut, clientBOut with
        | .error error, _ =>
            let _ ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close pool)
            pure (.error s!"origin-pool Client.new A failed: {reprStr error}")
        | _, .error error =>
            let _ ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close pool)
            pure (.error s!"origin-pool Client.new B failed: {reprStr error}")
        | .ok clientA, .ok clientB => do
            let choose := fun seq => if seq % 2 == 0 then clientA else clientB
            let warmStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
            let warmEnd := warmStart + plan.warmupNanos
            let result ←
              if coldHandshake then do
                let config ← LeanIn.Task.Async.ofIO
                  (makeStandaloneConfig plan.port plan.protocol
                    plan.effectiveMaxConnections plan.pendingLimit)
                runUnpinnedPhasesFrom plan warmEnd
                  (fun _ => coldHandshakeOperation e config controls plan.port)
              else
                runUnpinnedPhasesFrom plan warmEnd (clientOperation plan choose)
            let mut result := result
            match ← runUnpinnedIO push (TransportLeanin.Client.Client.close clientA) with
            | none => pure ()
            | some error =>
                result := { result with
                  stats := result.stats.record
                    (.failed s!"origin-pool Client.close A: {reprStr error}") false 0 }
            match ← runUnpinnedIO push (TransportLeanin.Client.Client.close clientB) with
            | none => pure ()
            | some error =>
                result := { result with
                  stats := result.stats.record
                    (.failed s!"origin-pool Client.close B: {reprStr error}") false 0 }
            LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close pool)
            pure (.ok result)
      let (_, outcome) ← LeanIn.Runtime.runCarriers e 1 driver
      pure outcome
  else if coldHandshake then
    let config ← makeStandaloneConfig plan.port plan.protocol
      plan.effectiveMaxConnections plan.pendingLimit
    let driver : LeanIn.Task.Async (Except String PerfResult) := do
      let warmStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
      let warmEnd := warmStart + plan.warmupNanos
      let op := fun _ => coldHandshakeOperation e config controls plan.port
      runPinnedPhasesFrom plan e warmEnd op
    let (_, outcome) ← LeanIn.Runtime.runCarriers e plan.workers driver
    pure outcome
  else if freshH2Backpressure then
    let config := makeClientConfig plan.protocol plan.effectiveMaxConnections
      plan.pendingLimit none
    let driver : LeanIn.Task.Async (Except String PerfResult) := do
      let warmStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
      let warmEnd := warmStart + plan.warmupNanos
      let op := fun _ => freshClientBackpressureOperation e config controls plan.port push
      runPinnedPhasesFrom plan e warmEnd op
    let (_, outcome) ← LeanIn.Runtime.runCarriers e plan.workers driver
    pure outcome
  else
    let config := makeClientConfig plan.protocol plan.effectiveMaxConnections
      plan.pendingLimit none
    match ← TransportLeanin.Client.Client.new e config controls with
    | .error error => pure (.error s!"Client.new failed: {reprStr error}")
    | .ok client =>
        let driver : LeanIn.Task.Async (Except String PerfResult) := do
          let warmStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
          let warmEnd := warmStart + plan.warmupNanos
          let choose := fun _ => client
          let op := clientOperation plan choose
          match ← runPinnedPhasesFrom plan e warmEnd op with
          | .error detail => pure (.error detail)
          | .ok result => do
              let mut total := result
              match ← runUnpinnedIO push (TransportLeanin.Client.Client.close client) with
              | none => pure ()
              | some error =>
                  total := { total with
                    stats := total.stats.record
                      (.failed s!"Client.close: {reprStr error}") false 0 }
              pure (.ok total)
        let (_, outcome) ← LeanIn.Runtime.runCarriers e plan.workers driver
        pure outcome

/-! ## Entry point -/

def printRowAndWait (plan : Plan) (result : PerfResult) (driverStart : Nat) : IO UInt32 := do
  let rowEnd ← IO.monoNanosNow
  let row := formatRow plan result (rowEnd - driverStart)
  IO.println row
  (← IO.getStdout).flush
  for error in result.stats.errors do
    IO.eprintln s!"client-perf-leanin driver failure: {error}"
  let stdin ← IO.getStdin
  let _ ← stdin.readToEnd
  pure (if result.stats.failed > 0 then 1 else 0)

def runMain (args : List String) : IO UInt32 := do
  try
    let driverStart ← IO.monoNanosNow
    let options ← parseArgsAux args {}
    if options.help then
      IO.println usage
      pure 0
    else do
      let plan ← resolvePlan options
      match ← runLeanin plan with
      | .error detail =>
          IO.eprintln s!"client-perf-leanin driver: {detail}"
          pure 1
      | .ok result => printRowAndWait plan result driverStart
  catch error =>
    IO.eprintln s!"client-perf-leanin driver: {error}"
    pure 2

end ClientPerfLeanin

def main (args : List String) : IO UInt32 :=
  ClientPerfLeanin.runMain args

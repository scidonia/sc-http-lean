/-
  Loopback timing driver for the public `TransportLeanin.Client` surfaces in the client
  scaling harness.

  Actor: a caller running this driver against the `anchor-hyper` loopback peer at
  `127.0.0.1:<port>`.

  Boundary: public `TransportLeanin.Client.Client`/`Standalone`/`OriginPool` calls, public
  `Http.*` request/stream/body-source values, `/proc/self/stat` process CPU ticks, and the
  loopback wire traffic; no private client, pool or connection state is named.

  Arms:
    * `lean-client-n1|n2|n4|n8` constructs one public `Client` on a benchmark-owned executor
      with that many worker lanes. Offered concurrency is distributed across the lanes with
      `workerCountFor concurrency workers w` (floor/remainder): each pinned worker lane starts
      that many concurrent timed loops, so the total in-flight offered concurrency equals
      `--concurrency` and each worker lazily owns its `(worker, PoolKey)` backend.
    * `lean-standalone` constructs one public `Standalone` on worker lane 0 and drives all
      offered concurrency from that owner lane.
    * `lean-originpool` constructs one public `OriginPool` and two public `Client` handles
      sharing it on worker lane 0; both handles resolve to the shared `(worker, PoolKey)` entry.
    * `handshake` `cold` constructs a fresh `Standalone` per operation; `reuse` retains the
      arm's configured client/pool across requests.

  Workloads match `bench/anchor-hyper`: bodyless, small, upload, streaming, duplex (h2),
  subscription (h2) and handshake (cold/reuse). `upload` and `duplex` carry a `BodySource`
  wrapped by the driver so `openReader`/`next` call counts and durations are observable. Every
  response is validated for status 200, exact body bytes/chunks and Content-Length when present.
  Duplex on `lean-client-n4`/`n8` is refused because of the known HTTP/2 duplex
  receive-cancellation race (#211); stable duplex arms are `lean-standalone`,
  `lean-client-n1`, `lean-client-n2` and `lean-originpool`.

  Timing mode: runs fixed `--warmup-seconds` and `--measure-seconds` windows, prints the
  `cinv-client` row, then waits for stdin EOF. With `--metered` it constructs the executor
  with `LeanIn.Sched.Executor.newMetered`, reads public
  `LeanIn.Runtime.Carriers.metrics`/`loopObservations` after the run, and prints a separate
  diagnostic `cinv-meter` row immediately before the `cinv-client` row.

  CPU: process CPU is read from `/proc/self/stat` utime+stime ticks (CLK_TCK=100):
  `pre_window_cpu_s` at measured-window start, `window_cpu_s` over the measured window, and
  `total_cpu_s` at measured-window end. This excludes Lean elaboration from the measured
  window and separates startup/warmup CPU from in-window CPU.

  Stage keys are always present and are 0 where inapplicable. `h2_open_*` times public
  `openStream` calls (connection/stream head); `h2_pull_*` times the handle `next?`/tail work
  after open; `run_*` times buffered `run` calls (for HTTP/1.1 the body read is inside `run`
  and is not publicly separable); `source_*` reports the driver's `BodySource` wrapper counts
  and durations.

  Exit status is nonzero when any measured or warmup operation failed. Measured values are
  recorded, never asserted.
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

namespace ClientScalingLeanin

/-! ## Workload constants and deterministic bodies -/

def fixedBodySize : Nat := 200
def bodyPrefix : String := "sc-http-lean bench-serving fixed 200-byte response body "
def chunkSize : Nat := 512
def chunkCount : Nat := 8
def uploadSize : Nat := 4096
def uploadChunks : Nat := 8
def uploadChunkSize : Nat := uploadSize / uploadChunks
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
def streamingBody : ByteArray := chunkedBytes chunkCount chunkSize 0x41
def subscriptionBody : ByteArray := chunkedBytes chunkCount chunkSize 0x61
def duplexResponseBody : ByteArray := chunkedBytes chunkCount chunkSize 0x71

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

/-- The upload source: eight 512-byte pieces whose concatenation is the 4096-byte
byte-k%251 pattern the peer validates. -/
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

/-- The incremental duplex request body source: eight 512-byte pieces, piece `i` being 512
copies of `0x31 + i`, with total declared length 4096. -/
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

/-! ## Operation outcomes and per-worker statistics -/

inductive OpOutcome where
  | ok
  | busy
  | failed (detail : String)

structure OpSample where
  outcome : OpOutcome := .ok
  h2OpenNs : Option Nat := none
  h2PullNs : Option Nat := none
  runNs : Option Nat := none

structure WorkerStats where
  completed : Nat := 0
  failed : Nat := 0
  busy : Nat := 0
  samples : Array Nat := #[]
  h2OpenSamples : Array Nat := #[]
  h2PullSamples : Array Nat := #[]
  runSamples : Array Nat := #[]
  h2OpenTotalNs : Nat := 0
  h2PullTotalNs : Nat := 0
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
    h2OpenSamples := left.h2OpenSamples ++ right.h2OpenSamples
    h2PullSamples := left.h2PullSamples ++ right.h2PullSamples
    runSamples := left.runSamples ++ right.runSamples
    h2OpenTotalNs := left.h2OpenTotalNs + right.h2OpenTotalNs
    h2PullTotalNs := left.h2PullTotalNs + right.h2PullTotalNs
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
        let base :=
          match sample.h2OpenNs with
          | some ns => { base with
              h2OpenSamples := base.h2OpenSamples.push ns
              h2OpenTotalNs := base.h2OpenTotalNs + ns }
          | none => base
        let base :=
          match sample.h2PullNs with
          | some ns => { base with
              h2PullSamples := base.h2PullSamples.push ns
              h2PullTotalNs := base.h2PullTotalNs + ns }
          | none => base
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

def buildRequest (port : Nat) (workload : String)
    (sourceMutex : Std.Mutex SourceCounters) : IO Request := do
  let builder := Http.Client.RequestBuilder.new (loopbackUrl port)
  match workload with
  | "bodyless" | "small" | "streaming" | "subscription" | "handshake" =>
      pure builder.build
  | "upload" =>
      let source := instrumentSource sourceMutex uploadBodySource
      pure ((builder.withMethod .post).withBodySource source).build
  | "duplex" =>
      let source := instrumentSource sourceMutex duplexBodySource
      pure ((builder.withMethod .post).withBodySource source).build
  | other =>
      throw (IO.userError s!"unknown workload {reprStr other}")

/-! ## Stream validation with pull timing -/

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

partial def pullStreamEventsTimed (label : String) (kind : Http.Session.StreamKind)
    (expected : ByteArray) (strictChunks : Bool)
    (handle : StreamHandle) (cursor : StreamCursor) (pullNs : Nat) :
    LeanIn.Task.Async (Except OpOutcome (StreamCursor × Nat)) := do
  let started ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let nextOut ← StreamHandle.next? handle
  let ended ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let pullNs := pullNs + (ended - started)
  match nextOut with
  | .error failure => pure (.error (classifyStreamFailure label failure))
  | .ok none => pure (.ok (cursor, pullNs))
  | .ok (some event) =>
      match validateStreamEvent kind expected strictChunks cursor event with
      | .error detail => pure (.error (.failed s!"{label}: {detail}"))
      | .ok next =>
          pullStreamEventsTimed label kind expected strictChunks handle next pullNs

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def finishStreamTimed (label : String) (kind : Http.Session.StreamKind)
    (expected : ByteArray) (strictChunks complete : Bool) (handle : StreamHandle) :
    LeanIn.Task.Async (OpOutcome × Nat) := do
  match ← pullStreamEventsTimed label kind expected strictChunks handle {} 0 with
  | .error outcome => do
      let _ ← StreamHandle.cancel handle
      pure (outcome, 0)
  | .ok (cursor, pullNs) =>
      if !strictChunks then
        pure (.failed s!"{label}: strict stream completion required", pullNs)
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
            pure (.failed s!"{label}: {detail}", pullNs)
        | none => do
            let completeResult : OpOutcome × Nat ←
              if complete then do
                let s0 ← LeanIn.Task.Async.ofIO IO.monoNanosNow
                let out ← StreamHandle.complete handle
                let s1 ← LeanIn.Task.Async.ofIO IO.monoNanosNow
                let outcome : OpOutcome :=
                  match out with
                  | .ok () => .ok
                  | .error failure => classifyStreamFailure label failure
                pure (outcome, pullNs + (s1 - s0))
              else
                pure ((.ok : OpOutcome), pullNs)
            match completeResult.1 with
            | .ok => do
                let s0 ← LeanIn.Task.Async.ofIO IO.monoNanosNow
                let awaitOut ← StreamHandle.await handle
                let s1 ← LeanIn.Task.Async.ofIO IO.monoNanosNow
                let total := completeResult.2 + (s1 - s0)
                match awaitOut with
                | .error failure => pure (classifyStreamFailure label failure, total)
                | .ok response => pure (checkResponse label expected response, total)
            | other => pure (other, completeResult.2)

def runH2StreamTimed (label : String) (kind : Http.Session.StreamKind)
    (expected : ByteArray) (strictChunks : Bool)
    (openAction : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) StreamHandle))
    (complete : Bool) : LeanIn.Task.Async OpSample := do
  let openStarted ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let openOut ← openAction
  let openEnded ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  let openNs := openEnded - openStarted
  match openOut with
  | .error failure =>
      pure { outcome := classifyStreamFailure label failure, h2OpenNs := some openNs }
  | .ok handle => do
      let (outcome, pullNs) ← finishStreamTimed label kind expected strictChunks complete handle
      pure { outcome := outcome, h2OpenNs := some openNs, h2PullNs := some pullNs }

/-! ## Workload driver over public run/openStream surfaces -/

def runWorkload (port : Nat) (protocol : String) (workload : String)
    (sourceMutex : Std.Mutex SourceCounters)
    (runBuffered : Request → LeanIn.Task.Async
      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))
    (openStream : Request → Http.Session.StreamKind → LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) StreamHandle)) :
    LeanIn.Task.Async OpSample := do
  let runTimed : Request → ByteArray → String → LeanIn.Task.Async OpSample :=
    fun request expected label => do
      let started ← LeanIn.Task.Async.ofIO IO.monoNanosNow
      let result ← runBuffered request
      let ended ← LeanIn.Task.Async.ofIO IO.monoNanosNow
      let outcome :=
        match result with
        | .ok response => checkResponse label expected response
        | .error failure => classifyFailure label failure
      pure { outcome := outcome, runNs := some (ended - started) }
  match workload with
  | "bodyless" | "handshake" =>
      let request ← LeanIn.Task.Async.ofIO (buildRequest port workload sourceMutex)
      runTimed request ByteArray.empty workload
  | "small" | "upload" =>
      let request ← LeanIn.Task.Async.ofIO (buildRequest port workload sourceMutex)
      runTimed request fixedBody workload
  | "streaming" =>
      if protocol == "h1" then
        let request ← LeanIn.Task.Async.ofIO (buildRequest port workload sourceMutex)
        runTimed request streamingBody workload
      else do
        let request ← LeanIn.Task.Async.ofIO (buildRequest port workload sourceMutex)
        runH2StreamTimed workload .duplex streamingBody true
          (openStream request .duplex) false
  | "duplex" =>
      let request ← LeanIn.Task.Async.ofIO (buildRequest port workload sourceMutex)
      runH2StreamTimed workload .duplex duplexResponseBody true
        (openStream request .duplex) false
  | "subscription" =>
      let request ← LeanIn.Task.Async.ofIO (buildRequest port workload sourceMutex)
      runH2StreamTimed workload .subscription subscriptionBody true
        (openStream request .subscription) true
  | other =>
      pure { outcome := .failed s!"unknown workload {reprStr other}" }

/-- A fresh connection/session handshake operation on the calling owner lane. -/
def coldHandshakeOperation {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Standalone.Config) (controls : IO TransportLeanin.Controls)
    (port : Nat) (sourceMutex : Std.Mutex SourceCounters) :
    LeanIn.Task.Async OpSample := do
  let requestOut := LeanIn.Task.Async.ofIO (buildRequest port "handshake" sourceMutex)
  match ← Standalone.new e config controls with
  | .error error => pure { outcome := errorOutcome "handshake cold Standalone.new" error }
  | .ok standalone => do
      let request ← requestOut
      let started ← LeanIn.Task.Async.ofIO IO.monoNanosNow
      let runOut ← Standalone.run standalone request
      let ended ← LeanIn.Task.Async.ofIO IO.monoNanosNow
      let runOutcome :=
        match runOut with
        | .ok response => checkResponse "handshake cold" ByteArray.empty response
        | .error failure => classifyFailure "handshake cold" failure
      let closeDetail? ←
        match ← Standalone.close standalone with
        | .ok none => pure (none : Option String)
        | .ok (some error) => pure (some s!"standalone close note: {reprStr error}")
        | .error error => pure (some s!"standalone close failed: {reprStr error}")
      pure { outcome := mergeClose runOutcome closeDetail?, runNs := some (ended - started) }

/-! ## Options, plan and row -/

structure Options where
  mode : String := ""
  execution : String := "interpreted"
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
  requests : Nat := 0
  warmupRequests : Nat := 0
  metered : Bool := false
  help : Bool := false

structure Plan where
  mode : String := ""
  execution : String := "interpreted"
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
  requests : Nat := 0
  warmupRequests : Nat := 0
  metered : Bool := false

def usage : String :=
  "usage: client-scaling-leanin-driver.lean --mode <profile|timing> --execution <interpreted|native> --arm <lean-client-n1|lean-client-n2|lean-client-n4|lean-client-n8|lean-standalone|lean-originpool> --port <n> --protocol <h1|h2> --workload <bodyless|small|upload|streaming|duplex|subscription|handshake> [--workers <n>] [--max-connections <default|n>] [--m <n>] [--concurrency <n>] [--handshake <cold|reuse|none>] [--requests <n>] [--warmup-requests <n>] [--warmup-seconds <s>] [--measure-seconds <s>] [--clients <n>] [--pending-limit <n>] [--metered] [--help]"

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
  | "handshake" => pure ()
  | "backpressure" =>
      throw (IO.userError "--workload backpressure is not supported by the client scaling driver; use the focused client-performance harness")
  | other => throw (IO.userError s!"unknown workload {reprStr other}\n{usage}")

private def duplexStableArm (arm : String) : Bool :=
  arm == "lean-standalone" || arm == "lean-client-n1" ||
    arm == "lean-client-n2" || arm == "lean-originpool"

def resolvePlan (options : Options) : IO Plan := do
  if options.help then
    pure {}
  else do
    if options.mode != "profile" && options.mode != "timing" then
      throw (IO.userError s!"--mode expects profile or timing, got {reprStr options.mode}\n{usage}")
    if options.execution != "interpreted" && options.execution != "native" then
      throw (IO.userError s!"--execution expects interpreted or native, got {reprStr options.execution}\n{usage}")
    if options.arm.isEmpty then
      throw (IO.userError s!"--arm is required\n{usage}")
    let declared ← armWorkers options.arm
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
    if options.workload == "duplex" && !duplexStableArm options.arm then
      throw (IO.userError s!"--workload duplex on arm {options.arm} is excluded by the known HTTP/2 duplex receive-cancellation race (#211); use lean-standalone, lean-client-n1, lean-client-n2 or lean-originpool")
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
    if options.mode == "profile" then
      if options.requests == 0 then
        throw (IO.userError "--requests must be positive in profile mode")
    else if options.measureMillis == 0 then
      throw (IO.userError "--measure-seconds must be positive in timing mode")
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
      mode := options.mode
      execution := options.execution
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
      measureNanos := measureNanos
      requests := options.requests
      warmupRequests := options.warmupRequests
      metered := options.metered }

/-! ## Mode phases and result -/

structure ModeOutcome where
  stats : WorkerStats := {}
  warmupNanos : Nat := 0
  measureNanos : Nat := 0
  wallNanos : Nat := 0
  preCpuTicks : Nat := 0
  windowCpuTicks : Nat := 0
  totalCpuTicks : Nat := 0

structure MeterReading where
  ready : Nat := 0
  parked : Nat := 0
  carriers : Nat := 0
  fired : Nat := 0
  busyNanos : Nat := 0
  pollCount : Nat := 0

structure InvResult where
  stats : WorkerStats := {}
  warmupNanos : Nat := 0
  measureNanos : Nat := 0
  wallNanos : Nat := 0
  preCpuTicks : Nat := 0
  windowCpuTicks : Nat := 0
  totalCpuTicks : Nat := 0
  source : SourceCounters := {}
  meter? : Option MeterReading := none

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

partial def exactLoop (op : Nat → LeanIn.Task.Async OpSample) (target : Nat)
    (counting : Bool) (seq : Nat) (stats : WorkerStats) :
    LeanIn.Task.Async WorkerStats := do
  if seq >= target then
    pure stats
  else do
    let started ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    let sample ← op seq
    let ended ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    exactLoop op target counting (seq + 1)
      (stats.record sample counting (ended - started))

partial def timedLoop (op : Nat → LeanIn.Task.Async OpSample) (endNanos : Nat)
    (counting : Bool) (seq : Nat) (stats : WorkerStats) :
    LeanIn.Task.Async WorkerStats := do
  let now ← LeanIn.Task.Async.ofIO IO.monoNanosNow
  if now >= endNanos then
    pure stats
  else do
    let started ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    let sample ← op seq
    let ended ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    timedLoop op endNanos counting (seq + 1)
      (stats.record sample counting (ended - started))

def workerCountFor (total workers w : Nat) : Nat :=
  Id.run do
    let base := total / workers
    let rem := total % workers
    return base + (if w < rem then 1 else 0)

def runExactTasks (op : Nat → LeanIn.Task.Async OpSample) (taskCount total : Nat)
    (counting : Bool) : LeanIn.Task.Async WorkerStats := do
  if total == 0 then
    pure {}
  else do
    let mut tasks : Array (LeanIn.Task.Task WorkerStats) := #[]
    for t in [0:taskCount] do
      let quota := workerCountFor total taskCount t
      if quota > 0 then do
        let task ← LeanIn.Task.Async.spawn
          (exactLoop op quota counting 0 {})
        tasks := tasks.push task
    let mut totalStats : WorkerStats := {}
    for task in tasks do
      let stats ← LeanIn.Task.Async.await task
      totalStats := totalStats.merge stats
    pure totalStats

def runTimedTasks (op : Nat → LeanIn.Task.Async OpSample) (taskCount : Nat)
    (endNanos : Nat) (counting : Bool) : LeanIn.Task.Async WorkerStats := do
  let mut tasks : Array (LeanIn.Task.Task WorkerStats) := #[]
  for _ in [0:taskCount] do
    let task ← LeanIn.Task.Async.spawn
      (timedLoop op endNanos counting 0 {})
    tasks := tasks.push task
  let mut totalStats : WorkerStats := {}
  for task in tasks do
    let stats ← LeanIn.Task.Async.await task
    totalStats := totalStats.merge stats
  pure totalStats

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

/-- Run `count` concurrent timed loops on the calling pinned worker lane and merge their
statistics. Spawned tasks inherit the lane context of the pinned body, so every loop's
public operations are owned by that worker lane. Each loop receives a distinct `seq` seed. -/
def runTimedLoopsOnLane (op : Nat → LeanIn.Task.Async OpSample) (endNanos : Nat)
    (counting : Bool) (laneIdx count : Nat) : LeanIn.Task.Async WorkerStats := do
  let mut tasks : Array (LeanIn.Task.Task WorkerStats) := #[]
  for j in [0:count] do
    let task ← LeanIn.Task.Async.spawn
      (timedLoop op endNanos counting (laneIdx * 1000000 + j) {})
    tasks := tasks.push task
  let mut totalStats : WorkerStats := {}
  for task in tasks do
    let stats ← LeanIn.Task.Async.await task
    totalStats := totalStats.merge stats
  pure totalStats

/-- Run one pinned worker program per lane with an exact per-worker request quota. -/
def runPinnedExact {cap : Nat} (plan : Plan) (e : LeanIn.Runtime.Executor cap)
    (op : Nat → LeanIn.Task.Async OpSample) (total : Nat) (counting : Bool) :
    LeanIn.Task.Async (Except String WorkerStats) := do
  if total == 0 then
    pure (.ok {})
  else do
    let mut entries : Array (LeanIn.Runtime.PinnedEntry WorkerStats) := #[]
    for w in [0:plan.workers] do
      let quota := workerCountFor total plan.workers w
      if quota > 0 then do
        let body := pinnedAsync (exactLoop op quota counting 0 {})
        match ← LeanIn.Runtime.Pinned.startOn e w body with
        | .error refusal =>
            return .error s!"Pinned.startOn worker {w} refused: {reprStr refusal}"
        | .ok entry => entries := entries.push entry
    let mut totalStats : WorkerStats := {}
    for entry in entries do
      match ← LeanIn.Runtime.PinnedEntry.await entry with
      | .completed stats => totalStats := totalStats.merge stats
      | .failed cause => return .error s!"worker entry failed: {cause}"
      | .cancelled cause => return .error s!"worker entry cancelled: {cause}"
      | .laneStopped => return .error "worker entry settled laneStopped"
    pure (.ok totalStats)

/-- Run one pinned worker program per lane carrying that lane's share of the offered
concurrency (`workerCountFor plan.concurrency plan.workers w` concurrent timed loops).
Lanes with a zero share are skipped; the total in-flight loops equal `plan.concurrency`. -/
def runPinnedTimed {cap : Nat} (plan : Plan) (e : LeanIn.Runtime.Executor cap)
    (op : Nat → LeanIn.Task.Async OpSample) (endNanos : Nat) (counting : Bool) :
    LeanIn.Task.Async (Except String WorkerStats) := do
  let mut entries : Array (LeanIn.Runtime.PinnedEntry WorkerStats) := #[]
  for w in [0:plan.workers] do
    let count := workerCountFor plan.concurrency plan.workers w
    if count > 0 then do
      let body := pinnedAsync (runTimedLoopsOnLane op endNanos counting w count)
      match ← LeanIn.Runtime.Pinned.startOn e w body with
      | .error refusal =>
          return .error s!"Pinned.startOn worker {w} refused: {reprStr refusal}"
      | .ok entry => entries := entries.push entry
  let mut totalStats : WorkerStats := {}
  for entry in entries do
    match ← LeanIn.Runtime.PinnedEntry.await entry with
    | .completed stats => totalStats := totalStats.merge stats
    | .failed cause => return .error s!"worker entry failed: {cause}"
    | .cancelled cause => return .error s!"worker entry cancelled: {cause}"
    | .laneStopped => return .error "worker entry settled laneStopped"
  pure (.ok totalStats)

def exactRunner (plan : Plan)
    (op : Nat → LeanIn.Task.Async OpSample) (count : Nat) (counting : Bool) :
    LeanIn.Task.Async (Except String WorkerStats) := do
  let used := if plan.concurrency == 0 then 1 else plan.concurrency
  let stats ← runExactTasks op used count counting
  pure (.ok stats)

def timedRunner (plan : Plan)
    (op : Nat → LeanIn.Task.Async OpSample) (endNanos : Nat) (counting : Bool) :
    LeanIn.Task.Async (Except String WorkerStats) := do
  let used := if plan.concurrency == 0 then 1 else plan.concurrency
  let stats ← runTimedTasks op used endNanos counting
  pure (.ok stats)

def executeMode (plan : Plan) (sourceMutex : Std.Mutex SourceCounters)
    (op : Nat → LeanIn.Task.Async OpSample)
    (runExact : (Nat → LeanIn.Task.Async OpSample) → Nat → Bool →
      LeanIn.Task.Async (Except String WorkerStats))
    (runTimed : (Nat → LeanIn.Task.Async OpSample) → Nat → Bool →
      LeanIn.Task.Async (Except String WorkerStats)) :
    LeanIn.Task.Async (Except String ModeOutcome) := do
  if plan.mode == "profile" then do
    let warmStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    let warmOut ← runExact op plan.warmupRequests false
    let warmEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    match warmOut with
    | .error detail => pure (.error detail)
    | .ok warmStats =>
        if warmStats.failed > 0 then
          match warmStats.errors[0]? with
          | some detail => pure (.error s!"warmup failure: {detail}")
          | none => pure (.error "warmup failure")
        else do
          LeanIn.Task.Async.ofIO do
            IO.println "READY"
            (← IO.getStdout).flush
          LeanIn.Task.Async.ofIO (waitForLine "GO")
          LeanIn.Task.Async.ofIO (SourceCounters.reset sourceMutex)
          let preTicks ← LeanIn.Task.Async.ofIO readSelfCpuTicks
          let measureStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
          let measuredOut ← runExact op plan.requests true
          let measureEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
          let endTicks ← LeanIn.Task.Async.ofIO readSelfCpuTicks
          match measuredOut with
          | .error detail => pure (.error detail)
          | .ok stats => do
              LeanIn.Task.Async.ofIO do
                IO.println s!"DONE requests={stats.attempted} completed={stats.completed} failed={stats.failed} busy={stats.busy}"
                (← IO.getStdout).flush
              LeanIn.Task.Async.ofIO waitForStdinEof
              let windowTicks := if endTicks >= preTicks then endTicks - preTicks else 0
              pure (.ok {
                stats := stats
                warmupNanos := warmEnd - warmStart
                measureNanos := measureEnd - measureStart
                wallNanos := measureEnd - measureStart
                preCpuTicks := preTicks
                windowCpuTicks := windowTicks
                totalCpuTicks := endTicks })
  else do
    let warmStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
    let warmEndNanos := warmStart + plan.warmupNanos
    let warmOut ← runTimed op warmEndNanos false
    match warmOut with
    | .error detail => pure (.error detail)
    | .ok warmStats => do
        LeanIn.Task.Async.ofIO (SourceCounters.reset sourceMutex)
        let preTicks ← LeanIn.Task.Async.ofIO readSelfCpuTicks
        let measureStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let measureEndNanos := measureStart + plan.measureNanos
        let measuredOut ← runTimed op measureEndNanos true
        let measureEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let endTicks ← LeanIn.Task.Async.ofIO readSelfCpuTicks
        match measuredOut with
        | .error detail => pure (.error detail)
        | .ok measureStats =>
            let combinedFailed := warmStats.failed + measureStats.failed
            let combinedBusy := warmStats.busy + measureStats.busy
            let combinedErrors := appendErrors warmStats.errors measureStats.errors
            let stats := { measureStats with
              failed := combinedFailed
              busy := combinedBusy
              errors := combinedErrors }
            let windowTicks := if endTicks >= preTicks then endTicks - preTicks else 0
            pure (.ok {
              stats := stats
              warmupNanos := plan.warmupMillis * 1000000
              measureNanos := plan.measureMillis * 1000000
              wallNanos := measureEnd - measureStart
              preCpuTicks := preTicks
              windowCpuTicks := windowTicks
              totalCpuTicks := endTicks })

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

def clientOperation (plan : Plan) (sourceMutex : Std.Mutex SourceCounters)
    (choose : Nat → Client) (seq : Nat) :
    LeanIn.Task.Async OpSample := do
  let client := choose seq
  let runBuffered := fun request => TransportLeanin.Client.Client.run client request
  let openStream := fun request kind =>
    TransportLeanin.Client.Client.openStream client request kind
  runWorkload plan.port plan.protocol plan.workload sourceMutex runBuffered openStream

def standaloneOperation (plan : Plan) (sourceMutex : Std.Mutex SourceCounters)
    (standalone : Standalone) (seq : Nat) :
    LeanIn.Task.Async OpSample := do
  let _ := seq
  let runBuffered := fun request => TransportLeanin.Client.Standalone.run standalone request
  let openStream := fun request kind =>
    TransportLeanin.Client.Standalone.openStream standalone request kind
  runWorkload plan.port plan.protocol plan.workload sourceMutex runBuffered openStream

def closeStandaloneOutcome (standalone : Standalone) (primary : OpOutcome) :
    LeanIn.Task.Async OpOutcome := do
  match ← Standalone.close standalone with
  | .ok none => pure primary
  | .ok (some error) => pure (mergeClose primary (some s!"standalone close note: {reprStr error}"))
  | .error error => pure (mergeClose primary (some s!"standalone close failed: {reprStr error}"))

def closeClientOutcome (push : LeanIn.Task.Item → BaseIO Unit)
    (client : Client) (primary : OpOutcome) : LeanIn.Task.Async OpOutcome := do
  match ← runUnpinnedIO push (TransportLeanin.Client.Client.close client) with
  | none => pure primary
  | some error => pure (mergeClose primary (some s!"client close failed: {reprStr error}"))

def runLeanin {cap : Nat} (plan : Plan) (e : LeanIn.Runtime.Executor cap)
    (sourceMutex : Std.Mutex SourceCounters) (controls : IO TransportLeanin.Controls)
    (push : LeanIn.Task.Item → BaseIO Unit) :
    LeanIn.Task.Async (Except String ModeOutcome) := do
  let coldHandshake := plan.workload == "handshake" && plan.handshake == "cold"
  if plan.arm == "lean-standalone" then do
    let config ← LeanIn.Task.Async.ofIO
      (makeStandaloneConfig plan.port plan.protocol
        plan.effectiveMaxConnections plan.pendingLimit)
    if coldHandshake then
      let op := fun (seq : Nat) => do
        let _ := seq
        coldHandshakeOperation e config controls plan.port sourceMutex
      executeMode plan sourceMutex op (exactRunner plan) (timedRunner plan)
    else do
      match ← Standalone.new e config controls with
      | .error error => pure (.error s!"Standalone.new failed: {reprStr error}")
      | .ok standalone => do
          let op := standaloneOperation plan sourceMutex standalone
          let outcome ← executeMode plan sourceMutex op (exactRunner plan) (timedRunner plan)
          match outcome with
          | .error detail => do
              let _ ← Standalone.close standalone
              pure (.error detail)
          | .ok result => do
              match ← closeStandaloneOutcome standalone .ok with
              | .failed detail => do
                  let mut stats := result.stats
                  stats := stats.record { outcome := .failed detail } false 0
                  pure (.ok { result with stats := stats })
              | _ => pure (.ok result)
  else if plan.arm == "lean-originpool" then do
    let pool ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.new e controls)
    let config := makeClientConfig plan.protocol plan.effectiveMaxConnections
      plan.pendingLimit (some pool)
    let clientAOut ← LeanIn.Task.Async.ofIO
      (TransportLeanin.Client.Client.new e config controls)
    let clientBOut ← LeanIn.Task.Async.ofIO
      (TransportLeanin.Client.Client.new e config controls)
    match clientAOut, clientBOut with
    | .error error, _ => do
        let _ ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close pool)
        pure (.error s!"origin-pool Client.new A failed: {reprStr error}")
    | _, .error error => do
        let _ ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close pool)
        pure (.error s!"origin-pool Client.new B failed: {reprStr error}")
    | .ok clientA, .ok clientB => do
        let op :=
          if coldHandshake then
            fun (seq : Nat) => do
              let _ := seq
              let config ← LeanIn.Task.Async.ofIO
                (makeStandaloneConfig plan.port plan.protocol
                  plan.effectiveMaxConnections plan.pendingLimit)
              coldHandshakeOperation e config controls plan.port sourceMutex
          else
            let choose := fun seq => if seq % 2 == 0 then clientA else clientB
            clientOperation plan sourceMutex choose
        let outcome ← executeMode plan sourceMutex op (exactRunner plan) (timedRunner plan)
        let mut closeFailure? : Option String := none
        match ← runUnpinnedIO push (TransportLeanin.Client.Client.close clientA) with
        | none => pure ()
        | some error => closeFailure? := some s!"origin-pool Client.close A: {reprStr error}"
        match ← runUnpinnedIO push (TransportLeanin.Client.Client.close clientB) with
        | none => pure ()
        | some error =>
            if closeFailure?.isNone then
              closeFailure? := some s!"origin-pool Client.close B: {reprStr error}"
        LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close pool)
        match outcome with
        | .error detail => pure (.error detail)
        | .ok result =>
            match closeFailure? with
            | none => pure (.ok result)
            | some detail =>
                let mut stats := result.stats
                stats := stats.record { outcome := .failed detail } false 0
                pure (.ok { result with stats := stats })
  else if coldHandshake then do
    let config ← LeanIn.Task.Async.ofIO
      (makeStandaloneConfig plan.port plan.protocol
        plan.effectiveMaxConnections plan.pendingLimit)
    let op := fun (seq : Nat) => do
      let _ := seq
      coldHandshakeOperation e config controls plan.port sourceMutex
    let runExact : (Nat → LeanIn.Task.Async OpSample) → Nat → Bool →
        LeanIn.Task.Async (Except String WorkerStats) :=
      fun op count counting => runPinnedExact plan e op count counting
    let runTimed : (Nat → LeanIn.Task.Async OpSample) → Nat → Bool →
        LeanIn.Task.Async (Except String WorkerStats) :=
      fun op endNanos counting => runPinnedTimed plan e op endNanos counting
    executeMode plan sourceMutex op runExact runTimed
  else do
    let config := makeClientConfig plan.protocol plan.effectiveMaxConnections
      plan.pendingLimit none
    match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e config controls) with
    | .error error => pure (.error s!"Client.new failed: {reprStr error}")
    | .ok client => do
        let op := clientOperation plan sourceMutex (fun _ => client)
        let runExact : (Nat → LeanIn.Task.Async OpSample) → Nat → Bool →
            LeanIn.Task.Async (Except String WorkerStats) :=
          fun op count counting => runPinnedExact plan e op count counting
        let runTimed : (Nat → LeanIn.Task.Async OpSample) → Nat → Bool →
            LeanIn.Task.Async (Except String WorkerStats) :=
          fun op endNanos counting => runPinnedTimed plan e op endNanos counting
        let outcome ← executeMode plan sourceMutex op runExact runTimed
        match outcome with
        | .error detail => do
            let _ ← runUnpinnedIO push (TransportLeanin.Client.Client.close client)
            pure (.error detail)
        | .ok result => do
            match ← closeClientOutcome push client .ok with
            | .failed detail => do
                let mut stats := result.stats
                stats := stats.record { outcome := .failed detail } false 0
                pure (.ok { result with stats := stats })
            | _ => pure (.ok result)

def readMeter {cap : Nat} (plan : Plan) (carriers : LeanIn.Runtime.Carriers cap) :
    IO (Option MeterReading) := do
  if !plan.metered then
    pure none
  else do
    let metrics ← LeanIn.Runtime.Carriers.metrics carriers
    let observations ← LeanIn.Runtime.Carriers.loopObservations carriers
    let pollCount := observations.foldl (fun acc obs => acc + obs.pollCount) 0
    match metrics.carriers with
    | none =>
        pure (some {
          ready := metrics.ready
          parked := metrics.parked
          carriers := 0
          fired := 0
          busyNanos := 0
          pollCount := pollCount })
    | some counters =>
        let fired := counters.foldl (fun acc c => acc + c.fired) 0
        let busyNanos := counters.foldl (fun acc c => acc + c.busyNanos) 0
        pure (some {
          ready := metrics.ready
          parked := metrics.parked
          carriers := counters.length
          fired := fired
          busyNanos := busyNanos
          pollCount := pollCount })

def runScalingDriver (plan : Plan) (sourceMutex : Std.Mutex SourceCounters) :
    IO (Except String InvResult) := do
  let e ←
    if plan.metered then
      LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 plan.workers
    else
      LeanIn.Sched.Executor.new LeanIn.Task.Item 256 plan.workers
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock ← pure (LeanIn.Runtime.Clock.live hooks)
  let controls : IO TransportLeanin.Controls :=
    TransportLeanin.Controls.withoutStop hooks clock
  let push := LeanIn.Runtime.sharedPush e
  let driver := runLeanin plan e sourceMutex controls push
  let (carriers, outcome) ← LeanIn.Runtime.runCarriers e plan.workers driver
  match outcome with
  | .error detail => pure (.error detail)
  | .ok result => do
      let meter? ← readMeter plan carriers
      let source ← sourceMutex.atomically do pure (← get)
      pure (.ok {
        stats := result.stats
        warmupNanos := result.warmupNanos
        measureNanos := result.measureNanos
        wallNanos := result.wallNanos
        preCpuTicks := result.preCpuTicks
        windowCpuTicks := result.windowCpuTicks
        totalCpuTicks := result.totalCpuTicks
        source := source
        meter? := meter? })

/-! ## Row formatting and entry point -/

def formatMeterRow (plan : Plan) (meter : MeterReading) : String :=
  s!"cinv-meter client=leanin mode={plan.mode} protocol={plan.protocol} workload={plan.workload} arm={plan.arm} workers={plan.workers} ready={meter.ready} parked={meter.parked} carriers={meter.carriers} fired={meter.fired} busy_ns={meter.busyNanos} busy_s={formatNanosSeconds3 meter.busyNanos} poll_count={meter.pollCount}"

def formatRow (plan : Plan) (result : InvResult) : String :=
  Id.run do
    let stats := result.stats
    let sorted := stats.samples.qsort (fun a b => a < b)
    let p50 := percentile sorted 50
    let p99 := percentile sorted 99
    let sortedOpen := stats.h2OpenSamples.qsort (fun a b => a < b)
    let openP50 := percentile sortedOpen 50
    let sortedPull := stats.h2PullSamples.qsort (fun a b => a < b)
    let pullP50 := percentile sortedPull 50
    let sortedRun := stats.runSamples.qsort (fun a b => a < b)
    let runP50 := percentile sortedRun 50
    let reqS := formatRate3 stats.completed result.measureNanos
    let wallS := formatNanosSeconds3 result.wallNanos
    let warmS := formatNanosSeconds3 result.warmupNanos
    let measS := formatNanosSeconds3 result.measureNanos
    let windowCpu := formatCpuTicks result.windowCpuTicks
    let preCpu := formatCpuTicks result.preCpuTicks
    let totalCpu := formatCpuTicks result.totalCpuTicks
    return s!"cinv-client client=leanin mode={plan.mode} execution={plan.execution} protocol={plan.protocol} workload={plan.workload} arm={plan.arm} runtime=leanin workers={plan.workers} declared_workers={plan.declaredWorkers} connections={plan.connections} max_connections={plan.maxConnectionsLabel} m={plan.m} concurrency={plan.concurrency} pending_limit={plan.pendingLimit} handshake={plan.handshake} warmup_s={warmS} measure_s={measS} requests={stats.attempted} wall_s={wallS} completed={stats.completed} failed={stats.failed} busy={stats.busy} req_s={reqS} p50_ns={p50} p99_ns={p99} window_cpu_s={windowCpu} pre_window_cpu_s={preCpu} total_cpu_s={totalCpu} h2_open_p50_ns={openP50} h2_open_total_ns={stats.h2OpenTotalNs} h2_pull_p50_ns={pullP50} h2_pull_total_ns={stats.h2PullTotalNs} run_p50_ns={runP50} run_total_ns={stats.runTotalNs} source_open_calls={result.source.openCalls} source_next_calls={result.source.nextCalls} source_open_ns={result.source.openNs} source_next_ns={result.source.nextNs}"

def runMain (args : List String) : IO UInt32 := do
  try
    let options ← parseArgsAux args {}
    if options.help then
      IO.println usage
      pure 0
    else do
      let plan ← resolvePlan options
      let sourceMutex ← Std.Mutex.new ({} : SourceCounters)
      match ← runScalingDriver plan sourceMutex with
      | .error detail =>
          IO.eprintln s!"client-scaling-leanin driver: {detail}"
          pure 1
      | .ok result => do
          match result.meter? with
          | some meter => IO.println (formatMeterRow plan meter)
          | none => pure ()
          let row := formatRow plan result
          IO.println row
          (← IO.getStdout).flush
          for error in result.stats.errors do
            IO.eprintln s!"client-scaling-leanin driver failure: {error}"
          if plan.mode == "timing" then
            waitForStdinEof
          pure (if result.stats.failed > 0 then 1 else 0)
  catch error =>
    IO.eprintln s!"client-scaling-leanin driver: {error}"
    pure 2

end ClientScalingLeanin

def main (args : List String) : IO UInt32 :=
  ClientScalingLeanin.runMain args

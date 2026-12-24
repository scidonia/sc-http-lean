/-
  Loopback large-body benchmark driver for the public `TransportLeanin.Client` HTTP/1.1
  `.streaming` mode: default body-retaining (`options := {}`) versus opt-in non-retaining
  (`options := { retainBody := false }`).

  Actor: Lean caller tasks on a benchmark-owned `LeanIn.Runtime.Executor` driving the public
  `Standalone`, `Client` and `OriginPool` `openStream` entries against `large-body-peer` on
  `127.0.0.1:<port>` for one measured pass. Routes: `standalone` (one worker, one stream),
  `client-n2` (two-worker `Client`, one stream pinned per worker, one connection per worker)
  and `originpool` (one worker, one `OriginPool` shared by two `Client`s, one stream per client
  run sequentially on that shared worker entry).

  Boundary: public `TransportLeanin.Client` calls, `StreamHandle` outcomes, the loopback wire
  traffic and process observations from `/proc/self/stat` (CPU ticks) and `/proc/self/status`
  (`VmRSS`, `VmHWM`). No client, pool or connection private state is named.

  Validation: the driver performs structural checks without a per-byte interpreted scan (the
  behavior contract pins byte-exact delivery): response head status 200, version major 1 and
  exact headers; non-empty `.data` pieces in wire order whose sizes sum to the requested body
  size and whose first, middle and last bytes match the deterministic chunk pattern at their
  offsets; exact trailer fields (body bytes, protocol chunk count and the additive checksum
  computed from the chunk formula); `.end`, a following `.ok none`; and the terminal `await`:
  retaining mode requires the full-size repeated-pattern body (with per-chunk endpoint samples),
  non-retaining mode requires an empty body with the same metadata and trailers. Decoder
  coalescing may deliver `.data` pieces spanning several protocol chunks, so piece boundaries
  are not asserted to equal the peer's chunk size; the trailer chunk count, checksum and total
  body size pin those. Any mismatch is reported on stderr and recorded in `failed`; the driver
  exits nonzero.

  Output: exactly one keyed `clarge` row on stdout (real observed values; no measured value is
  asserted). RSS and CPU are process-level; execution is the interpreted Lean driver, so copy
  behavior is observed only through the RSS delta and CPU-per-MiB trend alongside the behavior
  contract's no-append assertion.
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

namespace ClientLargeBody

abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error

/-! ## Options and target construction -/

structure Options where
  port : Nat := 0
  mode : String := ""
  route : String := ""
  bodyBytes : Nat := 0
  chunkBytes : Nat := 0
  clkTck : Nat := 100
  help : Bool := false

structure Target where
  perStreamBytes : Nat
  chunkBytes : Nat
  chunks : Nat
  expectedChunk : ByteArray
  expectedChecksum : UInt64
  headers : List (String × String)
  trailers : List (String × String)

structure RunResult where
  mode : String := ""
  route : String := ""
  perStreamBytes : Nat := 0
  chunkBytes : Nat := 0
  chunksPerStream : Nat := 0
  streams : Nat := 0
  completed : Nat := 0
  failed : Nat := 0
  wallNanos : Nat := 0
  cpuTicks : Nat := 0
  rssBeforeKib : Nat := 0
  rssAfterKib : Nat := 0
  rssPeakKib : Nat := 0
  errors : Array String := #[]

def baseResult (opts : Options) (streams : Nat) : RunResult :=
  { mode := opts.mode
    route := opts.route
    perStreamBytes := opts.bodyBytes
    chunkBytes := opts.chunkBytes
    chunksPerStream := opts.bodyBytes / opts.chunkBytes
    streams := streams }

def streamOptions (mode : String) : Http.Session.StreamOptions :=
  if mode == "no-retain" then { retainBody := false } else {}

def getRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

/-! ## Padding and numeric formatting -/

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

/-! ## Process observations -/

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

/-! ## Validation helpers -/

def headerPairs (headers : Array Header) : List (String × String) :=
  headers.toList.map fun header => (header.name, header.value)

/-- Deterministic body byte at position `p` within each repeated chunk. -/
def patternByte (p : Nat) : UInt8 :=
  UInt8.ofNat ((p * 7 + 3) % 251)

/-- Additive checksum of one repeated chunk, computed once from the chunk formula. -/
def chunkChecksum (chunkBytes : Nat) : UInt64 :=
  Id.run do
    let mut sum : UInt64 := 0
    for i in [0:chunkBytes] do
      sum := sum + UInt64.ofNat (patternByte i).toNat
    return sum

/-- O(1) endpoint samples of one delivered data piece against the repeated-chunk pattern at its
body offset. -/
def sampleMatches (bytes expected : ByteArray) (offset : Nat) : Bool :=
  if bytes.isEmpty || expected.isEmpty then
    false
  else
    let n := expected.size
    let lastPos := bytes.size - 1
    let midPos := bytes.size / 2
    bytes[0]! == expected[offset % n]!
      && bytes[lastPos]! == expected[(offset + lastPos) % n]!
      && bytes[midPos]! == expected[(offset + midPos) % n]!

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

def checkHead (label : String) (target : Target) (response : Http.StreamResponse) : Option String :=
  if response.status.code != 200 then
    some s!"{label}: head status {response.status.code}, expected 200"
  else if response.version.major != 1 then
    some s!"{label}: head version major {response.version.major}, expected 1"
  else if headerPairs response.headers != target.headers then
    some s!"{label}: head headers {reprStr (headerPairs response.headers)}, expected {reprStr target.headers}"
  else
    none

def checkTerminal (opts : Options) (target : Target) (label : String)
    (response : Response) : Option String :=
  if response.status.code != 200 then
    some s!"{label}: await status {response.status.code}, expected 200"
  else if response.version.major != 1 then
    some s!"{label}: await version major {response.version.major}, expected 1"
  else if headerPairs response.headers != target.headers then
    some s!"{label}: await headers {reprStr (headerPairs response.headers)}, expected {reprStr target.headers}"
  else if headerPairs response.trailers != target.trailers then
    some s!"{label}: await trailers {reprStr (headerPairs response.trailers)}, expected {reprStr target.trailers}"
  else if opts.mode == "no-retain" then
    if response.body.size != 0 then
      some s!"{label}: non-retaining await body has {response.body.size} bytes, expected 0"
    else
      none
  else
    if response.body.size != target.perStreamBytes then
      some s!"{label}: retaining await body has {response.body.size} bytes, expected {target.perStreamBytes}"
    else if !sampleMatches response.body target.expectedChunk 0 then
      some s!"{label}: retaining await body endpoint bytes do not match the expected pattern"
    else
      Id.run do
        let data := response.body.data
        let n := target.expectedChunk.size
        let mut ok := true
        for c in [0:target.chunks] do
          if data[c * n]! != target.expectedChunk[0]!
              || data[c * n + n - 1]! != target.expectedChunk[n - 1]! then
            ok := false
        return if ok then none
          else some s!"{label}: retaining await body chunk-boundary bytes do not match the expected pattern"

/-- Consumes body events until the trailer block. Every piece is non-empty and stays within the
expected body size; its first, middle and last bytes are sampled against the repeated-chunk
pattern in wire order. Decoder coalescing may split the body into data pieces of any size, so
piece boundaries are not assumed to equal the peer's protocol chunk boundaries; the trailer
chunk count, checksum and total body size pin those boundaries instead. -/
partial def consumeUntilTrailers (label : String) (handle : StreamHandle) (expected : ByteArray)
    (bodyBytes : Nat) (offset : Nat) :
    LeanIn.Task.Async (Except String (Array Header)) := do
  match ← StreamHandle.next? handle with
  | .error failure =>
      pure (.error s!"{label}: body: next? failed at offset {offset}: {reprStr failure}")
  | .ok none =>
      pure (.error s!"{label}: body: stream ended at offset {offset} before trailers")
  | .ok (some (.data bytes)) =>
      if bytes.isEmpty then
        pure (.error s!"{label}: body: empty data piece at offset {offset}")
      else if offset + bytes.size > bodyBytes then
        pure (.error s!"{label}: body: data past expected {bodyBytes} bytes at offset {offset} ({bytes.size} bytes)")
      else if !sampleMatches bytes expected offset then
        pure (.error s!"{label}: body: piece endpoints at offset {offset} ({bytes.size} bytes) do not match the expected pattern")
      else
        consumeUntilTrailers label handle expected bodyBytes (offset + bytes.size)
  | .ok (some (.trailers fields)) =>
      if offset != bodyBytes then
        pure (.error s!"{label}: body: trailers after {offset} bytes, expected {bodyBytes}")
      else
        pure (.ok fields)
  | .ok (some event) =>
      pure (.error s!"{label}: body: expected .data or .trailers at offset {offset}, got {describeEvent event}")

def consumeHandle (opts : Options) (target : Target) (label : String) (handle : StreamHandle) :
    LeanIn.Task.Async (Except String Unit) := do
  match ← StreamHandle.next? handle with
  | .error failure =>
      pure (.error s!"{label}: head: next? failed: {reprStr failure}")
  | .ok none =>
      pure (.error s!"{label}: head: stream ended with no events")
  | .ok (some (.head response)) =>
      match checkHead label target response with
      | some detail => pure (.error detail)
      | none =>
          match ← consumeUntilTrailers label handle target.expectedChunk
              target.perStreamBytes 0 with
          | .error detail => pure (.error detail)
          | .ok fields =>
              if headerPairs fields != target.trailers then
                pure (.error s!"{label}: trailers {reprStr (headerPairs fields)}, expected {reprStr target.trailers}")
              else
                match ← StreamHandle.next? handle with
                | .error failure =>
                    pure (.error s!"{label}: end: next? failed: {reprStr failure}")
                | .ok (some .end) =>
                    match ← StreamHandle.next? handle with
                    | .error failure =>
                        pure (.error s!"{label}: after end: next? failed: {reprStr failure}")
                    | .ok none =>
                        match ← StreamHandle.await handle with
                        | .error failure =>
                            pure (.error s!"{label}: await failed: {reprStr failure}")
                        | .ok response =>
                            match checkTerminal opts target label response with
                            | some detail => pure (.error detail)
                            | none => pure (.ok ())
                    | .ok event =>
                        pure (.error s!"{label}: after end: expected none, got {describeEventOpt event}")
                | .ok event =>
                    pure (.error s!"{label}: expected .end, got {describeEventOpt event}")
  | .ok (some event) =>
      pure (.error s!"{label}: expected .head, got {describeEvent event}")

def consumeStream (opts : Options) (target : Target) (label : String)
    (openAction : LeanIn.Task.Async (Except PolicyFailure StreamHandle)) :
    LeanIn.Task.Async (Except String Unit) := do
  match ← openAction with
  | .error failure => pure (.error s!"{label}: openStream failed: {reprStr failure}")
  | .ok handle =>
      match ← consumeHandle opts target label handle with
      | .ok () => pure (.ok ())
      | .error detail => do
          let _ ← StreamHandle.cancel handle
          pure (.error detail)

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

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def runUnpinnedIO {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
    (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _ ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def flattenPinnedUnit {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (action : LeanIn.Task.Async (Except String Unit)) :
    LeanIn.Task.Async (Except String Unit) := do
  match ← startPinnedAction e worker action with
  | .error detail => pure (.error detail)
  | .ok entry =>
      match ← awaitEntry entry with
      | .error detail => pure (.error detail)
      | .ok inner => pure inner

def cpuDelta (after before : Nat) : Nat :=
  if after >= before then after - before else 0

/-! ## Configuration helpers -/

def loopbackUrl (port : Nat) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }

def makeStandaloneConfig (port maxBodyBytes : Nat) : IO Standalone.Config := do
  match Http.Client.Origin.ofUrl? (loopbackUrl port) with
  | none => throw (IO.userError s!"loopback port {port} has no canonical origin")
  | some origin =>
      pure {
        destination :=
          { origin := origin, protocol := .http1, maxBodyBytes := maxBodyBytes }
        maxConnections := 1
        pendingLimit := 16 }

def makeClientConfig (maxBodyBytes : Nat)
    (poolOpt : Option OriginPool := none) : TransportLeanin.Client.Config :=
  { connection := { protocol := .http1 }
    maxBodyBytes := maxBodyBytes
    maxConnections := 1
    pendingLimit := 16
    pool := poolOpt }

/-! ## Route drivers -/

def runStandalone (opts : Options) (target : Target) : IO RunResult := do
  let base := baseResult opts 1
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let driver : LeanIn.Task.Async RunResult := do
    let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig opts.port target.perStreamBytes)
    match ← TransportLeanin.Client.Standalone.new e cfg controls with
    | .error err =>
        pure { base with failed := 1, errors := #[s!"standalone: Standalone.new failed: {reprStr err}"] }
    | .ok standalone => do
        let rssBefore ← LeanIn.Task.Async.ofIO readRssKib
        let cpuBefore ← LeanIn.Task.Async.ofIO readSelfCpuTicks
        let wallStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let outcome ← consumeStream opts target "standalone"
          (TransportLeanin.Client.Standalone.openStream standalone (getRequest opts.port "/body")
            .streaming (options := streamOptions opts.mode))
        let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
        let rssAfter ← LeanIn.Task.Async.ofIO readRssKib
        let rssPeak ← LeanIn.Task.Async.ofIO readHwmKib
        let closeErr? ← match ← TransportLeanin.Client.Standalone.close standalone with
          | .ok none => pure (none : Option String)
          | .ok (some err) => pure (some s!"standalone: Standalone.close returned {reprStr err}")
          | .error err => pure (some s!"standalone: Standalone.close failed: {reprStr err}")
        let (completed, failed, errors) ← match outcome, closeErr? with
          | .ok (), none => pure (1, 0, (#[] : Array String))
          | .ok (), some c => pure (1, 0, #[c])
          | .error d, none => pure (0, 1, #[d])
          | .error d, some c => pure (0, 1, #[d, c])
        pure {
          base with
            completed := completed
            failed := failed
            wallNanos := wallEnd - wallStart
            cpuTicks := cpuDelta cpuAfter cpuBefore
            rssBeforeKib := rssBefore
            rssAfterKib := rssAfter
            rssPeakKib := rssPeak
            errors := errors }
  let (_, result) ← LeanIn.Runtime.runCarriers e 1 driver
  pure result

def runClientN2 (opts : Options) (target : Target) : IO RunResult := do
  let base := baseResult opts 2
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls ← freshControlsIO e
  let push := LeanIn.Runtime.sharedPush e
  let cfg := makeClientConfig target.perStreamBytes
  let driver : LeanIn.Task.Async RunResult := do
    match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfg controls) with
    | .error err =>
        pure { base with failed := 2, errors := #[s!"client-n2: Client.new failed: {reprStr err}"] }
    | .ok client => do
        let rssBefore ← LeanIn.Task.Async.ofIO readRssKib
        let cpuBefore ← LeanIn.Task.Async.ofIO readSelfCpuTicks
        let wallStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let action0 : LeanIn.Task.Async (Except String Unit) :=
          consumeStream opts target "client-n2-worker0"
            (TransportLeanin.Client.Client.openStream client (getRequest opts.port "/body")
              .streaming (options := streamOptions opts.mode))
        let action1 : LeanIn.Task.Async (Except String Unit) :=
          consumeStream opts target "client-n2-worker1"
            (TransportLeanin.Client.Client.openStream client (getRequest opts.port "/body")
              .streaming (options := streamOptions opts.mode))
        let start0 ← startPinnedAction e 0 action0
        let start1 ← startPinnedAction e 1 action1
        let result0 ← match start0 with
          | .error detail => pure (.error detail)
          | .ok entry =>
              match ← awaitEntry entry with
              | .error detail => pure (.error detail)
              | .ok inner => pure inner
        let result1 ← match start1 with
          | .error detail => pure (.error detail)
          | .ok entry =>
              match ← awaitEntry entry with
              | .error detail => pure (.error detail)
              | .ok inner => pure inner
        let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
        let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
        let rssAfter ← LeanIn.Task.Async.ofIO readRssKib
        let rssPeak ← LeanIn.Task.Async.ofIO readHwmKib
        let closeErr? ← match ← runUnpinnedIO push (TransportLeanin.Client.Client.close client) with
          | none => pure (none : Option String)
          | some err => pure (some s!"client-n2: Client.close returned {reprStr err}")
        let (completed, failed, errors) :=
          match result0, result1, closeErr? with
          | .ok (), .ok (), none => (2, 0, (#[] : Array String))
          | .ok (), .ok (), some c => (2, 0, #[c])
          | .ok (), .error d, none => (1, 1, #[d])
          | .ok (), .error d, some c => (1, 1, #[d, c])
          | .error d, .ok (), none => (1, 1, #[d])
          | .error d, .ok (), some c => (1, 1, #[d, c])
          | .error d0, .error d1, none => (0, 2, #[d0, d1])
          | .error d0, .error d1, some c => (0, 2, #[d0, d1, c])
        pure {
          base with
            completed := completed
            failed := failed
            wallNanos := wallEnd - wallStart
            cpuTicks := cpuDelta cpuAfter cpuBefore
            rssBeforeKib := rssBefore
            rssAfterKib := rssAfter
            rssPeakKib := rssPeak
            errors := errors }
  let (_, result) ← LeanIn.Runtime.runCarriers e 2 driver
  pure result

def runOriginPool (opts : Options) (target : Target) : IO RunResult := do
  let base := baseResult opts 2
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let push := LeanIn.Runtime.sharedPush e
  let driver : LeanIn.Task.Async RunResult := do
    let pool ← LeanIn.Task.Async.ofIO (OriginPool.new e controls)
    let cfg := makeClientConfig target.perStreamBytes (poolOpt := some pool)
    match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfg controls) with
    | .error err => do
        let _ ← runUnpinnedIO push (do OriginPool.close pool; pure ())
        pure { base with failed := 2, errors := #[s!"originpool: Client.new A failed: {reprStr err}"] }
    | .ok clientA =>
        match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfg controls) with
        | .error err => do
            let _ ← runUnpinnedIO push (do
              let _ ← TransportLeanin.Client.Client.close clientA
              OriginPool.close pool
              pure ())
            pure { base with failed := 2, errors := #[s!"originpool: Client.new B failed: {reprStr err}"] }
        | .ok clientB => do
            let rssBefore ← LeanIn.Task.Async.ofIO readRssKib
            let cpuBefore ← LeanIn.Task.Async.ofIO readSelfCpuTicks
            let wallStart ← LeanIn.Task.Async.ofIO IO.monoNanosNow
            let action : LeanIn.Task.Async (Except String Unit) := do
              match ← consumeStream opts target "originpool-clientA"
                  (TransportLeanin.Client.Client.openStream clientA (getRequest opts.port "/body")
                    .streaming (options := streamOptions opts.mode)) with
              | .error detail => pure (.error detail)
              | .ok () =>
                  consumeStream opts target "originpool-clientB"
                    (TransportLeanin.Client.Client.openStream clientB (getRequest opts.port "/body")
                      .streaming (options := streamOptions opts.mode))
            let outcome ← flattenPinnedUnit e 0 action
            let wallEnd ← LeanIn.Task.Async.ofIO IO.monoNanosNow
            let cpuAfter ← LeanIn.Task.Async.ofIO readSelfCpuTicks
            let rssAfter ← LeanIn.Task.Async.ofIO readRssKib
            let rssPeak ← LeanIn.Task.Async.ofIO readHwmKib
            let closeA ← runUnpinnedIO push (TransportLeanin.Client.Client.close clientA)
            let closeB ← runUnpinnedIO push (TransportLeanin.Client.Client.close clientB)
            let _ ← runUnpinnedIO push (do OriginPool.close pool; pure ())
            let closeErrors : Array String :=
              (match closeA with
               | none => #[]
               | some err => #[s!"originpool: Client.close A returned {reprStr err}"])
              ++ (match closeB with
                  | none => #[]
                  | some err => #[s!"originpool: Client.close B returned {reprStr err}"])
            let (completed, failed, errors) := match outcome with
              | .ok () =>
                  if closeErrors.isEmpty then (2, 0, (#[] : Array String))
                  else (2, 0, closeErrors)
              | .error detail => (0, 2, #[detail] ++ closeErrors)
            pure {
              base with
                completed := completed
                failed := failed
                wallNanos := wallEnd - wallStart
                cpuTicks := cpuDelta cpuAfter cpuBefore
                rssBeforeKib := rssBefore
                rssAfterKib := rssAfter
                rssPeakKib := rssPeak
                errors := errors }
  let (_, result) ← LeanIn.Runtime.runCarriers e 1 driver
  pure result

/-! ## Row formatting and entry point -/

def formatRow (opts : Options) (target : Target) (result : RunResult) : String :=
  let totalBytes := target.perStreamBytes * result.streams
  let totalChunks := target.chunks * result.streams
  let wallS := formatNanosSeconds3 result.wallNanos
  let mibPerS := formatRatio3 (totalBytes * 1000000000) (result.wallNanos * 1048576)
  let clientCpuS := formatRatio3 result.cpuTicks opts.clkTck
  let cpuSPerMib := formatRatio3 (result.cpuTicks * 1048576) (opts.clkTck * totalBytes)
  s!"clarge mode={opts.mode} route={opts.route} body_bytes={totalBytes} chunks={totalChunks} completed={result.completed} failed={result.failed} wall_s={wallS} mib_per_s={mibPerS} client_cpu_s={clientCpuS} cpu_s_per_mib={cpuSPerMib} rss_before_kib={result.rssBeforeKib} rss_after_kib={result.rssAfterKib} rss_peak_kib={result.rssPeakKib} execution=interpreted chunk_bytes={opts.chunkBytes} streams={result.streams} per_stream_bytes={target.perStreamBytes}"

def usage : String :=
  "usage: Driver.lean --port <n> --mode <retain|no-retain> --route <standalone|client-n2|originpool> --body-bytes <n> --chunk-bytes <n> [--clk-tck <n>] [--help]"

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
  | "--mode" :: value :: rest, opts =>
      parseArgsAux rest { opts with mode := value }
  | "--route" :: value :: rest, opts =>
      parseArgsAux rest { opts with route := value }
  | "--body-bytes" :: value :: rest, opts => do
      let n ← parseNat "--body-bytes" value
      parseArgsAux rest { opts with bodyBytes := n }
  | "--chunk-bytes" :: value :: rest, opts => do
      let n ← parseNat "--chunk-bytes" value
      parseArgsAux rest { opts with chunkBytes := n }
  | "--clk-tck" :: value :: rest, opts => do
      let n ← parseNat "--clk-tck" value
      parseArgsAux rest { opts with clkTck := n }
  | flag :: _ :: _, _ => .error s!"unknown or incomplete option: {reprStr flag}"
  | arg :: [], _ => .error s!"option requires a value: {reprStr arg}"

def validateOptions (opts : Options) : Except String Unit := do
  if opts.port == 0 || opts.port > 65535 then
    throw s!"--port must be in 1..65535, got {opts.port}"
  if opts.mode != "retain" && opts.mode != "no-retain" then
    throw s!"--mode must be retain or no-retain, got {reprStr opts.mode}"
  if opts.route != "standalone" && opts.route != "client-n2" && opts.route != "originpool" then
    throw s!"--route must be standalone, client-n2 or originpool, got {reprStr opts.route}"
  if opts.bodyBytes == 0 then
    throw "--body-bytes must be positive"
  if opts.chunkBytes == 0 then
    throw "--chunk-bytes must be positive"
  if opts.bodyBytes % opts.chunkBytes != 0 then
    throw s!"--body-bytes {opts.bodyBytes} is not a multiple of --chunk-bytes {opts.chunkBytes}"
  if opts.clkTck == 0 then
    throw "--clk-tck must be positive"

def makeTarget (opts : Options) : IO Target := do
  let chunks := opts.bodyBytes / opts.chunkBytes
  let expectedChunk := ByteArray.mk ((Array.range opts.chunkBytes).map patternByte)
  let chunkSum := chunkChecksum opts.chunkBytes
  let expectedChecksum := chunkSum * UInt64.ofNat chunks
  pure {
    perStreamBytes := opts.bodyBytes
    chunkBytes := opts.chunkBytes
    chunks := chunks
    expectedChunk := expectedChunk
    expectedChecksum := expectedChecksum
    headers :=
      [("content-type", "application/octet-stream"),
       ("transfer-encoding", "chunked"),
       ("x-body-bytes", toString opts.bodyBytes),
       ("x-chunks", toString chunks),
       ("connection", "keep-alive")]
    trailers :=
      [("x-body-bytes", toString opts.bodyBytes),
       ("x-chunks", toString chunks),
       ("x-checksum", toString expectedChecksum)] }

def runMain (args : List String) : IO UInt32 := do
  try
    match parseArgsAux args {} with
    | .error detail =>
        IO.eprintln s!"client-large-body driver: {detail}"
        IO.eprintln usage
        pure 2
    | .ok opts =>
        if opts.help then
          IO.println usage
          pure 0
        else
          match validateOptions opts with
          | .error detail =>
              IO.eprintln s!"client-large-body driver: {detail}"
              IO.eprintln usage
              pure 2
          | .ok () => do
              let target ← makeTarget opts
              let result ←
                match opts.route with
                | "standalone" => runStandalone opts target
                | "client-n2" => runClientN2 opts target
                | "originpool" => runOriginPool opts target
                | other => throw (IO.userError s!"unsupported route {reprStr other}")
              IO.println (formatRow opts target result)
              (← IO.getStdout).flush
              for error in result.errors do
                IO.eprintln s!"client-large-body driver failure: {error}"
              pure (if result.errors.isEmpty then 0 else 1)
  catch error =>
    IO.eprintln s!"client-large-body driver: {error}"
    pure 2

end ClientLargeBody

def main (args : List String) : IO UInt32 :=
  ClientLargeBody.runMain args

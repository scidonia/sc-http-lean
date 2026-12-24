/-
  Behavior contract for the opt-in non-retaining HTTP/2 `.streaming` mode of the public
  `TransportLeanin.Client` facade.

  Actor: Lean caller tasks on an owner `LeanIn.Runtime.Executor` driving the public
  `TransportLeanin.Client` `Standalone` and `Client` `openStream` entries with `kind := .streaming`
  and `options := { retainBody := false }` (or the default `{}` retaining control), reading the
  owner-bound `StreamHandle` `next?`/`await`/`cancel`/`deadline` outcomes; the wire actor is the
  check-owned in-process loopback h2c peer on `127.0.0.1` at an ephemeral port.

  Boundary: public `Standalone.new`/`openStream`/`close`, `Client.new`/`openStream`/`close`,
  `StreamHandle` operations and typed outcomes, `StreamOptions.retainBody`/`maxBodyBytes`, typed
  `Http.Session.StreamPolicyFailure`/`StreamRefusal`/`StreamEvent` outcomes, the peer's recorded
  accepted connections/connection ids, decoded request HEADERS (method/path/headers/END_STREAM),
  bodyless status, peer-recorded client frames (SETTINGS, WINDOW_UPDATE, RST_STREAM, DATA), peer
  per-stream bytes/frames written, and the process resident memory read from `/proc/self/status`
  `VmRSS` for the no-retention observation. No private connection, handle, queue, lane, mutex or
  backend state is named or read.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `http2nr-default-retaining-control`: default `{}` `.streaming` over a scripted response with
    exact status/headers, gated DATA chunks including a zero-length DATA frame and non-empty
    trailers; `next?` yields `.head`, the non-empty `.data` pieces in wire order, `.trailers`,
    `.end`, then `.ok none`; `await` returns the assembled body and trailers; a second default
    request reuses the same accepted connection; no client `RST_STREAM`. Its resident-memory
    delta is printed as evidence only.
  * `http2nr-event-order-no-retention`: `retainBody := false` over 512 x 16384-byte DATA frames
    (8 MiB deterministic pattern) with two interleaved zero-length DATA frames and trailers;
    exact `.head`, 512 exact non-empty `.data` pieces in order, exact `.trailers`, `.end`,
    `.ok none`; terminal and repeated `await` return exact metadata/trailers with an empty body;
    `VmRSS` delta before open versus after terminal await satisfies `<= 8192` KiB; a second
    non-retaining request with a zero-length DATA frame and an empty trailing HEADERS block omits
    the trailers event and returns empty trailers; no client `RST_STREAM`.
  * `http2nr-await-semantics`: direct `await`, partial `next?` then `await`, consume-to-end then
    repeated `await`, `cancel` and `deadline` sticky typed failures with one client `RST_STREAM`
    CANCEL scoped to their stream and a completing sibling, and a peer `RST_STREAM` code 7 mapped
    to the typed reset failure with a completing sibling on the same connection.
  * `http2nr-max-body-bytes`: 16 x 8 KiB scripted body with `maxBodyBytes := some 65536` (exact
    bound allowed, crossing returns sticky `.refusal (.bodyTooLarge 65536)` and one client
    `RST_STREAM` CANCEL for that stream while a sibling and a following request reuse the
    connection), partial `next?` then `await` cumulative refusal, and an under-limit `131072`
    full completion with reuse.
  * `http2nr-end-reuse`: normal non-retaining `.end` leaves the connection reusable for a second
    non-retaining request on the same accepted connection with no client `RST_STREAM` and no
    close before `Standalone.close`.
  * `http2nr-nonstreaming-refusals`: cleartext `.http2` `Standalone` and `Client` with
    `{ retainBody := false }` refuse `.awaitOnly`, `.duplex` and `.subscription` each with
    `.refusal (.unsupportedKind kind)` and 0 accepts / 0 request bytes.
  * `http2nr-concurrent-large-range`: one connection with paused large stream A (4 MiB range),
    concurrent streams B (2 MiB), C (64 KiB) and a short `.awaitOnly` response D completing while
    A is paused; peer sent at most 65535 DATA octets to A, no client stream `WINDOW_UPDATE` for A
    during the pause, connection credit updates plus B/C stream credit updates observed, bounded
    paused RSS delta, then A resumes with exact chunks/trailers/end, stream A `WINDOW_UPDATE`
    increments and connection reuse by request E.
  * `http2nr-long-lived-sse-over-frame-cap`: one non-retaining SSE stream over 1500 DATA frames
    (above the 1024-frame retaining cap), exact payloads in order with concatenation equality,
    exact usage/DONE trailers, empty-body cached await, peer stream credit updates and bounded
    `VmRSS` delta.
  * `http2nr-slow-consumer-backpressure`: a paused non-retaining 2 MiB stream A fills its stream
    window (no client stream `WINDOW_UPDATE`) while a short non-retaining sibling S completes and
    connection credit flows; bounded paused RSS; resuming A pops exact 16384-octet chunks with
    one exact stream `WINDOW_UPDATE` increment per chunk and no reset.
  * `http2nr-goaway-drain-loss-scoping`: cancel/deadline/peer-reset scoping with completing
    siblings; GOAWAY drains active stream 1 while failing stream 3 typed `goAwayUnprocessed 1`
    with no wire reset, closes connection 0 before replacement connection 1 serves `/fresh` and
    `/fresh2`; injected-clock `drainDeadlineMs` expiry yields typed `drainDeadline`; abrupt
    connection loss yields typed `connectionLost` and never a clean end or replay.
  * `http2nr-large-range-slow-reader`: paused 16 MiB range stream A beside a consumed 16 MiB
    range stream B on one connection, bounded paused RSS with no stream A `WINDOW_UPDATE`, exact
    chunk-indexed pattern/count/checksum on resume, per-chunk stream A credit updates and a
    following reuse request.

  Run from `packages/transport-leanin`:
    lake build transport-leanin-client-http2-non-retaining-contract &&
    lake exe transport-leanin-client-http2-non-retaining-contract

  The check uses no wall-clock sleep, elapsed-time assertion, external process, C peer, TLS or
  public network; ordering is through `LeanIn.Task.Join` cells, mutexes and peer observations.
-/
import TransportLeanin
import TransportLeanin.Client
import Http.H2
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Value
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

namespace ClientHttp2NonRetainingContract

abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error
abbrev CheckExecutor := LeanIn.Runtime.Executor 256
abbrev Push := LeanIn.Task.Item → BaseIO Unit

/-! ## Reporting and value helpers -/

def finishRow (label : String) (failures : List String) : IO Bool := do
  let result ← match failures with
    | [] => do
        IO.println s!"PASS {label}"
        pure true
    | _ => do
        IO.println s!"FAIL {label}: {String.intercalate "; " failures}"
        pure false
  (← IO.getStdout).flush
  pure result

def printEvidence (label detail : String) : IO Unit := do
  IO.println s!"EVIDENCE {label}: {detail}"
  (← IO.getStdout).flush

def describeBytes (bytes : ByteArray) : String :=
  if bytes.size <= 24 then
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"
  else
    s!"<{bytes.size} octets>"

def headerPairs (headers : Array Header) : List (String × String) :=
  headers.toList.map fun header => (header.name, header.value)

def headersEqual (expected : List (String × String))
    (actual : Array Header) : Bool :=
  headerPairs actual == expected

def bytesEqual (expected actual : ByteArray) : Bool :=
  expected.toList == actual.toList

def describeStreamEvent? : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.head response) =>
      s!"head(status={response.status.code}, version={response.version.major}, headers={reprStr (headerPairs response.headers)})"
  | some (.data bytes) => s!"data({describeBytes bytes})"
  | some (.trailers fields) => s!"trailers({reprStr (headerPairs fields)})"
  | some .end => "end"
  | some (.piece (.data bytes)) => s!"piece.data({describeBytes bytes})"
  | some (.piece (.trailers fields)) =>
      s!"piece.trailers({reprStr (headerPairs fields)})"
  | some (.message bytes) => s!"message({describeBytes bytes})"

def describeResponse (response : Response) : String :=
  s!"status {response.status.code}, version {response.version.major}, headers {reprStr (headerPairs response.headers)}, body {describeBytes response.body}, trailers {reprStr (headerPairs response.trailers)}"

def describeFailure (failure : PolicyFailure) : String := reprStr failure

def isCancelledFailure : PolicyFailure → Bool
  | .stream .cancelled => true
  | _ => false

def isDeadlineFailure : PolicyFailure → Bool
  | .stream .deadline => true
  | _ => false

def isBodyTooLargeRefusal (limit : Nat) : PolicyFailure → Bool
  | .refusal (.bodyTooLarge n) => n == limit
  | _ => false

def isUnsupportedKindRefusal (kind : Http.Session.StreamKind) : PolicyFailure → Bool
  | .refusal (.unsupportedKind k) => k == kind
  | _ => false

def isDrainDeadlineStream : PolicyFailure → Bool
  | .stream (.transport .drainDeadline) => true
  | _ => false

def isGoAwayUnprocessedStream (lastStreamId : UInt32) : PolicyFailure → Bool
  | .stream (.transport (.goAwayUnprocessed id)) => id == lastStreamId
  | _ => false

def isConnectionLostStream : PolicyFailure → Bool
  | .stream (.transport (.connectionLost detail)) => !detail.isEmpty
  | _ => false

def isResetStream (code : UInt32) : PolicyFailure → Bool
  | .stream (.transport (.transport (.receiveFailed detail))) =>
      detail == s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset code)}"
  | _ => false

def expectStreamFailure {α : Type} (label : String)
    (pred : PolicyFailure → Bool) (detail : String)
    (outcome : Except PolicyFailure α) : List String :=
  match outcome with
  | .error failure =>
      if pred failure then []
      else [s!"{label}: expected {detail}, got error {describeFailure failure}"]
  | .ok _ => [s!"{label}: expected {detail}, got ok"]

def expectStreamOkUnit (label : String) (outcome : Except PolicyFailure Unit) :
    List String :=
  match outcome with
  | .ok () => []
  | .error failure => [s!"{label}: expected .ok (), got error {describeFailure failure}"]

def expectHeadEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expectedStatus : Nat) (expectedHeaders : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.head response)) =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected head status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if response.version.major != 2 then
          [s!"{label}: expected head version major 2, got {response.version.major}"]
         else [])
      ++ (if !headersEqual expectedHeaders response.headers then
          [s!"{label}: expected head headers {reprStr expectedHeaders}, got {reprStr (headerPairs response.headers)}"]
         else [])
  | .ok event => [s!"{label}: expected head event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected head event, got error {describeFailure failure}"]

def expectDataEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expected : ByteArray) : List String :=
  match outcome with
  | .ok (some (.data bytes)) =>
      if bytesEqual expected bytes then []
      else [s!"{label}: expected data {describeBytes expected}, got {describeBytes bytes}"]
  | .ok event => [s!"{label}: expected data event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected data event, got error {describeFailure failure}"]

def expectDataSlice (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expectedBody : ByteArray) (offset : Nat) (length : Nat) : List String :=
  match outcome with
  | .ok (some (.data bytes)) =>
      if bytes.size != length then
        [s!"{label}: expected a {length}-octet data piece at offset {offset}, got {bytes.size} octets"]
      else
        let expected := expectedBody.extract offset (offset + length)
        if bytesEqual expected bytes then []
        else
          [s!"{label}: data piece at offset {offset} ({length} octets) differs from the expected pattern (got {describeBytes (bytes.extract 0 (min bytes.size 8))}, expected {describeBytes (expected.extract 0 (min expected.size 8))})"]
  | .ok event => [s!"{label}: expected data event at offset {offset}, got {describeStreamEvent? event}"]
  | .error failure =>
      [s!"{label}: expected data event at offset {offset}, got error {describeFailure failure}"]

def expectTrailersEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expected : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.trailers fields)) =>
      if headersEqual expected fields then []
      else [s!"{label}: expected trailers {reprStr expected}, got {reprStr (headerPairs fields)}"]
  | .ok event => [s!"{label}: expected trailers event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected trailers event, got error {describeFailure failure}"]

def expectEndEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok (some .end) => []
  | .ok event => [s!"{label}: expected end event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected end event, got error {describeFailure failure}"]

def expectNextNone (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok none => []
  | .ok event => [s!"{label}: expected .ok none, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected .ok none, got error {describeFailure failure}"]

def expectAwaitRetained (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String))
    (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      (if response.version.major != 2 then
        [s!"{label}: expected response version major 2, got {response.version.major}"]
       else [])
      ++ (if response.status.code != expectedStatus then
          [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
         else [])
      ++ (if !headersEqual expectedHeaders response.headers then
          [s!"{label}: expected headers {reprStr expectedHeaders}, got {reprStr (headerPairs response.headers)}"]
         else [])
      ++ (if !bytesEqual expectedBody response.body then
          [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
         else [])
      ++ (if !headersEqual expectedTrailers response.trailers then
          [s!"{label}: expected trailers {reprStr expectedTrailers}, got {reprStr (headerPairs response.trailers)}"]
         else [])
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus}, got error {describeFailure failure}"]

def expectAwaitEmptyBody (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedTrailers : List (String × String))
    (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      (if response.version.major != 2 then
        [s!"{label}: expected response version major 2, got {response.version.major}"]
       else [])
      ++ (if response.status.code != expectedStatus then
          [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
         else [])
      ++ (if !headersEqual expectedHeaders response.headers then
          [s!"{label}: expected headers {reprStr expectedHeaders}, got {reprStr (headerPairs response.headers)}"]
         else [])
      ++ (if !headersEqual expectedTrailers response.trailers then
          [s!"{label}: expected trailers {reprStr expectedTrailers}, got {reprStr (headerPairs response.trailers)}"]
         else [])
      ++ (if response.body.size != 0 then
          [s!"{label}: expected an empty body, got {describeBytes response.body}"]
         else [])
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus} with an empty body, got error {describeFailure failure}"]

def responsesEqual (a b : Response) : Bool :=
  a.version.major == b.version.major
    && a.status.code == b.status.code
    && headersEqual (headerPairs a.headers) b.headers
    && bytesEqual a.body b.body
    && headersEqual (headerPairs a.trailers) b.trailers

def expectAwaitCached (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedTrailers : List (String × String))
    (first second : Except PolicyFailure Response) : List String :=
  expectAwaitEmptyBody s!"{label} first" expectedStatus expectedHeaders expectedTrailers first
    ++ expectAwaitEmptyBody s!"{label} repeated" expectedStatus expectedHeaders expectedTrailers second
    ++ (match first, second with
        | .ok a, .ok b =>
            if responsesEqual a b then []
            else [s!"{label}: repeated await returned a different cached response: first=({describeResponse a}), second=({describeResponse b})"]
        | _, _ => [])

/-! ## Join cells, gates, readiness and fail accumulators -/

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def awaitJoinE {α : Type} (cell : LeanIn.Task.Join α) :
    LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (awaitJoinCell cell)

structure Signal where
  cell : LeanIn.Task.Join Unit

def Signal.new : IO Signal := do
  pure ⟨← LeanIn.Task.Join.new (α := Unit)⟩

def Signal.resolve (signal : Signal) (push : Push) : IO Unit := do
  LeanIn.Task.Join.resolveFirst signal.cell push ()

def Signal.await (signal : Signal) : LeanIn.Task.Async Unit :=
  awaitJoinCell signal.cell

structure Gate where
  cell : LeanIn.Task.Join Unit
  released : Std.Mutex Bool

def Gate.new : IO Gate := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let released ← Std.Mutex.new (false : Bool)
  pure { cell := cell, released := released }

def Gate.resolve (gate : Gate) (push : Push) : IO Unit := do
  let first ← gate.released.atomically do
    let already ← get
    if already then
      pure false
    else do
      set true
      pure true
  if first then
    LeanIn.Task.Join.resolveFirst gate.cell push ()

def Gate.await (gate : Gate) : LeanIn.Task.Async Unit :=
  awaitJoinCell gate.cell

structure RstState where
  seen : List UInt32 := []
  waiters : List (UInt32 × LeanIn.Task.Join Unit) := []

structure RstTracker where
  state : Std.Mutex RstState

def RstTracker.new : IO RstTracker := do
  pure { state := ← Std.Mutex.new ({ seen := [], waiters := [] } : RstState) }

def RstTracker.record (tracker : RstTracker) (streamId : UInt32) (push : Push) : IO Unit := do
  let ready ← tracker.state.atomically do
    let st ← get
    let seen := if st.seen.contains streamId then st.seen else streamId :: st.seen
    let pairs := st.waiters.partition (fun pair => pair.1 == streamId)
    set ({ seen := seen, waiters := pairs.2 } : RstState)
    pure pairs.1
  for (_, cell) in ready do
    LeanIn.Task.Join.resolveFirst cell push ()

partial def RstTracker.await (tracker : RstTracker) (streamId : UInt32) :
    LeanIn.Task.Async Unit := do
  let cell? ← LeanIn.Task.Async.ofIO (tracker.state.atomically do
    let st ← get
    if st.seen.contains streamId then pure none
    else
      let cell ← LeanIn.Task.Join.new (α := Unit)
      set { st with waiters := (streamId, cell) :: st.waiters }
      pure (some cell))
  match cell? with
  | none => pure ()
  | some cell =>
      awaitJoinCell cell
      RstTracker.await tracker streamId

def noteFailures (ref : Std.Mutex (List String)) (failures : List String) :
    LeanIn.Task.Async Unit :=
  LeanIn.Task.Async.ofIO do
    if !failures.isEmpty then
      ref.atomically do
        let current ← get
        set (current ++ failures)

structure CloseState where
  closed : Array Nat := #[]
  waiters : Array (Nat × LeanIn.Task.Join Unit) := #[]

structure Ready where
  state : Std.Mutex (Option (Except String Nat))
  cv : Std.Condvar

def Ready.new : IO Ready := do
  pure { state := ← Std.Mutex.new (none : Option (Except String Nat)), cv := ← Std.Condvar.new }

def Ready.publish (ready : Ready) (value : Except String Nat) : IO Unit := do
  ready.state.atomically do
    if (← get).isNone then
      set (some value)
    ready.cv.notifyAll

def Ready.wait (ready : Ready) : IO (Except String Nat) :=
  ready.state.atomicallyOnce ready.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some value => return value
      | none => return .error "the peer published no startup state")

def ioAsync {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-! ## Deterministic byte scripts -/

def patternBytes (size start : Nat) : ByteArray :=
  ByteArray.mk ((Array.range size).map fun offset =>
    UInt8.ofNat ((start + offset) % 251))

def makeChunks (count size seed : Nat) : Array ByteArray :=
  (Array.range count).map fun index =>
    patternBytes size ((seed + index * 37) % 251)

def expectedPatternBody (count size seed : Nat) : ByteArray :=
  ByteArray.mk ((Array.range (count * size)).map fun index =>
    let chunkIndex := index / size
    let offset := index % size
    UInt8.ofNat ((seed + chunkIndex * 37 + offset) % 251))

def readRssKbStrict : IO (Except String Nat) := do
  try
    let text ← IO.FS.readFile "/proc/self/status"
    match (text.splitOn "\n").find? (fun line => line.startsWith "VmRSS:") with
    | none => pure (.error "the VmRSS line is missing from /proc/self/status")
    | some line =>
        match line.splitOn ":" with
        | _ :: value :: _ =>
            match (value.trimAscii.toString.splitOn " ").filter
                (fun token => !token.isEmpty) with
            | token :: _ =>
                match token.toNat? with
                | some kb => pure (.ok kb)
                | none => pure (.error s!"the VmRSS value is not numeric: {reprStr line}")
            | [] => pure (.error s!"the VmRSS line has no value: {reprStr line}")
        | _ => pure (.error s!"the VmRSS line is malformed: {reprStr line}")
  catch error => pure (.error s!"could not read /proc/self/status: {error}")

/-! ## Check-owned in-process loopback h2c peer -/

structure H2FrameRecord where
  connId : Nat
  direction : String
  kind : String
  streamId : UInt32
  endStream : Bool := false
  ack : Bool := false
  payload : ByteArray := ByteArray.empty
  path? : Option String := none
  increment? : Option Nat := none
  errorCode? : Option UInt32 := none
  lastStreamId? : Option UInt32 := none
  payloadSize : Nat := 0

structure H2RequestRecord where
  connId : Nat
  streamId : UInt32
  method : String
  path : String
  fields : List (String × String)
  endStream : Bool

structure OutFrame where
  frame : Http.H2.Codec.Frame
  done : LeanIn.Task.Join Unit

structure WriterState where
  queue : Array OutFrame := #[]
  waiter? : Option (LeanIn.Task.Join Unit) := none
  closed : Bool := false

structure CreditState where
  connWindow : Int := Int.ofNat Http.H2.defaultInitialWindowSize
  initialWindow : Int := Int.ofNat Http.H2.defaultInitialWindowSize
  streams : List (UInt32 × Int) := []
  resetStreams : List UInt32 := []
  waiters : Array (LeanIn.Task.Join Unit) := #[]
  resetWaiters : Array (UInt32 × LeanIn.Task.Join Unit) := #[]
  closed : Bool := false

structure H2PeerShared where
  clientPush : Push
  accepts : Std.Mutex Nat
  frames : Std.Mutex (List H2FrameRecord)
  requests : Std.Mutex (List H2RequestRecord)
  events : Std.Mutex (Array String)
  closeState : Std.Mutex CloseState
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option Push)

structure H2ConnCtx where
  connId : Nat
  conn : LeanIn.Runtime.Conn
  hooks : LeanIn.Runtime.Hooks
  shared : H2PeerShared
  buf : IO.Ref ByteArray
  peerPush : Push
  writerState : Std.Mutex WriterState
  credit : Std.Mutex CreditState
  recordPayloads : Bool := true

structure H2Behavior where
  settings : Array Http.H2.Codec.Settings.Setting := #[]
  recordPayloads : Bool := true
  onStream : H2ConnCtx → UInt32 → H2RequestRecord → LeanIn.Task.EAsync IO.Error Unit
  onClientFrame :
    Option (H2ConnCtx → Http.H2.Codec.Frame → H2FrameRecord →
      LeanIn.Task.EAsync IO.Error Unit) := none

structure H2Peer where
  port : Nat
  shared : H2PeerShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

def h2ByteAt (bytes : ByteArray) (index : Nat) : UInt32 :=
  if index < bytes.size then (bytes.get! index).toUInt32 else 0

def h2ReadU32 (bytes : ByteArray) (offset : Nat) : UInt32 :=
  (h2ByteAt bytes offset <<< 24)
    ||| (h2ByteAt bytes (offset + 1) <<< 16)
    ||| (h2ByteAt bytes (offset + 2) <<< 8)
    ||| h2ByteAt bytes (offset + 3)

def h2U32Bytes (value : UInt32) : ByteArray :=
  ByteArray.mk #[((value >>> 24) &&& 0xff).toUInt8,
    ((value >>> 16) &&& 0xff).toUInt8,
    ((value >>> 8) &&& 0xff).toUInt8,
    (value &&& 0xff).toUInt8]

def h2FrameKind (frame : Http.H2.Codec.Frame) : String :=
  match frame.frameType with
  | .data => "DATA"
  | .headers => "HEADERS"
  | .priority => "PRIORITY"
  | .rstStream => "RST_STREAM"
  | .settings =>
      if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        "SETTINGS_ACK"
      else "SETTINGS"
  | .pushPromise => "PUSH_PROMISE"
  | .ping =>
      if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        "PING_ACK"
      else "PING"
  | .goAway => "GOAWAY"
  | .windowUpdate => "WINDOW_UPDATE"
  | .continuation => "CONTINUATION"
  | .unknown code => s!"UNKNOWN {code.toNat}"

def h2DecodedFields? (frame : Http.H2.Codec.Frame) :
    Option (List (String × String)) :=
  match Http.H2.Codec.applicationPayload? frame with
  | .error _ => none
  | .ok block =>
      match Http.H2.Codec.Hpack.decodeHeaders
          (Http.H2.Codec.Bytes.Slice.ofByteArray block) 65536 with
      | .error _ => none
      | .ok (headers, _) =>
          some (headers.toList.map fun field =>
            (String.fromUTF8? field.name |>.getD "",
             String.fromUTF8? field.value |>.getD ""))

def h2Field? (fields : List (String × String)) (name : String) : Option String :=
  fields.findSome? fun (fieldName, value) =>
    if fieldName.toLower == name.toLower then some value else none

def h2HpackPath? (frame : Http.H2.Codec.Frame) : Option String :=
  match h2DecodedFields? frame with
  | some fields => h2Field? fields ":path"
  | none => none

def h2RequestOf (connId : Nat) (frame : Http.H2.Codec.Frame) :
    Option H2RequestRecord :=
  match h2DecodedFields? frame with
  | none => none
  | some fields =>
      match h2Field? fields ":method", h2Field? fields ":path" with
      | some method, some path =>
          some { connId := connId
                 streamId := frame.streamId
                 method := method
                 path := path
                 fields := fields
                 endStream :=
                   Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream }
      | _, _ => none

def h2FrameRecordOf (connId : Nat) (direction : String)
    (frame : Http.H2.Codec.Frame) : H2FrameRecord :=
  let appPayload :=
    match Http.H2.Codec.applicationPayload? frame with
    | .ok bytes => bytes
    | .error _ => frame.payload
  let increment? :=
    if frame.frameType == .windowUpdate && frame.payload.size >= 4 then
      some ((h2ReadU32 frame.payload 0) &&& 0x7fffffff).toNat
    else none
  let errorCode? :=
    if frame.frameType == .rstStream && frame.payload.size >= 4 then
      some (h2ReadU32 frame.payload 0)
    else if frame.frameType == .goAway && frame.payload.size >= 8 then
      some (h2ReadU32 frame.payload 4)
    else none
  let lastStreamId? :=
    if frame.frameType == .goAway && frame.payload.size >= 4 then
      some ((h2ReadU32 frame.payload 0) &&& 0x7fffffff)
    else none
  { connId := connId
    direction := direction
    kind := h2FrameKind frame
    streamId := frame.streamId
    endStream :=
      (frame.frameType == .data || frame.frameType == .headers)
        && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
    ack :=
      (frame.frameType == .settings || frame.frameType == .ping)
        && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack
    payload := appPayload
    path? :=
      if direction == "client" && frame.frameType == .headers then
        h2HpackPath? frame
      else none
    increment? := increment?
    errorCode? := errorCode?
    lastStreamId? := lastStreamId?
    payloadSize := appPayload.size }

def H2ConnCtx.recordFrame (ctx : H2ConnCtx) (direction : String)
    (frame : Http.H2.Codec.Frame) : IO Unit := do
  let record := h2FrameRecordOf ctx.connId direction frame
  let record :=
    if !ctx.recordPayloads && record.kind == "DATA" then
      { record with payload := ByteArray.empty }
    else record
  ctx.shared.frames.atomically do
    set (record :: (← get))

def H2ConnCtx.recordRaw (ctx : H2ConnCtx) (record : H2FrameRecord) : IO Unit := do
  ctx.shared.frames.atomically do
    set (record :: (← get))

def H2PeerShared.recordFailure (shared : H2PeerShared) (detail : String) : IO Unit := do
  shared.failure.atomically do
    let current ← get
    if current.isNone then
      set (some detail)

def H2PeerShared.recordRequest (shared : H2PeerShared)
    (request : H2RequestRecord) : IO Unit := do
  shared.requests.atomically do
    set (request :: (← get))

def H2PeerShared.nextConnId (shared : H2PeerShared) : IO Nat :=
  shared.accepts.atomically do
    let id ← get
    set (id + 1)
    pure id

def H2PeerShared.appendEvent (shared : H2PeerShared) (detail : String) : IO Unit := do
  shared.events.atomically do
    let events ← get
    set (events.push detail)

def H2PeerShared.recordClose (shared : H2PeerShared) (connId : Nat) : IO Unit := do
  let (ready, newly) ← shared.closeState.atomically do
    let state ← get
    if state.closed.contains connId then
      pure (([] : List (Nat × LeanIn.Task.Join Unit)), false)
    else
      let closed := state.closed.push connId
      let pairs := state.waiters.toList.partition
        (fun (target, _) => closed.size >= target)
      set { state with closed := closed, waiters := pairs.2.toArray }
      pure (pairs.1, true)
  if newly then
    shared.appendEvent s!"close {connId}"
  for (_, cell) in ready do
    LeanIn.Task.Join.resolveFirst cell shared.clientPush ()
def H2PeerShared.push (shared : H2PeerShared) : IO Push := do
  shared.pushRef.atomically do
    match ← get with
    | some push => pure push
    | none => pure (fun _ => pure ())

/-! ### Peer writer, flow-control credit and frame sending -/

def H2ConnCtx.enqueue (ctx : H2ConnCtx) (frame : Http.H2.Codec.Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let done ← ioAsync (LeanIn.Task.Join.new (α := Unit))
  let outcome : Option (Option (LeanIn.Task.Join Unit)) ← ioAsync do
    ctx.writerState.atomically do
      let st ← get
      if st.closed then
        pure none
      else
        let w := st.waiter?
        set { st with queue := st.queue.push { frame := frame, done := done },
                       waiter? := none }
        pure (some w)
  match outcome with
  | none =>
      ioAsync (LeanIn.Task.Join.resolveFirst done ctx.peerPush ())
      throw (IO.userError "h2 peer connection writer is closed")
  | some waiter? =>
      match waiter? with
      | some cell => ioAsync (LeanIn.Task.Join.resolveFirst cell ctx.peerPush ())
      | none => pure ()
      let _ ← awaitJoinE done
      pure ()

partial def h2WriterLoop (ctx : H2ConnCtx) : LeanIn.Task.EAsync IO.Error Unit := do
  let take? : Option (Option (LeanIn.Task.Join Unit) × Option OutFrame) ← ioAsync do
    ctx.writerState.atomically do
      let st ← get
      if st.closed && st.queue.isEmpty then
        pure none
      else if st.queue.isEmpty then
        let cell ← LeanIn.Task.Join.new (α := Unit)
        set { st with waiter? := some cell }
        pure (some (some cell, none))
      else
        match st.queue[0]? with
        | some item =>
            set { st with queue := st.queue.extract 1 st.queue.size }
            pure (some (none, some item))
        | none =>
            let cell ← LeanIn.Task.Join.new (α := Unit)
            set { st with waiter? := some cell }
            pure (some (some cell, none))
  match take? with
  | none => pure ()
  | some (waitCell?, item?) =>
      match waitCell?, item? with
      | some cell, _ =>
          let _ ← awaitJoinE cell
          h2WriterLoop ctx
      | _, some item =>
          try
            match Http.H2.Codec.encode item.frame Http.H2.Codec.defaultMaxFrameSize with
            | .error error =>
                ioAsync (ctx.shared.recordFailure
                  s!"h2 peer encode failed: {reprStr error}")
            | .ok bytes =>
                let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
                ioAsync (ctx.recordFrame "server" item.frame)
          catch error =>
            ioAsync (ctx.shared.recordFailure
              s!"h2 peer send failed: {error}")
          ioAsync (LeanIn.Task.Join.resolveFirst item.done ctx.peerPush ())
          h2WriterLoop ctx
      | none, none => h2WriterLoop ctx

def streamWindowOf (st : CreditState) (streamId : UInt32) : Int :=
  match st.streams.find? (fun pair => pair.1 == streamId) with
  | some (_, window) => window
  | none => st.initialWindow

def setStreamWindow (streams : List (UInt32 × Int)) (streamId : UInt32)
    (value : Int) : List (UInt32 × Int) :=
  if streams.any (fun pair => pair.1 == streamId) then
    streams.map fun (id, window) =>
      if id == streamId then (id, value) else (id, window)
  else
    (streamId, value) :: streams

def H2ConnCtx.wakeCreditWaiters : H2ConnCtx → IO Unit
  | ctx => do
      let cells ← ctx.credit.atomically do
        let st ← get
        set { st with waiters := #[] }
        pure st.waiters
      for cell in cells do
        LeanIn.Task.Join.resolveFirst cell ctx.peerPush ()

def H2ConnCtx.openStreamCredit (ctx : H2ConnCtx) (streamId : UInt32) : IO Unit := do
  ctx.credit.atomically do
    let st ← get
    if st.streams.any (fun pair => pair.1 == streamId) then
      pure ()
    else
      set { st with streams := (streamId, st.initialWindow) :: st.streams }

def H2ConnCtx.applyWindowUpdate (ctx : H2ConnCtx) (streamId : UInt32)
    (increment : Nat) : IO Unit := do
  ctx.credit.atomically do
    let st ← get
    if streamId == 0 then
      set { st with connWindow := st.connWindow + Int.ofNat increment }
    else
      let window := streamWindowOf st streamId
      set { st with streams := setStreamWindow st.streams streamId
                            (window + Int.ofNat increment) }
  ctx.wakeCreditWaiters

def H2ConnCtx.applyInitialWindow (ctx : H2ConnCtx) (newWindow : Nat) : IO Unit := do
  ctx.credit.atomically do
    let st ← get
    let delta := Int.ofNat newWindow - st.initialWindow
    let streams := st.streams.map fun (id, window) => (id, window + delta)
    set { st with initialWindow := Int.ofNat newWindow, streams := streams }
  ctx.wakeCreditWaiters

def H2ConnCtx.applyClientSettings (ctx : H2ConnCtx)
    (frame : Http.H2.Codec.Frame) : IO Unit := do
  match Http.H2.Codec.Settings.decode frame with
  | .error error =>
      ctx.shared.recordFailure
        s!"h2 peer connection {ctx.connId}: invalid client settings: {reprStr error}"
  | .ok settings =>
      for setting in settings do
        match setting.id with
        | .initialWindowSize => ctx.applyInitialWindow setting.value.toNat
        | _ => pure ()

def H2ConnCtx.markStreamReset (ctx : H2ConnCtx) (streamId : UInt32) : IO Unit := do
  let (waiters, resetCells) ← ctx.credit.atomically do
    let st ← get
    let pairs := st.resetWaiters.toList.partition (fun pair => pair.1 == streamId)
    set { st with resetStreams := streamId :: st.resetStreams,
                  waiters := #[],
                  resetWaiters := pairs.2.toArray }
    pure (st.waiters, pairs.1)
  for cell in waiters do
    LeanIn.Task.Join.resolveFirst cell ctx.peerPush ()
  for (_, cell) in resetCells do
    LeanIn.Task.Join.resolveFirst cell ctx.peerPush ()

partial def H2ConnCtx.awaitStreamReset (ctx : H2ConnCtx) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let cell? ← ioAsync do
    ctx.credit.atomically do
      let st ← get
      if st.closed || st.resetStreams.contains streamId then
        pure none
      else
        let cell ← LeanIn.Task.Join.new (α := Unit)
        set { st with resetWaiters := st.resetWaiters.push (streamId, cell) }
        pure (some cell)
  match cell? with
  | none => pure ()
  | some cell =>
      let _ ← awaitJoinE cell
      ctx.awaitStreamReset streamId

inductive CreditDecision where
  | send
  | cancelled
  | wait (cell : LeanIn.Task.Join Unit)

partial def H2ConnCtx.sendDataCredit (ctx : H2ConnCtx) (streamId : UInt32)
    (bytes : ByteArray) (endStream : Bool := false) (onWait : IO Unit := pure ()) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let decision : CreditDecision ← ioAsync do
    ctx.credit.atomically do
      let st ← get
      if st.closed || st.resetStreams.contains streamId then
        pure .cancelled
      else
        let need := Int.ofNat bytes.size
        let streamWindow := streamWindowOf st streamId
        if st.connWindow < need || streamWindow < need then
          let cell ← LeanIn.Task.Join.new (α := Unit)
          set { st with waiters := st.waiters.push cell }
          pure (.wait cell)
        else
          set { st with connWindow := st.connWindow - need,
                         streams := setStreamWindow st.streams streamId
                           (streamWindow - need) }
          pure .send
  match decision with
  | .cancelled => pure false
  | .wait cell =>
      ioAsync onWait
      let _ ← awaitJoinE cell
      ctx.sendDataCredit streamId bytes endStream
  | .send =>
      ctx.enqueue {
        frameType := .data
        flags := if endStream then Http.H2.Codec.Flags.endStream
                 else Http.H2.Codec.Flags.none
        streamId := streamId
        payload := bytes }
      pure true

def H2ConnCtx.sendHeaders (ctx : H2ConnCtx) (streamId : UInt32)
    (extra : Array (String × String) := #[]) (endStream : Bool := false)
    (status : String := "200") : LeanIn.Task.EAsync IO.Error Unit := do
  let fields :=
    #[({ name := ":status".toUTF8, value := status.toUTF8 } :
        Http.H2.Codec.Hpack.HeaderField)]
      ++ extra.map fun (name, value) =>
        ({ name := name.toUTF8, value := value.toUTF8 } :
          Http.H2.Codec.Hpack.HeaderField)
  let block := (Http.H2.Codec.Hpack.encodeHeaderList fields
      Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
  let flags :=
    if endStream then
      Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
        Http.H2.Codec.Flags.endStream
    else Http.H2.Codec.Flags.endHeaders
  ctx.enqueue {
    frameType := .headers
    flags := flags
    streamId := streamId
    payload := block }

def H2ConnCtx.sendTrailers (ctx : H2ConnCtx) (streamId : UInt32)
    (fields : Array (String × String)) : LeanIn.Task.EAsync IO.Error Unit := do
  let hpackFields := fields.map fun (name, value) =>
    ({ name := name.toUTF8, value := value.toUTF8 } : Http.H2.Codec.Hpack.HeaderField)
  let block := (Http.H2.Codec.Hpack.encodeHeaderList hpackFields
      Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
  ctx.enqueue {
    frameType := .headers
    flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
      Http.H2.Codec.Flags.endStream
    streamId := streamId
    payload := block }

def H2ConnCtx.sendRstStream (ctx : H2ConnCtx) (streamId : UInt32)
    (code : UInt32) : LeanIn.Task.EAsync IO.Error Unit := do
  let payload := ByteArray.mk
    #[(code >>> 24).toUInt8, (code >>> 16).toUInt8, (code >>> 8).toUInt8,
      code.toUInt8]
  ctx.enqueue {
    frameType := .rstStream
    flags := Http.H2.Codec.Flags.none
    streamId := streamId
    payload := payload }

def H2ConnCtx.sendGoAway (ctx : H2ConnCtx) (lastStreamId : UInt32)
    (errorCode : UInt32) : LeanIn.Task.EAsync IO.Error Unit := do
  ctx.enqueue {
    frameType := .goAway
    flags := Http.H2.Codec.Flags.none
    streamId := 0
    payload := h2U32Bytes (lastStreamId &&& 0x7fffffff) ++ h2U32Bytes errorCode }

def H2ConnCtx.closeConnResources (ctx : H2ConnCtx) : IO Unit := do
  let (waiter?, items) ← ctx.writerState.atomically do
    let st ← get
    set { st with closed := true, waiter? := none, queue := #[] }
    pure (st.waiter?, st.queue)
  match waiter? with
  | some cell => LeanIn.Task.Join.resolveFirst cell ctx.peerPush ()
  | none => pure ()
  for item in items do
    LeanIn.Task.Join.resolveFirst item.done ctx.peerPush ()
  let (waiters, resetWaiters) ← ctx.credit.atomically do
    let st ← get
    set { st with closed := true, waiters := #[], resetWaiters := #[] }
    pure (st.waiters, st.resetWaiters)
  for cell in waiters do
    LeanIn.Task.Join.resolveFirst cell ctx.peerPush ()
  for (_, cell) in resetWaiters do
    LeanIn.Task.Join.resolveFirst cell ctx.peerPush ()

def H2ConnCtx.closeAbrupt (ctx : H2ConnCtx) : IO Unit := do
  ctx.closeConnResources
  try LeanIn.Runtime.Io.close ctx.conn catch _ => pure ()
  ctx.shared.recordClose ctx.connId

structure UpdateWaiter where
  targetRef : IO.Ref (Option UInt32)
  targetCount : Nat
  increment? : Option Nat
  count : Std.Mutex Nat
  signal : Signal

def UpdateWaiter.new (targetCount : Nat) (increment? : Option Nat := none) :
    IO UpdateWaiter := do
  pure { targetRef := ← IO.mkRef (none : Option UInt32)
         targetCount := targetCount
         increment? := increment?
         count := ← Std.Mutex.new (0 : Nat)
         signal := ← Signal.new }

def UpdateWaiter.setTarget (waiter : UpdateWaiter) (streamId : UInt32) : IO Unit :=
  waiter.targetRef.set (some streamId)

def UpdateWaiter.onClientFrame (waiter : UpdateWaiter) (push : Push)
    (record : H2FrameRecord) : LeanIn.Task.EAsync IO.Error Unit := do
  if record.direction == "client" && record.kind == "WINDOW_UPDATE"
      && (match waiter.increment?, record.increment? with
          | none, some _ => true
          | some expected, some actual => expected == actual
          | _, _ => false) then do
    let target? ← ioAsync waiter.targetRef.get
    if target? == some record.streamId then do
      let reached ← ioAsync (waiter.count.atomically do
        let current ← get
        let next := current + 1
        set next
        pure (next == waiter.targetCount))
      if reached then
        ioAsync (Signal.resolve waiter.signal push)
  pure ()

def UpdateWaiter.await (waiter : UpdateWaiter) : LeanIn.Task.Async Unit :=
  Signal.await waiter.signal

/-! ### Peer frame reader and connection loop -/

partial def h2RecvMore (ctx : H2ConnCtx) : LeanIn.Task.EAsync IO.Error Bool := do
  let outcome : Option (Option ByteArray) ←
    try
      let got? ← LeanIn.Runtime.Conn.recv ctx.conn ctx.hooks 65536
      pure (some got?)
    catch _ => pure none
  match outcome with
  | none => pure false
  | some none => pure false
  | some (some bytes) =>
      if bytes.isEmpty then
        h2RecvMore ctx
      else do
        ioAsync do
          let buffer ← ctx.buf.get
          ctx.buf.set (buffer ++ bytes)
        pure true

partial def h2ReadFrame? (ctx : H2ConnCtx) :
    LeanIn.Task.EAsync IO.Error (Option Http.H2.Codec.Frame) := do
  let buffer ← ioAsync (ctx.buf.get)
  match Http.H2.Codec.decode buffer 0 Http.H2.Codec.defaultMaxFrameSize with
  | .ok (frame, consumed) =>
      ioAsync (ctx.buf.set (buffer.extract consumed buffer.size))
      pure (some frame)
  | .error .incompleteHeader =>
      let more ← h2RecvMore ctx
      if more then h2ReadFrame? ctx
      else
        if buffer.isEmpty then
          pure none
        else do
          ioAsync (ctx.shared.recordFailure
            s!"h2 peer connection {ctx.connId}: truncated frame header at end of stream")
          pure none
  | .error (.incompletePayload _ _) =>
      let more ← h2RecvMore ctx
      if more then h2ReadFrame? ctx
      else do
        ioAsync (ctx.shared.recordFailure
          s!"h2 peer connection {ctx.connId}: truncated frame payload at end of stream")
        pure none
  | .error error => do
      ioAsync (ctx.shared.recordFailure
        s!"h2 peer connection {ctx.connId}: frame decode failed: {reprStr error}")
      pure none

partial def h2ReadAtLeast (ctx : H2ConnCtx) (count : Nat) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let buffer ← ioAsync (ctx.buf.get)
  if buffer.size >= count then
    pure true
  else
    let more ← h2RecvMore ctx
    if more then h2ReadAtLeast ctx count else pure false

partial def h2ReadPreface (ctx : H2ConnCtx) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let enough ← h2ReadAtLeast ctx 24
  if !enough then pure false
  else do
    let buffer ← ioAsync (ctx.buf.get)
    if buffer.extract 0 24 == Http.H2.connectionPreface then do
      ioAsync (ctx.buf.set (buffer.extract 24 buffer.size))
      pure true
    else do
      ioAsync (ctx.shared.recordFailure
        s!"h2 peer connection {ctx.connId}: client preface did not match the h2c preface")
      pure false

partial def h2FrameLoop (ctx : H2ConnCtx) (behavior : H2Behavior) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← h2ReadFrame? ctx with
  | none =>
      ioAsync (ctx.closeConnResources)
      ioAsync (ctx.shared.recordClose ctx.connId)
  | some frame => do
      ioAsync (ctx.recordFrame "client" frame)
      let record := h2FrameRecordOf ctx.connId "client" frame
      if frame.frameType == .settings
          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then do
        ioAsync (ctx.applyClientSettings frame)
        let _ ← ctx.enqueue Http.H2.Codec.Settings.ackFrame
        pure ()
      else if frame.frameType == .ping
          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then do
        let _ ← ctx.enqueue {
          frameType := .ping
          flags := Http.H2.Codec.Flags.ack
          streamId := 0
          payload := frame.payload }
        pure ()
      else if frame.frameType == .windowUpdate then do
        match record.increment? with
        | some increment => ioAsync (ctx.applyWindowUpdate frame.streamId increment)
        | none => pure ()
      else if frame.frameType == .rstStream then do
        ioAsync (ctx.markStreamReset frame.streamId)
      else if frame.frameType == .headers then do
        ioAsync (ctx.openStreamCredit frame.streamId)
        match h2RequestOf ctx.connId frame with
        | some request =>
            ioAsync (ctx.shared.recordRequest request)
            let _ ← LeanIn.Task.MonadAsync.spawn do
              try
                behavior.onStream ctx frame.streamId request
              catch error =>
                ioAsync (ctx.shared.recordFailure
                  s!"h2 peer connection {ctx.connId}: stream handler failed: {error}")
        | none => pure ()
      else pure ()
      match behavior.onClientFrame with
      | some onClientFrame => onClientFrame ctx frame record
      | none => pure ()
      h2FrameLoop ctx behavior

partial def h2ConnectionMain (peerPush : Push) (shared : H2PeerShared)
    (behavior : H2Behavior) (connId : Nat) (conn : LeanIn.Runtime.Conn)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  try
    let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
    let writerState ← ioAsync (Std.Mutex.new ({} : WriterState))
    let credit ← ioAsync (Std.Mutex.new ({
      connWindow := Int.ofNat Http.H2.defaultInitialWindowSize
      initialWindow := Int.ofNat Http.H2.defaultInitialWindowSize
      streams := []
      resetStreams := []
      waiters := #[]
      resetWaiters := #[]
      closed := false } : CreditState))
    let ctx : H2ConnCtx := {
      connId := connId, conn := conn, hooks := hooks, shared := shared, buf := buf
      peerPush := peerPush, writerState := writerState, credit := credit
      recordPayloads := behavior.recordPayloads }
    let _ ← LeanIn.Task.MonadAsync.spawn (h2WriterLoop ctx)
    let enough ← h2ReadAtLeast ctx 4
    if !enough then
      ioAsync (ctx.closeConnResources)
      ioAsync (shared.recordClose connId)
    else do
      let buffer ← ioAsync (ctx.buf.get)
      if buffer.extract 0 4 == "PRI ".toUTF8 then do
        let prefaceOk ← h2ReadPreface ctx
        if !prefaceOk then
          ioAsync (ctx.closeConnResources)
          ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
          ioAsync (shared.recordClose connId)
        else do
          ioAsync (ctx.recordRaw {
            connId := ctx.connId
            direction := "client"
            kind := "PREFACE"
            streamId := 0
            payload := Http.H2.connectionPreface })
          match ← h2ReadFrame? ctx with
          | none =>
              ioAsync (ctx.closeConnResources)
              ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
              ioAsync (shared.recordClose connId)
          | some settingsFrame =>
              ioAsync (ctx.recordFrame "client" settingsFrame)
              if settingsFrame.frameType != .settings
                  || Http.H2.Codec.Flags.has settingsFrame.flags Http.H2.Codec.Flags.ack then
                ioAsync (shared.recordFailure
                  s!"h2 peer connection {connId}: first client frame was not SETTINGS")
                ioAsync (ctx.closeConnResources)
                ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                ioAsync (shared.recordClose connId)
              else do
                ioAsync (ctx.applyClientSettings settingsFrame)
                match Http.H2.Codec.Settings.frame behavior.settings with
                | .error error =>
                    ioAsync (shared.recordFailure
                      s!"h2 peer connection {connId}: invalid server settings: {reprStr error}")
                    ioAsync (ctx.closeConnResources)
                    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                    ioAsync (shared.recordClose connId)
                | .ok serverSettingsFrame => do
                    let _ ← ctx.enqueue serverSettingsFrame
                    let _ ← ctx.enqueue Http.H2.Codec.Settings.ackFrame
                    h2FrameLoop ctx behavior
      else
        ioAsync (shared.recordFailure
          s!"h2 peer connection {connId}: client did not send the h2c preface")
        ioAsync (ctx.closeConnResources)
        ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
        ioAsync (shared.recordClose connId)
  catch error => do
    ioAsync (shared.recordFailure
      s!"h2 peer connection {connId} failed: {error}")
    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
    ioAsync (shared.recordClose connId)

partial def h2AcceptLoop (peerPush : Push) (shared : H2PeerShared)
    (behavior : H2Behavior) (listener : LeanIn.Runtime.Listener)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ←
    try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn => do
      let connId ← ioAsync (shared.nextConnId)
      ioAsync (shared.appendEvent s!"accept {connId}")
      let _ ← LeanIn.Task.MonadAsync.spawn
        (h2ConnectionMain peerPush shared behavior connId conn hooks)
      h2AcceptLoop peerPush shared behavior listener hooks

def h2PeerProgram (peerPush : Push) (shared : H2PeerShared) (behavior : H2Behavior)
    (stopCell : LeanIn.Task.Join Unit) : LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  let port :=
    match address with
    | .v4 bound => bound.port.toNat
    | .v6 bound => bound.port.toNat
  ioAsync (shared.ready.publish (.ok port))
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let acceptHandle ← LeanIn.Task.MonadAsync.spawn
    (h2AcceptLoop peerPush shared behavior listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  ioAsync (try LeanIn.Runtime.Listener.close listener catch _ => pure ())
  let _ ← try
    LeanIn.Task.MonadAwait.await acceptHandle
  catch _ => pure ()
  pure ()

def h2PeerThreadMain (ready : Ready) (shared : H2PeerShared) (behavior : H2Behavior)
    (stopCell : LeanIn.Task.Join Unit) : IO Unit := do
  try
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let peerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let peerPush := LeanIn.Runtime.sharedPush peerExecutor
      shared.pushRef.atomically do
        set (some peerPush)
      let outcome ← LeanIn.Runtime.runOn lp peerExecutor
        (h2PeerProgram peerPush shared behavior stopCell)
      match outcome with
      | .ok () => pure ()
      | .error error =>
          shared.recordFailure s!"h2 peer program failed: {error}"
  catch error => do
    ready.publish (.error (toString error))
    shared.recordFailure s!"h2 peer thread failed: {error}"

def startH2Peer (clientPush : Push) (behavior : H2Behavior) : IO H2Peer := do
  let ready ← Ready.new
  let accepts ← Std.Mutex.new (0 : Nat)
  let frames ← Std.Mutex.new ([] : List H2FrameRecord)
  let requests ← Std.Mutex.new ([] : List H2RequestRecord)
  let events ← Std.Mutex.new (#[] : Array String)
  let closeState ← Std.Mutex.new ({} : CloseState)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option Push)
  let shared : H2PeerShared := {
    clientPush := clientPush
    accepts := accepts
    frames := frames
    requests := requests
    events := events
    closeState := closeState
    failure := failure
    ready := ready
    pushRef := pushRef }
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let thread ← IO.asTask (h2PeerThreadMain ready shared behavior stopCell)
    _root_.Task.Priority.dedicated
  match ← Ready.wait ready with
  | .ok port => do
      let stopped ← Std.Mutex.new (false : Bool)
      pure { port := port, shared := shared, stopCell := stopCell,
             thread := thread, stopped := stopped }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the check-owned h2c peer failed to start: {detail}")

def H2Peer.acceptsCount (peer : H2Peer) : IO Nat :=
  peer.shared.accepts.atomically do pure (← get)

def H2Peer.framesSnapshot (peer : H2Peer) : IO (Array H2FrameRecord) :=
  peer.shared.frames.atomically do pure (← get).reverse.toArray

def H2Peer.requestsSnapshot (peer : H2Peer) : IO (Array H2RequestRecord) :=
  peer.shared.requests.atomically do pure (← get).reverse.toArray

def H2Peer.eventsSnapshot (peer : H2Peer) : IO (Array String) :=
  peer.shared.events.atomically do pure (← get)

def H2Peer.closesSnapshot (peer : H2Peer) : IO (Array Nat) :=
  peer.shared.closeState.atomically do pure (← get).closed

def H2Peer.failureText? (peer : H2Peer) : IO (Option String) :=
  peer.shared.failure.atomically do pure (← get)

def H2Peer.release (peer : H2Peer) (gate : Gate) : IO Unit := do
  let push ← peer.shared.push
  Gate.resolve gate push

def H2Peer.wantCloses (peer : H2Peer) (count : Nat) :
    IO (Option (LeanIn.Task.Join Unit)) := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let needed ← peer.shared.closeState.atomically do
    let state ← get
    if state.closed.size >= count then pure false
    else do
      set { state with waiters := state.waiters.push (count, cell) }
      pure true
  if needed then pure (some cell) else pure none

def H2Peer.awaitCloses (peer : H2Peer) (count : Nat) : LeanIn.Task.Async Unit := do
  match ← LeanIn.Task.Async.ofIO (peer.wantCloses count) with
  | none => pure ()
  | some cell => awaitJoinCell cell

def H2Peer.stop (peer : H2Peer) : IO (Except IO.Error Unit) := do
  let first ← peer.stopped.atomically do
    let already ← get
    if already then pure false
    else do
      set true
      pure true
  if first then
    let push ← peer.shared.push
    LeanIn.Task.Join.resolveFirst peer.stopCell push ()
    pure ()
  IO.wait peer.thread

def withH2PeerFailures (clientPush : Push)
    (behavior : H2Behavior) (label : String)
    (body : H2Peer → IO (List String)) : IO (List String) := do
  let started : Except String H2Peer ←
    try pure (.ok (← startH2Peer clientPush behavior))
    catch error => pure (.error (toString error))
  match started with
  | .error detail => pure [s!"{label}: starting the check-owned h2c peer failed: {detail}"]
  | .ok peer => do
      let failures ←
        try body peer
        catch error => pure [s!"{label}: the scenario threw: {error}"]
      let stopOutcome ←
        try peer.stop
        catch error => pure (.error (.userError (toString error)))
      let peerFailure? ← peer.failureText?
      pure (failures
        ++ (match stopOutcome with
            | .error error => [s!"{label}: the h2c peer failed during teardown: {error}"]
            | .ok () => [])
        ++ (match peerFailure? with
            | some detail => [s!"{label}: the h2c peer recorded a failure: {detail}"]
            | none => []))

/-! ## Executor, config and frame inspection helpers -/

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def defaultBodyBound : Nat := 16 * 1024 * 1024

def makeStandaloneConfig (port : Nat)
    (protocol : Http.Protocol.Preference := .http2)
    (maxBodyBytes : Nat := defaultBodyBound)
    (drainDeadlineMs : Nat := 5000)
    (retryMaxAttempts : Nat := 3) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError "the loopback URL has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := protocol
          retry := { maxAttempts := retryMaxAttempts }
          maxBodyBytes := maxBodyBytes }
        maxConnections := 1
        pendingLimit := 64
        drainDeadlineMs := drainDeadlineMs }

def freshControlsWithClock {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls × LeanIn.Runtime.HarnessClock) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  let controls : IO TransportLeanin.Controls :=
    TransportLeanin.Controls.withoutStop hooks clock
  pure (controls, hc)

def yieldOneRound : LeanIn.Task.Async Unit := do
  let task ← LeanIn.Task.Async.spawn (pure () : LeanIn.Task.Async Unit)
  LeanIn.Task.Async.await task

partial def advanceHarnessPending (hc : LeanIn.Runtime.HarnessClock)
    (advances quiet : Nat) : LeanIn.Task.Async Unit := do
  if advances == 0 then
    pure ()
  else do
    yieldOneRound
    let pending ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.pending hc)
    if pending > 0 then do
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.advance hc)
      advanceHarnessPending hc (advances - 1) 16
    else if quiet > 0 then
      advanceHarnessPending hc advances (quiet - 1)
    else
      pure ()

partial def awaitHarnessPending (hc : LeanIn.Runtime.HarnessClock) (fuel : Nat) :
    LeanIn.Task.Async Unit := do
  if fuel == 0 then pure ()
  else
    let pending ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.pending hc)
    if pending > 0 then pure ()
    else do
      yieldOneRound
      awaitHarnessPending hc (fuel - 1)

def makeClientConfig
    (protocol : Http.Protocol.Preference := .http2)
    (maxBodyBytes : Nat := defaultBodyBound)
    (pendingLimit : Nat := 64) :
    TransportLeanin.Client.Config :=
  { connection := { protocol := protocol }
    maxBodyBytes := maxBodyBytes
    maxConnections := 1
    pendingLimit := pendingLimit
    pool := none }

def mkHeadersIO (pairs : List (String × String)) : IO (Array Header) := do
  pairs.toArray.mapM fun (name, value) => do
    match Header.of? name value with
    | .ok header => pure header
    | .error error =>
        throw (IO.userError s!"invalid header {name}: {reprStr error}")

def makeRequestIO (port : Nat) (path : String)
    (headers : List (String × String) := []) : IO Request := do
  let headerArray ← mkHeadersIO headers
  pure { method := .get
         url := { scheme := "http", host := "127.0.0.1", port := some port, path := path }
         headers := headerArray }

def getRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def runUnpinnedIO {α : Type} (push : Push)
    (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _ ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def serverFramesFor (frames : Array H2FrameRecord) (streamId : UInt32) :
    List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "server" && frame.streamId == streamId

def clientFrameIndex? (frames : Array H2FrameRecord)
    (pred : H2FrameRecord → Bool) : Option Nat :=
  let indexed := frames.toList.zip (List.range frames.size)
  (indexed.find? fun (frame, _) => pred frame).map fun (_, index) => index

def framesAfterIndex (frames : Array H2FrameRecord) (index : Nat) :
    List H2FrameRecord :=
  frames.toList.zip (List.range frames.size)
    |>.filterMap fun (frame, i) => if i > index then some frame else none

def clientRsts (frames : Array H2FrameRecord) : List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.kind == "RST_STREAM"

def clientWindowUpdates (frames : Array H2FrameRecord) (streamId : UInt32) :
    List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.kind == "WINDOW_UPDATE"
      && frame.streamId == streamId

def clientConnWindowUpdates (frames : Array H2FrameRecord) :
    List H2FrameRecord :=
  clientWindowUpdates frames 0

def serverDataOctetsFor (frames : Array H2FrameRecord) (streamId : UInt32) : Nat :=
  (frames.toList.filter fun frame =>
    frame.direction == "server" && frame.kind == "DATA"
      && frame.streamId == streamId).foldl (fun acc frame => acc + frame.payloadSize) 0

def clientFrames (frames : Array H2FrameRecord) : List H2FrameRecord :=
  frames.toList.filter fun frame => frame.direction == "client"

def clientFrameBytes (frames : Array H2FrameRecord) : Nat :=
  (clientFrames frames).foldl (fun acc frame => acc + frame.payload.size) 0

def requestForPath? (requests : Array H2RequestRecord) (path : String) :
    Option H2RequestRecord :=
  requests.find? fun request => request.path == path

def requestField? (request : H2RequestRecord) (name : String) : Option String :=
  request.fields.findSome? fun (fieldName, value) =>
    if fieldName.toLower == name.toLower then some value else none

def requestOfHandle? (requests : Array H2RequestRecord) (handle : StreamHandle) :
    LeanIn.Task.Async (Option H2RequestRecord) := do
  let id? ← StreamHandle.streamId? handle
  match id? with
  | .ok (some id) =>
      pure (requests.find? fun request => request.streamId == id)
  | _ => pure none

def streamIdFromHandle (label : String) (handle : StreamHandle)
    (failRef : Std.Mutex (List String)) : LeanIn.Task.Async (Option UInt32) := do
  let out ← StreamHandle.streamId? handle
  match out with
  | .ok (some id) => pure (some id)
  | .ok none =>
      noteFailures failRef [s!"{label}: StreamHandle.streamId? returned none"]
      pure none
  | .error failure =>
      noteFailures failRef
        [s!"{label}: StreamHandle.streamId? failed: {describeFailure failure}"]
      pure none

def checkSingleRstFor (label : String) (frames : Array H2FrameRecord)
    (streamId : UInt32) (code : UInt32) : List String :=
  let rsts := clientRsts frames
  let matching := rsts.filter fun frame => frame.streamId == streamId
  let others := rsts.filter fun frame => frame.streamId != streamId
  (if matching.length == 1 then []
   else [s!"{label}: expected exactly one client RST_STREAM for stream {streamId}, got {matching.length} (all RST frames: {reprStr (rsts.map fun f => (f.streamId, f.errorCode?))})"])
  ++ (if matching.all (fun frame => frame.errorCode? == some code) then []
      else [s!"{label}: expected RST_STREAM error code {code} for stream {streamId}, got {reprStr (matching.map fun frame => frame.errorCode?)}"])
  ++ (if others.isEmpty then []
      else [s!"{label}: expected no client RST_STREAM for other streams, got {reprStr (others.map fun frame => (frame.streamId, frame.errorCode?))}"])

def checkRstForStream (label : String) (frames : Array H2FrameRecord)
    (streamId : UInt32) (code : UInt32) : List String :=
  let rsts := clientRsts frames
  let matching := rsts.filter fun frame => frame.streamId == streamId
  (if matching.length == 1 then []
   else [s!"{label}: expected exactly one client RST_STREAM for stream {streamId}, got {matching.length} (all RST frames: {reprStr (rsts.map fun f => (f.streamId, f.errorCode?))})"])
  ++ (if matching.all (fun frame => frame.errorCode? == some code) then []
      else [s!"{label}: expected RST_STREAM error code {code} for stream {streamId}, got {reprStr (matching.map fun frame => frame.errorCode?)}"])

def checkNoLateServerFrames (label : String) (frames : Array H2FrameRecord)
    (streamId : UInt32) : List String :=
  match clientFrameIndex? frames (fun frame =>
      frame.direction == "client" && frame.kind == "RST_STREAM"
        && frame.streamId == streamId) with
  | none => [s!"{label}: peer observed no client RST_STREAM for stream {streamId}"]
  | some index =>
      let late := (framesAfterIndex frames index).filter fun frame =>
        frame.direction == "server" && frame.streamId == streamId
          && (frame.kind == "DATA" || frame.kind == "HEADERS")
      if late.isEmpty then []
      else [s!"{label}: peer observed late server frames after RST_STREAM for stream {streamId}: {reprStr (late.map fun frame => frame.kind)}"]

def checkNoClientRsts (label : String) (frames : Array H2FrameRecord) : List String :=
  let rsts := clientRsts frames
  if rsts.isEmpty then []
  else [s!"{label}: expected no client RST_STREAM, got {reprStr (rsts.map fun f => (f.streamId, f.errorCode?))}"]

def checkNoRequestBodies (label : String) (frames : Array H2FrameRecord) : List String :=
  let dataFrames := (clientFrames frames).filter fun frame => frame.kind == "DATA"
  if dataFrames.isEmpty then []
  else [s!"{label}: expected no client DATA frames (bodyless request), got {dataFrames.length}"]

def h2CloseEventsOk (events : Array String) (oldConn newConn : Nat) : Bool :=
  let closeTag := s!"close {oldConn}"
  let acceptTag := s!"accept {newConn}"
  let list := events.toList
  match list.findIdx? (fun entry => entry == closeTag),
      list.findIdx? (fun entry => entry == acceptTag) with
  | some closeIdx, some acceptIdx => closeIdx < acceptIdx
  | _, _ => false
/-! ## Row 1 — default retaining control -/

def row1HeadersFirst : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "r1-first")]

def row1HeadersSecond : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "r1-second")]

def row1TrailersFirst : List (String × String) :=
  [("x-checksum", "r1-sum"), ("x-tail", "done")]

def row1TrailersSecond : List (String × String) :=
  [("x-tail", "second")]

def row1Behavior (gateFirst gateSecond : Gate) : H2Behavior := {
  onStream := fun ctx id req => do
    match req.path with
    | "/r1-first" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "r1-first")] false "200"
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateFirst)
        let _ ← ctx.sendDataCredit id "alpha".toUTF8
        let _ ← ctx.sendDataCredit id ByteArray.empty
        let _ ← ctx.sendDataCredit id "beta".toUTF8
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateSecond)
        let _ ← ctx.sendTrailers id #[("x-checksum", "r1-sum"), ("x-tail", "done")]
        pure ()
    | "/r1-second" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "r1-second")] false "200"
        let _ ← ctx.sendDataCredit id "second-body".toUTF8
        let _ ← ctx.sendTrailers id #[("x-tail", "second")]
        pure ()
    | _ => pure () }

def runDefaultRetainingControl : IO Bool := do
  let label := "http2nr-default-retaining-control"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let gateFirst ← Gate.new
      let gateSecond ← Gate.new
      let behavior := row1Behavior gateFirst gateSecond
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let before ← LeanIn.Task.Async.ofIO readRssKbStrict
              let openOut ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/r1-first") .streaming (options := {})
              match openOut with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← TransportLeanin.Client.StreamHandle.next?
                    handle
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} head" headOut 200 row1HeadersFirst)
                  let _ ← LeanIn.Task.Async.ofIO (peer.release gateFirst)
                  let dataOne ← TransportLeanin.Client.StreamHandle.next? handle
                  let dataTwo ← TransportLeanin.Client.StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    ((expectDataEvent s!"{label} data one" dataOne "alpha".toUTF8)
                     ++ (expectDataEvent s!"{label} data two" dataTwo "beta".toUTF8))
                  let _ ← LeanIn.Task.Async.ofIO (peer.release gateSecond)
                  let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
                  let _ ← noteFailures failRef
                    ((expectTrailersEvent s!"{label} trailers" trailersOut
                        row1TrailersFirst)
                     ++ (expectEndEvent s!"{label} end" endOut)
                     ++ (expectNextNone s!"{label} after end" noneOut)
                     ++ (expectAwaitRetained s!"{label} await" 200
                          row1HeadersFirst "alphabeta".toUTF8 row1TrailersFirst
                          awaitOut))
                  -- A second default streaming request reuses the same connection.
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/r1-second") .streaming (options := {}) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} second openStream failed: {describeFailure failure}"]
                  | .ok secondHandle => do
                      let secondHead ← TransportLeanin.Client.StreamHandle.next?
                        secondHandle
                      let secondData ← TransportLeanin.Client.StreamHandle.next?
                        secondHandle
                      let secondTrailers ←
                        TransportLeanin.Client.StreamHandle.next? secondHandle
                      let secondEnd ← TransportLeanin.Client.StreamHandle.next?
                        secondHandle
                      let secondNone ← TransportLeanin.Client.StreamHandle.next?
                        secondHandle
                      let secondAwait ← TransportLeanin.Client.StreamHandle.await
                        secondHandle
                      let _ ← noteFailures failRef
                        ((expectHeadEvent s!"{label} second head" secondHead 200
                            row1HeadersSecond)
                         ++ (expectDataEvent s!"{label} second data" secondData
                              "second-body".toUTF8)
                         ++ (expectTrailersEvent s!"{label} second trailers"
                              secondTrailers row1TrailersSecond)
                         ++ (expectEndEvent s!"{label} second end" secondEnd)
                         ++ (expectNextNone s!"{label} second after end" secondNone)
                         ++ (expectAwaitRetained s!"{label} second await" 200
                              row1HeadersSecond "second-body".toUTF8
                              row1TrailersSecond secondAwait))
              let after ← LeanIn.Task.Async.ofIO readRssKbStrict
              LeanIn.Task.Async.ofIO do
                match before, after with
                | .ok b, .ok a =>
                    printEvidence label
                      s!"retaining_control_rss_before_kib={b} rss_after_kib={a} rss_delta_kib={a - b}"
                | .error detail, _ =>
                    printEvidence label s!"rss_before_unreadable={detail}"
                | _, .error detail =>
                    printEvidence label s!"rss_after_unreadable={detail}"
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) =>
                     [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err =>
                     [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let accepts ← peer.acceptsCount
        let requests ← peer.requestsSnapshot
        let frames ← peer.framesSnapshot
        let paths := requests.toList.map fun request => request.path
        let connIds := requests.toList.map fun request => request.connId
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if paths == ["/r1-first", "/r1-second"] then []
              else [s!"{label}: expected requests [/r1-first, /r1-second], got {reprStr paths}"])
          ++ (if connIds == [0, 0] then []
              else [s!"{label}: expected both requests on connection 0, got {reprStr connIds}"])
          ++ checkNoClientRsts label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row 2 — event order, no retention, bounded RSS and empty trailer omission -/

def row2LargeChunkCount : Nat := 512
def row2LargeChunkSize : Nat := 16384
def row2LargeSeed : Nat := 17

def row2HeadersLarge : List (String × String) :=
  [("content-type", "application/octet-stream"), ("x-stream-id", "r2-large")]

def row2HeadersEmpty : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "r2-empty-trailer")]

def row2Trailers : List (String × String) :=
  [("x-checksum", "r2-sum"), ("x-tail", "r2-done")]

def row2Behavior (chunks : Array ByteArray) : H2Behavior := {
  onStream := fun ctx id req => do
    match req.path with
    | "/r2-large" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("x-stream-id", "r2-large")] false "200"
        let mut kept := true
        for index in [:row2LargeChunkCount] do
          if kept then do
            if index == 100 || index == 300 then do
              let ok ← ctx.sendDataCredit id ByteArray.empty
              if !ok then kept := false
            if kept then do
              match chunks[index]? with
              | some chunk =>
                  let ok ← ctx.sendDataCredit id chunk
                  if !ok then kept := false
              | none => pure ()
        if kept then do
          let _ ← ctx.sendTrailers id #[("x-checksum", "r2-sum"), ("x-tail", "r2-done")]
          pure ()
    | "/r2-empty-trailer" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "r2-empty-trailer")] false "200"
        let _ ← ctx.sendDataCredit id ByteArray.empty
        let _ ← ctx.sendDataCredit id "small-body".toUTF8
        let _ ← ctx.sendTrailers id #[]
        pure ()
    | _ => pure () }

def runEventOrderNoRetention : IO Bool := do
  let label := "http2nr-event-order-no-retention"
  let chunks := makeChunks row2LargeChunkCount row2LargeChunkSize row2LargeSeed
  let expectedBody := expectedPatternBody row2LargeChunkCount row2LargeChunkSize
    row2LargeSeed
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let behavior := row2Behavior chunks
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let opened ← IO.mkRef false
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let before ← LeanIn.Task.Async.ofIO readRssKbStrict
              let openOut ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/r2-large") .streaming
                (options := { retainBody := false })
              match openOut with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} head" headOut 200 row2HeadersLarge)
                  let mut offset := 0
                  let mut dataFailures : List String := []
                  for index in [:row2LargeChunkCount] do
                    let out ← TransportLeanin.Client.StreamHandle.next? handle
                    let expectedLength := row2LargeChunkSize
                    dataFailures := dataFailures
                      ++ (expectDataSlice s!"{label} data {index}" out expectedBody
                            offset expectedLength)
                    offset := offset + expectedLength
                  let _ ← noteFailures failRef dataFailures
                  let _ ← noteFailures failRef
                    (if offset == expectedBody.size then []
                     else [s!"{label}: expected {expectedBody.size} delivered octets, got {offset}"])
                  let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    ((expectTrailersEvent s!"{label} trailers" trailersOut
                        row2Trailers)
                     ++ (expectEndEvent s!"{label} end" endOut)
                     ++ (expectNextNone s!"{label} after end" noneOut))
                  let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                  let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                  let afterNone ← TransportLeanin.Client.StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    ((expectAwaitCached s!"{label} await" 200 row2HeadersLarge
                        row2Trailers awaitOne awaitTwo)
                     ++ (expectNextNone s!"{label} next? after terminal await" afterNone))
                  let after ← LeanIn.Task.Async.ofIO readRssKbStrict
                  LeanIn.Task.Async.ofIO do
                    match before, after with
                    | .ok b, .ok a => do
                        printEvidence label
                          s!"rss_before_kib={b} rss_after_kib={a} rss_delta_kib={a - b} expected_body_octets={expectedBody.size}"
                        if a <= b + 8192 then pure ()
                        else
                          failRef.atomically do
                            let current ← get
                            set (current ++ [s!"{label}: VmRSS delta {a - b} KiB exceeds the 8192 KiB ceiling (before={b}, after={a})"])
                    | .error detail, _ =>
                        failRef.atomically do
                          let current ← get
                          set (current ++ [s!"{label}: VmRSS before unreadable: {detail}"])
                    | _, .error detail =>
                        failRef.atomically do
                          let current ← get
                          set (current ++ [s!"{label}: VmRSS after unreadable: {detail}"])
                  -- Empty trailer omission on a second non-retaining request.
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/r2-empty-trailer") .streaming
                      (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} empty-trailer openStream failed: {describeFailure failure}"]
                  | .ok emptyHandle => do
                      let h ← TransportLeanin.Client.StreamHandle.next? emptyHandle
                      let d ← TransportLeanin.Client.StreamHandle.next? emptyHandle
                      let eOut ← TransportLeanin.Client.StreamHandle.next? emptyHandle
                      let n ← TransportLeanin.Client.StreamHandle.next? emptyHandle
                      let a ← TransportLeanin.Client.StreamHandle.await emptyHandle
                      let _ ← noteFailures failRef
                        ((expectHeadEvent s!"{label} empty-trailer head" h 200
                            row2HeadersEmpty)
                         ++ (expectDataEvent s!"{label} empty-trailer data" d
                              "small-body".toUTF8)
                         ++ (expectEndEvent s!"{label} empty-trailer end" eOut)
                         ++ (expectNextNone s!"{label} empty-trailer after end" n)
                         ++ (expectAwaitEmptyBody s!"{label} empty-trailer await" 200
                              row2HeadersEmpty [] a))
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) =>
                     [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err =>
                     [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let wasOpened ← opened.get
        if !wasOpened then
          pure driverFailures
        else do
          let frames ← peer.framesSnapshot
          let requests ← peer.requestsSnapshot
          let paths := requests.toList.map fun request => request.path
          pure (driverFailures
            ++ (if paths == ["/r2-large", "/r2-empty-trailer"] then []
                else [s!"{label}: expected requests [/r2-large, /r2-empty-trailer], got {reprStr paths}"])
            ++ checkNoClientRsts label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row 3 — await semantics, cancel, deadline and peer reset -/

def row3ChunkCount : Nat := 5
def row3ChunkSize : Nat := 8192
def row3Seed : Nat := 71

def row3Chunks : Array ByteArray :=
  makeChunks row3ChunkCount row3ChunkSize row3Seed

def row3ExpectedBody : ByteArray :=
  expectedPatternBody row3ChunkCount row3ChunkSize row3Seed

def row3Headers (tag : String) : List (String × String) :=
  [("content-type", "application/octet-stream"), ("x-stream-id", tag)]

def row3Trailers (tag : String) : List (String × String) :=
  [("x-checksum", s!"sum-{tag}"), ("x-tail", tag)]

def row3SendScripted5 (ctx : H2ConnCtx) (id : UInt32) (tag : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
    ("x-stream-id", tag)] false "200"
  let mut kept := true
  for index in [:row3ChunkCount] do
    if kept then do
      match row3Chunks[index]? with
      | some chunk =>
          let ok ← ctx.sendDataCredit id chunk
          if !ok then kept := false
      | none => pure ()
  if kept then
    let _ ← ctx.sendTrailers id #[("x-checksum", s!"sum-{tag}"), ("x-tail", tag)]
    pure ()

def row3SendSimple (ctx : H2ConnCtx) (id : UInt32) (tag : String)
    (pieces : List String) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
    ("x-stream-id", tag)] false "200"
  let mut kept := true
  for piece in pieces do
    if kept then do
      let ok ← ctx.sendDataCredit id piece.toUTF8
      if !ok then kept := false
  if kept then
    let _ ← ctx.sendTrailers id #[("x-checksum", s!"sib-{tag}")]
    pure ()

def row3Behavior (resetGate : Gate) (rstTracker : RstTracker) (clientPush : Push) :
    H2Behavior := {
  onStream := fun ctx id req => do
    match req.path with
    | "/await-direct" => row3SendScripted5 ctx id "await-direct"
    | "/await-partial" => row3SendScripted5 ctx id "await-partial"
    | "/await-consume" => row3SendScripted5 ctx id "await-consume"
    | "/cancel-stream" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("x-stream-id", "cancel-stream")] false "200"
        let _ ← ctx.sendDataCredit id "cancel-one".toUTF8
        ctx.awaitStreamReset id
        pure ()
    | "/cancel-sibling" =>
        row3SendSimple ctx id "cancel-sibling" ["sib-one", "sib-two"]
    | "/deadline-stream" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("x-stream-id", "deadline-stream")] false "200"
        let _ ← ctx.sendDataCredit id "deadline-one".toUTF8
        ctx.awaitStreamReset id
        pure ()
    | "/deadline-sibling" =>
        row3SendSimple ctx id "deadline-sibling" ["dsib-one", "dsib-two"]
    | "/reset-stream" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("x-stream-id", "reset-stream")] false "200"
        let _ ← ctx.sendDataCredit id "reset-one".toUTF8
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await resetGate)
        let _ ← ctx.sendRstStream id 7
        pure ()
    | "/reset-sibling" =>
        row3SendSimple ctx id "reset-sibling" ["rsib-one", "rsib-two"]
    | _ => pure ()
  onClientFrame := some fun _ctx _frame record => do
    if record.direction == "client" && record.kind == "RST_STREAM" then
      ioAsync (RstTracker.record rstTracker record.streamId clientPush)
    pure () }

def expectRow3Sibling (label : String) (tag : String) (pieces : List String)
    (handle : StreamHandle) : LeanIn.Task.Async (List String) := do
  let headers := row3Headers tag
  let trailers := [("x-checksum", s!"sib-{tag}")]
  let headOut ← TransportLeanin.Client.StreamHandle.next? handle
  let mut failures := expectHeadEvent s!"{label} head" headOut 200 headers
  for piece in pieces do
    let out ← TransportLeanin.Client.StreamHandle.next? handle
    failures := failures
      ++ expectDataEvent s!"{label} data {reprStr piece}" out piece.toUTF8
  let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
  let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
  pure (failures
    ++ expectTrailersEvent s!"{label} trailers" trailersOut trailers
    ++ expectEndEvent s!"{label} end" endOut
    ++ expectNextNone s!"{label} after end" noneOut
    ++ expectAwaitEmptyBody s!"{label} await" 200 headers trailers awaitOut)

def runAwaitSemantics : IO Bool := do
  let label := "http2nr-await-semantics"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let resetGate ← Gate.new
      let rstTracker ← RstTracker.new
      let behavior := row3Behavior resetGate rstTracker clientPush
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let opened ← IO.mkRef false
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let openA ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/await-direct") .streaming
                (options := { retainBody := false })
              match openA with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream /await-direct failed: {describeFailure failure}"]
              | .ok handleA => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let headersA := row3Headers "await-direct"
                  let trailersA := row3Trailers "await-direct"
                  -- (a) Direct await without any next?.
                  let awaitAOne ← TransportLeanin.Client.StreamHandle.await handleA
                  let awaitATwo ← TransportLeanin.Client.StreamHandle.await handleA
                  let _ ← noteFailures failRef
                    (expectAwaitCached s!"{label} (a) await" 200 headersA
                      trailersA awaitAOne awaitATwo)
                  -- (b) Partial next? then await.
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/await-partial") .streaming
                      (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} (b) openStream failed: {describeFailure failure}"]
                  | .ok handleB => do
                      let headersB := row3Headers "await-partial"
                      let trailersB := row3Trailers "await-partial"
                      let headB ← TransportLeanin.Client.StreamHandle.next? handleB
                      let d0 ← TransportLeanin.Client.StreamHandle.next? handleB
                      let d1 ← TransportLeanin.Client.StreamHandle.next? handleB
                      let _ ← noteFailures failRef
                        ((expectHeadEvent s!"{label} (b) head" headB 200 headersB)
                         ++ (expectDataSlice s!"{label} (b) data 0" d0
                              row3ExpectedBody 0 row3ChunkSize)
                         ++ (expectDataSlice s!"{label} (b) data 1" d1
                              row3ExpectedBody row3ChunkSize row3ChunkSize))
                      let awaitB ← TransportLeanin.Client.StreamHandle.await handleB
                      let _ ← noteFailures failRef
                        (expectAwaitEmptyBody s!"{label} (b) await" 200 headersB
                          trailersB awaitB)
                  -- (c) Consume to end, then repeated await and next?.
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/await-consume") .streaming
                      (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} (c) openStream failed: {describeFailure failure}"]
                  | .ok handleC => do
                      let headersC := row3Headers "await-consume"
                      let trailersC := row3Trailers "await-consume"
                      let headC ← TransportLeanin.Client.StreamHandle.next? handleC
                      let _ ← noteFailures failRef
                        (expectHeadEvent s!"{label} (c) head" headC 200 headersC)
                      let mut dataFailures : List String := []
                      for index in [:row3ChunkCount] do
                        let out ← TransportLeanin.Client.StreamHandle.next? handleC
                        dataFailures := dataFailures
                          ++ expectDataSlice s!"{label} (c) data {index}" out
                               row3ExpectedBody (index * row3ChunkSize) row3ChunkSize
                      let _ ← noteFailures failRef dataFailures
                      let trailsC ← TransportLeanin.Client.StreamHandle.next? handleC
                      let endC ← TransportLeanin.Client.StreamHandle.next? handleC
                      let noneC ← TransportLeanin.Client.StreamHandle.next? handleC
                      let awaitCOne ← TransportLeanin.Client.StreamHandle.await handleC
                      let awaitCTwo ← TransportLeanin.Client.StreamHandle.await handleC
                      let afterC ← TransportLeanin.Client.StreamHandle.next? handleC
                      let _ ← noteFailures failRef
                        ((expectTrailersEvent s!"{label} (c) trailers" trailsC
                            trailersC)
                         ++ (expectEndEvent s!"{label} (c) end" endC)
                         ++ (expectNextNone s!"{label} (c) after end" noneC)
                         ++ (expectAwaitCached s!"{label} (c) await" 200 headersC
                              trailersC awaitCOne awaitCTwo)
                         ++ (expectNextNone s!"{label} (c) next? after await" afterC))
                  -- (d) Cancel after head and one piece, sibling completes.
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/cancel-stream") .streaming
                      (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} (d) openStream failed: {describeFailure failure}"]
                  | .ok cancelHandle => do
                      let keyCancelled := isCancelledFailure
                      let headersD := row3Headers "cancel-stream"
                      let headD ← TransportLeanin.Client.StreamHandle.next? cancelHandle
                      let dataD ← TransportLeanin.Client.StreamHandle.next? cancelHandle
                      let _ ← noteFailures failRef
                        ((expectHeadEvent s!"{label} (d) head" headD 200 headersD)
                         ++ (expectDataEvent s!"{label} (d) first data" dataD
                              "cancel-one".toUTF8))
                      let cancelOut ← TransportLeanin.Client.StreamHandle.cancel
                        cancelHandle
                      let _ ← noteFailures failRef
                        (expectStreamOkUnit s!"{label} (d) cancel" cancelOut)
                      let nextAfter ← TransportLeanin.Client.StreamHandle.next?
                        cancelHandle
                      let nextAfter2 ← TransportLeanin.Client.StreamHandle.next?
                        cancelHandle
                      let awaitAfter ← TransportLeanin.Client.StreamHandle.await
                        cancelHandle
                      let _ ← noteFailures failRef
                        ((expectStreamFailure s!"{label} (d) next? cancelled"
                            keyCancelled ".stream .cancelled" nextAfter)
                         ++ (expectStreamFailure s!"{label} (d) sticky next? cancelled"
                              keyCancelled ".stream .cancelled" nextAfter2)
                         ++ (expectStreamFailure s!"{label} (d) await cancelled"
                              keyCancelled ".stream .cancelled" awaitAfter))
                      let requestsD ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                      match requestForPath? requestsD "/cancel-stream" with
                      | some request =>
                          let _ ← RstTracker.await rstTracker request.streamId
                          let framesD ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                          let _ ← noteFailures failRef
                            ((checkRstForStream s!"{label} (d) cancel RST" framesD
                                request.streamId 8)
                             ++ (checkNoLateServerFrames s!"{label} (d) cancel late"
                                  framesD request.streamId))
                      | none => noteFailures failRef ([s!"{label} (d): peer recorded no /cancel-stream request"])
                      match ← TransportLeanin.Client.Standalone.openStream standalone
                          (getRequest port "/cancel-sibling") .streaming
                          (options := { retainBody := false }) with
                      | .error failure =>
                          noteFailures failRef
                            [s!"{label} (d) sibling openStream failed: {describeFailure failure}"]
                      | .ok siblingD => do
                          let sibFailures ← expectRow3Sibling s!"{label} (d) sibling"
                            "cancel-sibling" ["sib-one", "sib-two"] siblingD
                          let _ ← noteFailures failRef sibFailures
                          let acceptsD ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                          let _ ← noteFailures failRef
                            (if acceptsD == 1 then []
                             else [s!"{label} (d): expected 1 accepted connection, got {acceptsD}"])
                  -- (e) Deadline after head and one piece, sibling completes.
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/deadline-stream") .streaming
                      (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} (e) openStream failed: {describeFailure failure}"]
                  | .ok deadlineHandle => do
                      let keyDeadline := isDeadlineFailure
                      let headersE := row3Headers "deadline-stream"
                      let headE ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
                      let dataE ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
                      let _ ← noteFailures failRef
                        ((expectHeadEvent s!"{label} (e) head" headE 200 headersE)
                         ++ (expectDataEvent s!"{label} (e) first data" dataE
                              "deadline-one".toUTF8))
                      let deadlineOut ← TransportLeanin.Client.StreamHandle.deadline
                        deadlineHandle
                      let _ ← noteFailures failRef
                        (expectStreamOkUnit s!"{label} (e) deadline" deadlineOut)
                      let nextE ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
                      let awaitE ← TransportLeanin.Client.StreamHandle.await deadlineHandle
                      let _ ← noteFailures failRef
                        ((expectStreamFailure s!"{label} (e) next? deadline"
                            keyDeadline ".stream .deadline" nextE)
                         ++ (expectStreamFailure s!"{label} (e) await deadline"
                              keyDeadline ".stream .deadline" awaitE))
                      let requestsE ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                      match requestForPath? requestsE "/deadline-stream" with
                      | some request =>
                          let _ ← RstTracker.await rstTracker request.streamId
                          let framesE ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                          let _ ← noteFailures failRef
                            ((checkRstForStream s!"{label} (e) deadline RST" framesE
                                request.streamId 8)
                             ++ (checkNoLateServerFrames s!"{label} (e) deadline late"
                                  framesE request.streamId))
                      | none => noteFailures failRef ([s!"{label} (e): peer recorded no /deadline-stream request"])
                      match ← TransportLeanin.Client.Standalone.openStream standalone
                          (getRequest port "/deadline-sibling") .streaming
                          (options := { retainBody := false }) with
                      | .error failure =>
                          noteFailures failRef
                            [s!"{label} (e) sibling openStream failed: {describeFailure failure}"]
                      | .ok siblingE => do
                          let sibFailures ← expectRow3Sibling s!"{label} (e) sibling"
                            "deadline-sibling" ["dsib-one", "dsib-two"] siblingE
                          let _ ← noteFailures failRef sibFailures
                          let acceptsE ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                          let closesE ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                          let _ ← noteFailures failRef
                            ((if acceptsE == 1 then []
                              else [s!"{label} (e): expected 1 accepted connection, got {acceptsE}"])
                             ++ (if closesE.isEmpty then []
                                 else [s!"{label} (e): expected no connection close, got {closesE.toList}"]))
                  -- (f) Peer reset scoped to its stream; sibling completes.
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/reset-stream") .streaming
                      (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} (f) openStream failed: {describeFailure failure}"]
                  | .ok resetHandle => do
                      let headersF := row3Headers "reset-stream"
                      let headF ← TransportLeanin.Client.StreamHandle.next? resetHandle
                      let dataF ← TransportLeanin.Client.StreamHandle.next? resetHandle
                      let _ ← noteFailures failRef
                        ((expectHeadEvent s!"{label} (f) head" headF 200 headersF)
                         ++ (expectDataEvent s!"{label} (f) first data" dataF
                              "reset-one".toUTF8))
                      let _ ← LeanIn.Task.Async.ofIO (peer.release resetGate)
                      let nextF ← TransportLeanin.Client.StreamHandle.next? resetHandle
                      let awaitF ← TransportLeanin.Client.StreamHandle.await resetHandle
                      let _ ← noteFailures failRef
                        ((expectStreamFailure s!"{label} (f) next? reset"
                            (isResetStream 7) "typed peer RST_STREAM code 7 failure" nextF)
                         ++ (expectStreamFailure s!"{label} (f) await reset"
                              (isResetStream 7) "typed peer RST_STREAM code 7 failure" awaitF))
                      let framesF ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                      let requestsF ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                      match requestForPath? requestsF "/reset-stream" with
                      | some request =>
                          let serverRsts := framesF.toList.filter fun frame =>
                            frame.direction == "server" && frame.kind == "RST_STREAM"
                              && frame.streamId == request.streamId
                          let _ ← noteFailures failRef
                            ((if serverRsts.length == 1 && serverRsts.all (fun frame => frame.errorCode? == some 7) then []
                              else [s!"{label} (f): expected one server RST_STREAM code 7 for stream {request.streamId}, got {reprStr (serverRsts.map fun frame => frame.errorCode?)}"]))
                      | none => noteFailures failRef ([s!"{label} (f): peer recorded no /reset-stream request"])
                      match ← TransportLeanin.Client.Standalone.openStream standalone
                          (getRequest port "/reset-sibling") .streaming
                          (options := { retainBody := false }) with
                      | .error failure =>
                          noteFailures failRef
                            [s!"{label} (f) sibling openStream failed: {describeFailure failure}"]
                      | .ok siblingF => do
                          let sibFailures ← expectRow3Sibling s!"{label} (f) sibling"
                            "reset-sibling" ["rsib-one", "rsib-two"] siblingF
                          let _ ← noteFailures failRef sibFailures
                          let acceptsF ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                          let _ ← noteFailures failRef
                            (if acceptsF == 1 then []
                             else [s!"{label} (f): expected 1 accepted connection, got {acceptsF}"])
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) =>
                     [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err =>
                     [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let wasOpened ← opened.get
        if !wasOpened then
          pure driverFailures
        else do
          let frames ← peer.framesSnapshot
          let requests ← peer.requestsSnapshot
          let paths := requests.toList.map fun request => request.path
          let rsts := clientRsts frames
          let expectedPaths := ["/await-direct", "/await-partial", "/await-consume",
            "/cancel-stream", "/cancel-sibling", "/deadline-stream",
            "/deadline-sibling", "/reset-stream", "/reset-sibling"]
          let connIds := requests.toList.map fun request => request.connId
          let cancelId? := (requestForPath? requests "/cancel-stream").map fun r => r.streamId
          let deadlineId? := (requestForPath? requests "/deadline-stream").map fun r => r.streamId
          let allowedIds : List UInt32 :=
            (cancelId?.toList ++ deadlineId?.toList)
          pure (driverFailures
            ++ (if paths == expectedPaths then []
                else [s!"{label}: expected requests {reprStr expectedPaths}, got {reprStr paths}"])
            ++ (if connIds.all (fun id => id == 0) && connIds.length == expectedPaths.length then []
                else [s!"{label}: expected all requests on connection 0, got {reprStr connIds}"])
            ++ (if rsts.length == 2
                  && rsts.all (fun frame => frame.errorCode? == some 8
                      && allowedIds.contains frame.streamId) then []
                else [s!"{label}: expected exactly two client RST_STREAM CANCEL frames for the cancelled and deadline streams, got {reprStr (rsts.map fun f => (f.streamId, f.errorCode?))}"])
            ++ checkNoRequestBodies label frames
            ++ (let resetId :=
                  match requestForPath? requests "/reset-stream" with
                  | some request => request.streamId
                  | none => 0
                if rsts.any (fun frame => frame.streamId == resetId) then
                  [s!"{label}: unexpected client RST_STREAM for the peer-reset stream"]
                else []))
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row 4 — cumulative maxBodyBytes, sticky refusal, reset scoping and reuse -/

def row4ChunkCount : Nat := 16
def row4ChunkSize : Nat := 8192
def row4Seed : Nat := 91

def row4Chunks : Array ByteArray :=
  makeChunks row4ChunkCount row4ChunkSize row4Seed

def row4ExpectedBody : ByteArray :=
  expectedPatternBody row4ChunkCount row4ChunkSize row4Seed

def row4Headers (tag : String) : List (String × String) :=
  [("content-type", "application/octet-stream"), ("x-stream-id", tag)]

def row4Trailers : List (String × String) :=
  [("x-checksum", "max-sum"), ("x-tail", "done")]

def row4Behavior (rstTracker : RstTracker) (clientPush : Push) : H2Behavior := {
  onStream := fun ctx id req => do
    let tag := req.path
    let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
      ("x-stream-id", tag)] false "200"
    let mut kept := true
    for index in [:row4ChunkCount] do
      if kept then do
        match row4Chunks[index]? with
        | some chunk =>
            let ok ← ctx.sendDataCredit id chunk
            if !ok then kept := false
        | none => pure ()
    if kept then
      let _ ← ctx.sendTrailers id #[("x-checksum", "max-sum"), ("x-tail", "done")]
      pure ()
  onClientFrame := some fun _ctx _frame record => do
    if record.direction == "client" && record.kind == "RST_STREAM" then
      ioAsync (RstTracker.record rstTracker record.streamId clientPush)
    pure () }

def consumeFullRow4 (label : String) (tag : String) (handle : StreamHandle) :
    LeanIn.Task.Async (List String) := do
  let headers := row4Headers tag
  let headOut ← TransportLeanin.Client.StreamHandle.next? handle
  let mut failures := expectHeadEvent s!"{label} head" headOut 200 headers
  let mut offset := 0
  for index in [:row4ChunkCount] do
    let out ← TransportLeanin.Client.StreamHandle.next? handle
    failures := failures
      ++ expectDataSlice s!"{label} data {index}" out row4ExpectedBody offset
           row4ChunkSize
    offset := offset + row4ChunkSize
  failures := failures
    ++ (if offset == row4ExpectedBody.size then []
        else [s!"{label}: expected {row4ExpectedBody.size} delivered octets, got {offset}"])
  let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
  let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
  pure (failures
    ++ expectTrailersEvent s!"{label} trailers" trailersOut row4Trailers
    ++ expectEndEvent s!"{label} end" endOut
    ++ expectNextNone s!"{label} after end" noneOut
    ++ expectAwaitEmptyBody s!"{label} await" 200 headers row4Trailers awaitOut)

def runMaxBodyBytes : IO Bool := do
  let label := "http2nr-max-body-bytes"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let rstTracker ← RstTracker.new
      let behavior := row4Behavior rstTracker clientPush
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let opened ← IO.mkRef false
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let openA ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/max-a") .streaming
                (options := { retainBody := false, maxBodyBytes := some 65536 })
              match openA with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} (a) openStream failed: {describeFailure failure}"]
              | .ok handleA => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let headersA := row4Headers "/max-a"
                  let headOut ← TransportLeanin.Client.StreamHandle.next? handleA
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} (a) head" headOut 200 headersA)
                  let mut offset := 0
                  let mut dataFailures : List String := []
                  for index in [:8] do
                    let out ← TransportLeanin.Client.StreamHandle.next? handleA
                    dataFailures := dataFailures
                      ++ expectDataSlice s!"{label} (a) data {index}" out
                           row4ExpectedBody offset row4ChunkSize
                    offset := offset + row4ChunkSize
                  let _ ← noteFailures failRef
                    ((dataFailures)
                     ++ (if offset == 65536 then []
                         else [s!"{label} (a): expected 65536 delivered octets at the exact bound, got {offset}"]))
                  let crossA ← TransportLeanin.Client.StreamHandle.next? handleA
                  let crossA2 ← TransportLeanin.Client.StreamHandle.next? handleA
                  let awaitA ← TransportLeanin.Client.StreamHandle.await handleA
                  let _ ← noteFailures failRef
                    ((expectStreamFailure s!"{label} (a) crossing next?"
                        (isBodyTooLargeRefusal 65536) ".refusal (.bodyTooLarge 65536)"
                        crossA)
                     ++ (expectStreamFailure s!"{label} (a) sticky next?"
                          (isBodyTooLargeRefusal 65536) ".refusal (.bodyTooLarge 65536)"
                          crossA2)
                     ++ (expectStreamFailure s!"{label} (a) sticky await"
                          (isBodyTooLargeRefusal 65536) ".refusal (.bodyTooLarge 65536)"
                          awaitA))
                  let requestsA ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                  match requestForPath? requestsA "/max-a" with
                  | some request =>
                      let _ ← RstTracker.await rstTracker request.streamId
                      let framesA ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                      let _ ← noteFailures failRef
                        (checkSingleRstFor s!"{label} (a) RST" framesA
                          request.streamId 8)
                  | none => noteFailures failRef ([s!"{label} (a): peer recorded no /max-a request"])
                  -- Sibling and a following request reuse the same connection.
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/max-sibling") .streaming
                      (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} (a) sibling openStream failed: {describeFailure failure}"]
                  | .ok siblingA => do
                      let sibFailures ← consumeFullRow4 s!"{label} (a) sibling"
                        "/max-sibling" siblingA
                      let _ ← noteFailures failRef sibFailures
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/max-follow-a") .streaming
                      (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} (a) follow openStream failed: {describeFailure failure}"]
                  | .ok followA => do
                      let followFailures ← consumeFullRow4 s!"{label} (a) follow"
                        "/max-follow-a" followA
                      let _ ← noteFailures failRef followFailures
                  let acceptsA ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let closesA ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                  let _ ← noteFailures failRef
                    ((if acceptsA == 1 then []
                      else [s!"{label} (a): expected 1 accepted connection, got {acceptsA}"])
                     ++ (if closesA.isEmpty then []
                         else [s!"{label} (a): expected connection to stay open, got closes {closesA.toList}"]))
                  -- (b) Partial next? then cumulative await refusal.
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/max-b") .streaming
                      (options := { retainBody := false, maxBodyBytes := some 65536 }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} (b) openStream failed: {describeFailure failure}"]
                  | .ok handleB => do
                      let headersB := row4Headers "/max-b"
                      let headB ← TransportLeanin.Client.StreamHandle.next? handleB
                      let _ ← noteFailures failRef
                        (expectHeadEvent s!"{label} (b) head" headB 200 headersB)
                      let mut offsetB := 0
                      let mut dataFailuresB : List String := []
                      for index in [:4] do
                        let out ← TransportLeanin.Client.StreamHandle.next? handleB
                        dataFailuresB := dataFailuresB
                          ++ expectDataSlice s!"{label} (b) data {index}" out
                               row4ExpectedBody offsetB row4ChunkSize
                        offsetB := offsetB + row4ChunkSize
                      let _ ← noteFailures failRef dataFailuresB
                      let awaitB ← TransportLeanin.Client.StreamHandle.await handleB
                      let nextB ← TransportLeanin.Client.StreamHandle.next? handleB
                      let _ ← noteFailures failRef
                        ((expectStreamFailure s!"{label} (b) await crossing"
                            (isBodyTooLargeRefusal 65536)
                            ".refusal (.bodyTooLarge 65536)" awaitB)
                         ++ (expectStreamFailure s!"{label} (b) sticky next?"
                              (isBodyTooLargeRefusal 65536)
                              ".refusal (.bodyTooLarge 65536)" nextB))
                      let requestsB ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                      match requestForPath? requestsB "/max-b" with
                      | some request =>
                          let _ ← RstTracker.await rstTracker request.streamId
                          let framesB ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                          let _ ← noteFailures failRef
                            (checkRstForStream s!"{label} (b) RST" framesB
                              request.streamId 8)
                      | none => noteFailures failRef ([s!"{label} (b): peer recorded no /max-b request"])
                      match ← TransportLeanin.Client.Standalone.openStream standalone
                          (getRequest port "/max-follow-b") .streaming
                          (options := { retainBody := false }) with
                      | .error failure =>
                          noteFailures failRef
                            [s!"{label} (b) follow openStream failed: {describeFailure failure}"]
                      | .ok followB => do
                          let followFailures ← consumeFullRow4 s!"{label} (b) follow"
                            "/max-follow-b" followB
                          let _ ← noteFailures failRef followFailures
                      let acceptsB ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                      let _ ← noteFailures failRef
                        (if acceptsB == 1 then []
                         else [s!"{label} (b): expected 1 accepted connection, got {acceptsB}"])
                  -- (c) Under-limit completion with reuse.
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/max-c") .streaming
                      (options := { retainBody := false, maxBodyBytes := some 131072 }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} (c) openStream failed: {describeFailure failure}"]
                  | .ok handleC => do
                      let fullFailures ← consumeFullRow4 s!"{label} (c)" "/max-c" handleC
                      let _ ← noteFailures failRef fullFailures
                      match ← TransportLeanin.Client.Standalone.openStream standalone
                          (getRequest port "/max-follow-c") .streaming
                          (options := { retainBody := false }) with
                      | .error failure =>
                          noteFailures failRef
                            [s!"{label} (c) follow openStream failed: {describeFailure failure}"]
                      | .ok followC => do
                          let followFailures ← consumeFullRow4 s!"{label} (c) follow"
                            "/max-follow-c" followC
                          let _ ← noteFailures failRef followFailures
                      let acceptsC ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                      let closesC ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                      let requestsC ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                      let framesC ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                      let rstsC := clientRsts framesC
                      let idA? := (requestForPath? requestsC "/max-a").map fun r => r.streamId
                      let idB? := (requestForPath? requestsC "/max-b").map fun r => r.streamId
                      let idC? := (requestForPath? requestsC "/max-c").map fun r => r.streamId
                      let allowedIds : List UInt32 :=
                        (idA?.toList ++ idB?.toList)
                      let _ ← noteFailures failRef
                        ((if acceptsC == 1 then []
                          else [s!"{label} (c): expected 1 accepted connection, got {acceptsC}"])
                         ++ (if closesC.isEmpty then []
                             else [s!"{label} (c): expected connection to stay open, got closes {closesC.toList}"])
                         ++ (if rstsC.length == 2
                               && rstsC.all (fun frame => frame.errorCode? == some 8
                                   && allowedIds.contains frame.streamId) then []
                             else [s!"{label} (c): expected exactly the two over-bound stream resets with code 8, got {reprStr (rstsC.map fun f => (f.streamId, f.errorCode?))}"])
                         ++ (match idC? with
                             | some idC =>
                                 if rstsC.any (fun frame => frame.streamId == idC) then
                                   [s!"{label} (c): unexpected client RST_STREAM for the under-limit stream {idC}"]
                                 else []
                             | none => [s!"{label} (c): peer recorded no /max-c request"]))
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) =>
                     [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err =>
                     [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let wasOpened ← opened.get
        if !wasOpened then
          pure driverFailures
        else do
          let frames ← peer.framesSnapshot
          let requests ← peer.requestsSnapshot
          let paths := requests.toList.map fun request => request.path
          let connIds := requests.toList.map fun request => request.connId
          let expectedPaths := ["/max-a", "/max-sibling", "/max-follow-a", "/max-b",
            "/max-follow-b", "/max-c", "/max-follow-c"]
          pure (driverFailures
            ++ (if paths == expectedPaths then []
                else [s!"{label}: expected requests {reprStr expectedPaths}, got {reprStr paths}"])
            ++ (if connIds.all (fun id => id == 0) && connIds.length == expectedPaths.length then []
                else [s!"{label}: expected all requests on connection 0, got {reprStr connIds}"])
            ++ checkNoRequestBodies label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row 5 — normal end and connection reuse -/

def row5Behavior : H2Behavior := {
  onStream := fun ctx id req => do
    match req.path with
    | "/reuse-a" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "reuse-a")] false "200"
        let _ ← ctx.sendDataCredit id "reuse-a-one".toUTF8
        let _ ← ctx.sendDataCredit id "reuse-a-two".toUTF8
        let _ ← ctx.sendTrailers id #[("x-checksum", "reuse-a-sum")]
        pure ()
    | "/reuse-b" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "reuse-b")] false "200"
        let _ ← ctx.sendDataCredit id "reuse-b-one".toUTF8
        let _ ← ctx.sendDataCredit id "reuse-b-two".toUTF8
        let _ ← ctx.sendTrailers id #[("x-checksum", "reuse-b-sum")]
        pure ()
    | _ => pure () }

def consumeReuseRow (label : String) (tag : String) (handle : StreamHandle) :
    LeanIn.Task.Async (List String) := do
  let headers := [("content-type", "text/plain"), ("x-stream-id", tag)]
  let trailers := [("x-checksum", s!"{tag}-sum")]
  let headOut ← TransportLeanin.Client.StreamHandle.next? handle
  let d1 ← TransportLeanin.Client.StreamHandle.next? handle
  let d2 ← TransportLeanin.Client.StreamHandle.next? handle
  let trails ← TransportLeanin.Client.StreamHandle.next? handle
  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
  let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
  pure (expectHeadEvent s!"{label} head" headOut 200 headers
    ++ expectDataEvent s!"{label} data one" d1 s!"{tag}-one".toUTF8
    ++ expectDataEvent s!"{label} data two" d2 s!"{tag}-two".toUTF8
    ++ expectTrailersEvent s!"{label} trailers" trails trailers
    ++ expectEndEvent s!"{label} end" endOut
    ++ expectNextNone s!"{label} after end" noneOut
    ++ expectAwaitEmptyBody s!"{label} await" 200 headers trailers awaitOut)

def runEndReuse : IO Bool := do
  let label := "http2nr-end-reuse"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let behavior := row5Behavior
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let opened ← IO.mkRef false
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let openA ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/reuse-a") .streaming
                (options := { retainBody := false })
              match openA with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream /reuse-a failed: {describeFailure failure}"]
              | .ok handleA => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let failuresA ← consumeReuseRow s!"{label} A" "reuse-a" handleA
                  let _ ← noteFailures failRef failuresA
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/reuse-b") .streaming
                      (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} openStream /reuse-b failed: {describeFailure failure}"]
                  | .ok handleB => do
                      let failuresB ← consumeReuseRow s!"{label} B" "reuse-b" handleB
                      let _ ← noteFailures failRef failuresB
                      let closesBefore ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                      let _ ← noteFailures failRef
                        (if closesBefore.isEmpty then []
                         else [s!"{label}: peer observed connection close before Standalone.close: {closesBefore.toList}"])
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) =>
                     [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err =>
                     [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let wasOpened ← opened.get
        if !wasOpened then
          pure driverFailures
        else do
          let frames ← peer.framesSnapshot
          let requests ← peer.requestsSnapshot
          let accepts ← peer.acceptsCount
          let paths := requests.toList.map fun request => request.path
          let connIds := requests.toList.map fun request => request.connId
          let streamIds := requests.toList.map fun request => request.streamId
          pure (driverFailures
            ++ (if accepts == 1 then []
                else [s!"{label}: expected 1 accepted connection, got {accepts}"])
            ++ (if paths == ["/reuse-a", "/reuse-b"] then []
                else [s!"{label}: expected requests [/reuse-a, /reuse-b], got {reprStr paths}"])
            ++ (if connIds == [0, 0] then []
                else [s!"{label}: expected both requests on connection 0, got {reprStr connIds}"])
            ++ (if (match streamIds with | [a, b] => a != b | _ => false) then []
                else [s!"{label}: expected two distinct stream ids, got {reprStr streamIds}"])
            ++ checkNoClientRsts label frames
            ++ checkNoRequestBodies label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row 6 — non-.streaming refusals with 0 accepts and 0 request bytes -/

def runNonstreamingRefusals : IO Bool := do
  let label := "http2nr-nonstreaming-refusals"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let noStream : H2ConnCtx → UInt32 → H2RequestRecord →
          LeanIn.Task.EAsync IO.Error Unit :=
        fun _ctx _id _req => pure ()
      let behavior : H2Behavior := { onStream := noStream }
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          -- Standalone configured .http2.
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let kinds : List Http.Session.StreamKind :=
                [.awaitOnly, .duplex, .subscription]
              for kind in kinds do
                let out ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/h2-nonstreaming") kind
                  (options := { retainBody := false })
                let _ ← noteFailures failRef
                  (match out with
                   | .error failure =>
                       if isUnsupportedKindRefusal kind failure then []
                       else [s!"{label}: Standalone expected .refusal (.unsupportedKind {reprStr kind}), got {describeFailure failure}"]
                   | .ok _ =>
                       [s!"{label}: Standalone expected refusal for {reprStr kind}, got a handle"])
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) =>
                     [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err =>
                     [s!"{label} Standalone.close returned error {reprStr err}"])
          -- Client configured .http2 with pendingLimit 16.
          let cfgClient := makeClientConfig (.http2) (pendingLimit := 16)
          match ← LeanIn.Task.Async.ofIO
              (TransportLeanin.Client.Client.new e cfgClient controls) with
          | .error err =>
              noteFailures failRef [s!"{label} Client.new failed: {reprStr err}"]
          | .ok client => do
              let kinds : List Http.Session.StreamKind :=
                [.awaitOnly, .duplex, .subscription]
              for kind in kinds do
                let out ← TransportLeanin.Client.Client.openStream client
                  (getRequest port "/h2-client-nonstreaming") kind
                  (options := { retainBody := false })
                let _ ← noteFailures failRef
                  (match out with
                   | .error failure =>
                       if isUnsupportedKindRefusal kind failure then []
                       else [s!"{label}: Client expected .refusal (.unsupportedKind {reprStr kind}), got {describeFailure failure}"]
                   | .ok _ =>
                       [s!"{label}: Client expected refusal for {reprStr kind}, got a handle"])
              let closeOut ← runUnpinnedIO clientPush
                (TransportLeanin.Client.Client.close client)
              let _ ← noteFailures failRef
                (match closeOut with
                 | none => []
                 | some err => [s!"{label} Client.close returned {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let accepts ← peer.acceptsCount
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let requestBytes := clientFrameBytes frames
        pure (driverFailures
          ++ (if accepts == 0 then []
              else [s!"{label}: expected 0 peer accepts, got {accepts}"])
          ++ (if requests.isEmpty && requestBytes == 0 && (clientFrames frames).isEmpty then []
              else [s!"{label}: expected 0 request bytes and no request frames, got {requests.size} requests / {requestBytes} bytes / {(clientFrames frames).length} frames"]))
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row 7 — concurrent large-body/range streams with a paused consumer -/

def row7AChunkCount : Nat := 256
def row7AChunkSize : Nat := 16384
def row7ASeed : Nat := 131
def row7BChunkCount : Nat := 256
def row7BChunkSize : Nat := 8192
def row7BSeed : Nat := 137
def row7CChunkCount : Nat := 16
def row7CChunkSize : Nat := 4096
def row7CSeed : Nat := 149

def row7AHeadersResponse : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-range", "bytes 0-4194303/4194304"),
   ("content-length", "4194304"),
   ("x-stream-id", "large-a")]

def row7ATrailers : List (String × String) :=
  [("x-checksum", "large-a-sum"), ("x-tail", "large-a")]

def row7BHeadersResponse : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-range", "bytes 0-2097151/2097152"),
   ("content-length", "2097152"),
   ("x-stream-id", "large-b")]

def row7BTrailers : List (String × String) :=
  [("x-checksum", "large-b-sum"), ("x-tail", "large-b")]

def row7CHeadersResponse : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-range", "bytes 0-65535/65536"),
   ("content-length", "65536"),
   ("x-stream-id", "range-c")]

def row7CTrailers : List (String × String) :=
  [("x-checksum", "range-c-sum"), ("x-tail", "range-c")]

def row7DHeadersResponse : List (String × String) :=
  [("content-type", "application/json"), ("x-stream-id", "jwks")]

def row7EHeadersResponse : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "range-e")]

def row7ETrailers : List (String × String) :=
  [("x-checksum", "e-sum")]

def row7Behavior (aChunks bChunks cChunks : Array ByteArray)
    (aConnSignal : Signal) (clientPush : Push) : H2Behavior := {
  onStream := fun ctx id req => do
    match req.path with
    | "/large-a" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("content-range", "bytes 0-4194303/4194304"),
          ("content-length", "4194304"),
          ("x-stream-id", "large-a")] false "200"
        let mut kept := true
        for index in [:row7AChunkCount] do
          if kept then do
            match aChunks[index]? with
            | some chunk =>
                let ok ← ctx.sendDataCredit id chunk
                if !ok then kept := false
            | none => pure ()
        if kept then
          let _ ← ctx.sendTrailers id #[("x-checksum", "large-a-sum"),
            ("x-tail", "large-a")]
          pure ()
    | "/large-b" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("content-range", "bytes 0-2097151/2097152"),
          ("content-length", "2097152"),
          ("x-stream-id", "large-b")] false "200"
        let mut kept := true
        for index in [:row7BChunkCount] do
          if kept then do
            match bChunks[index]? with
            | some chunk =>
                let ok ← ctx.sendDataCredit id chunk
                if !ok then kept := false
            | none => pure ()
        if kept then
          let _ ← ctx.sendTrailers id #[("x-checksum", "large-b-sum"),
            ("x-tail", "large-b")]
          pure ()
    | "/range-c" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("content-range", "bytes 0-65535/65536"),
          ("content-length", "65536"),
          ("x-stream-id", "range-c")] false "200"
        let mut kept := true
        for index in [:row7CChunkCount] do
          if kept then do
            match cChunks[index]? with
            | some chunk =>
                let ok ← ctx.sendDataCredit id chunk
                if !ok then kept := false
            | none => pure ()
        if kept then
          let _ ← ctx.sendTrailers id #[("x-checksum", "range-c-sum"),
            ("x-tail", "range-c")]
          pure ()
    | "/jwks" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/json"),
          ("x-stream-id", "jwks")] false "200"
        let _ ← ctx.sendDataCredit id "jwks-body".toUTF8 true
        pure ()
    | "/range-e" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "range-e")] false "200"
        let _ ← ctx.sendDataCredit id "range-e-body".toUTF8
        let _ ← ctx.sendTrailers id #[("x-checksum", "e-sum")]
        pure ()
    | _ => pure ()
  onClientFrame := some fun _ctx _frame record => do
    if record.direction == "client" && record.kind == "WINDOW_UPDATE"
        && record.streamId == 0 && record.increment? == some 16384 then
      ioAsync (Signal.resolve aConnSignal clientPush)
    pure () }

def consumeChunksRow7 (label : String)
    (outcomeFor : Nat → LeanIn.Task.Async
      (Except PolicyFailure (Option Http.Session.StreamEvent)))
    (expectedBody : ByteArray) (count : Nat) (chunkSize : Nat) :
    LeanIn.Task.Async (List String × Nat) := do
  let mut failures : List String := []
  let mut offset := 0
  for index in [:count] do
    let out ← outcomeFor index
    failures := failures
      ++ expectDataSlice s!"{label} data {index}" out expectedBody offset chunkSize
    offset := offset + chunkSize
  failures := failures
    ++ (if offset == expectedBody.size then []
        else [s!"{label}: expected {expectedBody.size} delivered octets, got {offset}"])
  pure (failures, offset)

def runConcurrentLargeRange : IO Bool := do
  let label := "http2nr-concurrent-large-range"
  let aChunks := makeChunks row7AChunkCount row7AChunkSize row7ASeed
  let aExpected := expectedPatternBody row7AChunkCount row7AChunkSize row7ASeed
  let bChunks := makeChunks row7BChunkCount row7BChunkSize row7BSeed
  let bExpected := expectedPatternBody row7BChunkCount row7BChunkSize row7BSeed
  let cChunks := makeChunks row7CChunkCount row7CChunkSize row7CSeed
  let cExpected := expectedPatternBody row7CChunkCount row7CChunkSize row7CSeed
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let aConnSignal ← Signal.new
      let behavior := row7Behavior aChunks bChunks cChunks aConnSignal clientPush
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let opened ← IO.mkRef false
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let reqA ← LeanIn.Task.Async.ofIO
                (makeRequestIO port "/large-a"
                  [("range", "bytes=0-4194303"), ("x-signature", "r240-a")])
              let before ← LeanIn.Task.Async.ofIO readRssKbStrict
              let openA ← TransportLeanin.Client.Standalone.openStream standalone
                reqA .streaming (options := { retainBody := false })
              match openA with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream /large-a failed: {describeFailure failure}"]
              | .ok handleA => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let idA? ← streamIdFromHandle label handleA failRef
                  let headA ← TransportLeanin.Client.StreamHandle.next? handleA
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} A head" headA 200
                      row7AHeadersResponse)
                  -- Open concurrent B, C and D while A is paused.
                  let reqB ← LeanIn.Task.Async.ofIO
                    (makeRequestIO port "/large-b"
                      [("range", "bytes=0-2097151"), ("x-signature", "r240-b")])
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      reqB .streaming (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} openStream /large-b failed: {describeFailure failure}"]
                  | .ok handleB => do
                      let idB? ← streamIdFromHandle label handleB failRef
                      let reqC ← LeanIn.Task.Async.ofIO
                        (makeRequestIO port "/range-c"
                          [("range", "bytes=0-65535"), ("x-signature", "r240-c")])
                      match ← TransportLeanin.Client.Standalone.openStream standalone
                          reqC .streaming (options := { retainBody := false }) with
                      | .error failure =>
                          noteFailures failRef
                            [s!"{label} openStream /range-c failed: {describeFailure failure}"]
                      | .ok handleC => do
                          let idC? ← streamIdFromHandle label handleC failRef
                          let reqD ← LeanIn.Task.Async.ofIO
                            (makeRequestIO port "/jwks" [])
                          match ← TransportLeanin.Client.Standalone.openStream
                              standalone reqD .awaitOnly with
                          | .error failure =>
                              noteFailures failRef
                                [s!"{label} openStream /jwks failed: {describeFailure failure}"]
                          | .ok handleD => do
                              -- Consume B fully while A remains paused.
                              let headB ← TransportLeanin.Client.StreamHandle.next?
                                handleB
                              let _ ← noteFailures failRef
                                (expectHeadEvent s!"{label} B head" headB 200
                                  row7BHeadersResponse)
                              let (dataFailuresB, _) ← consumeChunksRow7
                                s!"{label} B"
                                (fun _ => TransportLeanin.Client.StreamHandle.next?
                                  handleB)
                                bExpected row7BChunkCount row7BChunkSize
                              let _ ← noteFailures failRef dataFailuresB
                              let trailsB ← TransportLeanin.Client.StreamHandle.next?
                                handleB
                              let endB ← TransportLeanin.Client.StreamHandle.next?
                                handleB
                              let noneB ← TransportLeanin.Client.StreamHandle.next?
                                handleB
                              let awaitB ← TransportLeanin.Client.StreamHandle.await
                                handleB
                              let _ ← noteFailures failRef
                                ((expectTrailersEvent s!"{label} B trailers" trailsB
                                    row7BTrailers)
                                 ++ (expectEndEvent s!"{label} B end" endB)
                                 ++ (expectNextNone s!"{label} B after end" noneB)
                                 ++ (expectAwaitEmptyBody s!"{label} B await" 200
                                      row7BHeadersResponse row7BTrailers awaitB))
                              -- Consume C fully while A remains paused.
                              let headC ← TransportLeanin.Client.StreamHandle.next?
                                handleC
                              let _ ← noteFailures failRef
                                (expectHeadEvent s!"{label} C head" headC 200
                                  row7CHeadersResponse)
                              let (dataFailuresC, _) ← consumeChunksRow7
                                s!"{label} C"
                                (fun _ => TransportLeanin.Client.StreamHandle.next?
                                  handleC)
                                cExpected row7CChunkCount row7CChunkSize
                              let _ ← noteFailures failRef dataFailuresC
                              let trailsC ← TransportLeanin.Client.StreamHandle.next?
                                handleC
                              let endC ← TransportLeanin.Client.StreamHandle.next?
                                handleC
                              let noneC ← TransportLeanin.Client.StreamHandle.next?
                                handleC
                              let awaitC ← TransportLeanin.Client.StreamHandle.await
                                handleC
                              let _ ← noteFailures failRef
                                ((expectTrailersEvent s!"{label} C trailers" trailsC
                                    row7CTrailers)
                                 ++ (expectEndEvent s!"{label} C end" endC)
                                 ++ (expectNextNone s!"{label} C after end" noneC)
                                 ++ (expectAwaitEmptyBody s!"{label} C await" 200
                                      row7CHeadersResponse row7CTrailers awaitC))
                              -- Short awaitOnly response D completes while A is paused.
                              let awaitD ← TransportLeanin.Client.StreamHandle.await
                                handleD
                              let _ ← noteFailures failRef
                                (expectAwaitRetained s!"{label} D awaitOnly" 200
                                  row7DHeadersResponse "jwks-body".toUTF8 [] awaitD)
                              -- Wait until the peer observed the connection credit update
                              -- for A's received DATA (increment 16384 is unique to A).
                              let _ ← Signal.await aConnSignal
                              let framesMid ← LeanIn.Task.Async.ofIO
                                (peer.framesSnapshot)
                              let requestsMid ← LeanIn.Task.Async.ofIO
                                (peer.requestsSnapshot)
                              let idA := idA?.getD 0
                              let idB := idB?.getD 0
                              let idC := idC?.getD 0
                              let sentAOctets := serverDataOctetsFor framesMid idA
                              let streamUpdatesA := clientWindowUpdates framesMid idA
                              let streamUpdatesB := clientWindowUpdates framesMid idB
                              let streamUpdatesC := clientWindowUpdates framesMid idC
                              let connUpdates := clientConnWindowUpdates framesMid
                              let connAUpdates := connUpdates.filter fun frame =>
                                frame.increment? == some 16384
                              let failsMid : List String :=
                                (if sentAOctets <= Http.H2.defaultInitialWindowSize then []
                                 else [s!"{label}: peer wrote {sentAOctets} DATA octets to paused stream {idA}, exceeding the {Http.H2.defaultInitialWindowSize}-octet stream window"])
                                ++ (if sentAOctets > 0 then []
                                    else [s!"{label}: peer wrote no DATA octets to paused stream {idA}"])
                                ++ (if streamUpdatesA.isEmpty then []
                                    else [s!"{label}: peer observed client stream WINDOW_UPDATE for paused stream {idA}: {reprStr (streamUpdatesA.map fun f => f.increment?)}"])
                                ++ (if !connAUpdates.isEmpty then []
                                    else [s!"{label}: peer did not observe a connection-level WINDOW_UPDATE increment of 16384 for A's received DATA (connection updates: {reprStr (connUpdates.map fun f => f.increment?)})"])
                                ++ (if !streamUpdatesB.isEmpty then []
                                    else [s!"{label}: peer observed no stream WINDOW_UPDATE for sibling B ({idB})"])
                                ++ (if !streamUpdatesC.isEmpty then []
                                    else [s!"{label}: peer observed no stream WINDOW_UPDATE for sibling C ({idC})"])
                                ++ (if connUpdates.isEmpty then []
                                    else [])
                                ++ (if !(clientRsts framesMid).isEmpty then
                                      [s!"{label}: peer observed client RST_STREAM during the paused phase: {reprStr ((clientRsts framesMid).map fun f => (f.streamId, f.errorCode?))}"]
                                    else [])
                              let _ ← noteFailures failRef failsMid
                              let _ ← noteFailures failRef
                                (if requestsMid.any (fun request => request.path == "/large-a") then []
                                 else [s!"{label}: peer recorded no /large-a request"])
                              -- Bounded RSS while A remains paused after B/C/D complete.
                              let after ← LeanIn.Task.Async.ofIO readRssKbStrict
                              LeanIn.Task.Async.ofIO do
                                match before, after with
                                | .ok b, .ok a => do
                                    printEvidence label
                                      s!"rss_before_kib={b} rss_after_kib={a} rss_delta_kib={a - b} paused_a_octets={sentAOctets} expected_octets={aExpected.size + bExpected.size + cExpected.size}"
                                    if a <= b + 8192 then pure ()
                                    else
                                      failRef.atomically do
                                        let current ← get
                                        set (current ++ [s!"{label}: paused VmRSS delta {a - b} KiB exceeds the 8192 KiB ceiling (before={b}, after={a})"])
                                | .error detail, _ =>
                                    failRef.atomically do
                                      let current ← get
                                      set (current ++ [s!"{label}: VmRSS before unreadable: {detail}"])
                                | _, .error detail =>
                                    failRef.atomically do
                                      let current ← get
                                      set (current ++ [s!"{label}: VmRSS after unreadable: {detail}"])
                              -- Resume A: consume all 4 MiB DATA pieces in order.
                              let (dataFailuresA, _) ← consumeChunksRow7
                                s!"{label} A"
                                (fun _ => TransportLeanin.Client.StreamHandle.next?
                                  handleA)
                                aExpected row7AChunkCount row7AChunkSize
                              let _ ← noteFailures failRef dataFailuresA
                              let trailsA ← TransportLeanin.Client.StreamHandle.next?
                                handleA
                              let endA ← TransportLeanin.Client.StreamHandle.next?
                                handleA
                              let noneA ← TransportLeanin.Client.StreamHandle.next?
                                handleA
                              let awaitA ← TransportLeanin.Client.StreamHandle.await
                                handleA
                              let _ ← noteFailures failRef
                                ((expectTrailersEvent s!"{label} A trailers" trailsA
                                    row7ATrailers)
                                 ++ (expectEndEvent s!"{label} A end" endA)
                                 ++ (expectNextNone s!"{label} A after end" noneA)
                                 ++ (expectAwaitEmptyBody s!"{label} A await" 200
                                      row7AHeadersResponse row7ATrailers awaitA))
                              let framesResume ← LeanIn.Task.Async.ofIO
                                (peer.framesSnapshot)
                              let streamUpdatesAResume :=
                                clientWindowUpdates framesResume idA
                              let _ ← noteFailures failRef
                                ((if !streamUpdatesAResume.isEmpty then []
                                  else [s!"{label}: peer observed no stream A WINDOW_UPDATE after consumption resumed"])
                                 ++ (if streamUpdatesAResume.all (fun frame =>
                                        frame.increment? == some row7AChunkSize) then []
                                     else [s!"{label}: expected stream A WINDOW_UPDATE increments of {row7AChunkSize}, got {reprStr (streamUpdatesAResume.map fun f => f.increment?)}"])
                                 ++ checkNoClientRsts label framesResume)
                              -- Following request E reuses the same connection.
                              let reqE ← LeanIn.Task.Async.ofIO
                                (makeRequestIO port "/range-e"
                                  [("range", "bytes=0-65535"), ("x-signature", "r240-e")])
                              match ← TransportLeanin.Client.Standalone.openStream
                                  standalone reqE .streaming
                                  (options := { retainBody := false }) with
                              | .error failure =>
                                  noteFailures failRef
                                    [s!"{label} openStream /range-e failed: {describeFailure failure}"]
                              | .ok handleE => do
                                  let headE ← TransportLeanin.Client.StreamHandle.next?
                                    handleE
                                  let dataE ← TransportLeanin.Client.StreamHandle.next?
                                    handleE
                                  let trailsE ← TransportLeanin.Client.StreamHandle.next?
                                    handleE
                                  let endE ← TransportLeanin.Client.StreamHandle.next?
                                    handleE
                                  let noneE ← TransportLeanin.Client.StreamHandle.next?
                                    handleE
                                  let awaitE ← TransportLeanin.Client.StreamHandle.await
                                    handleE
                                  let _ ← noteFailures failRef
                                    ((expectHeadEvent s!"{label} E head" headE 200
                                        row7EHeadersResponse)
                                     ++ (expectDataEvent s!"{label} E data" dataE
                                          "range-e-body".toUTF8)
                                     ++ (expectTrailersEvent s!"{label} E trailers"
                                          trailsE row7ETrailers)
                                     ++ (expectEndEvent s!"{label} E end" endE)
                                     ++ (expectNextNone s!"{label} E after end" noneE)
                                     ++ (expectAwaitEmptyBody s!"{label} E await" 200
                                          row7EHeadersResponse row7ETrailers awaitE))
                              let acceptsE ← LeanIn.Task.Async.ofIO
                                (peer.acceptsCount)
                              let _ ← noteFailures failRef
                                (if acceptsE == 1 then []
                                 else [s!"{label}: expected 1 accepted connection after E, got {acceptsE}"])
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) =>
                     [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err =>
                     [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let wasOpened ← opened.get
        if !wasOpened then
          pure driverFailures
        else do
          let frames ← peer.framesSnapshot
          let requests ← peer.requestsSnapshot
          let accepts ← peer.acceptsCount
          let paths := requests.toList.map fun request => request.path
          let expectedPaths := ["/large-a", "/large-b", "/range-c", "/jwks",
            "/range-e"]
          let connIds := requests.toList.map fun request => request.connId
          let requestFailures : List String :=
            (if accepts == 1 then []
             else [s!"{label}: expected exactly 1 accepted connection, got {accepts}"])
            ++ (if paths == expectedPaths then []
                else [s!"{label}: expected requests {reprStr expectedPaths}, got {reprStr paths}"])
            ++ (if connIds.all (fun id => id == 0) && connIds.length == expectedPaths.length then []
                else [s!"{label}: expected all requests on connection 0, got {reprStr connIds}"])
            ++ (requests.toList.flatMap fun request =>
                let labelReq := s!"{label} request {request.path}"
                (if request.method == "GET" then []
                 else [s!"{labelReq}: expected :method GET, got {reprStr request.method}"])
                ++ (if request.endStream then []
                    else [s!"{labelReq}: expected request HEADERS with END_STREAM"])
                ++ (match request.path with
                    | "/large-a" =>
                        (if requestField? request "range" == some "bytes=0-4194303" then []
                         else [s!"{labelReq}: expected range bytes=0-4194303, got {reprStr (requestField? request "range")}"])
                        ++ (if requestField? request "x-signature" == some "r240-a" then []
                            else [s!"{labelReq}: expected x-signature r240-a, got {reprStr (requestField? request "x-signature")}"])
                    | "/large-b" =>
                        (if requestField? request "range" == some "bytes=0-2097151" then []
                         else [s!"{labelReq}: expected range bytes=0-2097151, got {reprStr (requestField? request "range")}"])
                        ++ (if requestField? request "x-signature" == some "r240-b" then []
                            else [s!"{labelReq}: expected x-signature r240-b, got {reprStr (requestField? request "x-signature")}"])
                    | "/range-c" =>
                        (if requestField? request "range" == some "bytes=0-65535" then []
                         else [s!"{labelReq}: expected range bytes=0-65535, got {reprStr (requestField? request "range")}"])
                        ++ (if requestField? request "x-signature" == some "r240-c" then []
                            else [s!"{labelReq}: expected x-signature r240-c, got {reprStr (requestField? request "x-signature")}"])
                    | "/range-e" =>
                        (if requestField? request "range" == some "bytes=0-65535" then []
                         else [s!"{labelReq}: expected range bytes=0-65535, got {reprStr (requestField? request "range")}"])
                        ++ (if requestField? request "x-signature" == some "r240-e" then []
                            else [s!"{labelReq}: expected x-signature r240-e, got {reprStr (requestField? request "x-signature")}"])
                    | "/jwks" =>
                        if requestField? request "range" == none
                            && requestField? request "x-signature" == none then []
                        else [s!"{labelReq}: expected an unsigned whole-response request without range/signature header"]
                    | _ => [])
                )
            ++ checkNoRequestBodies label frames
            ++ checkNoClientRsts label frames
          pure (driverFailures ++ requestFailures)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row 8 — long-lived SSE over the 1024-frame retaining cap -/

def row8FrameCount : Nat := 1500

def row8Headers : List (String × String) :=
  [("content-type", "text/event-stream"), ("x-stream-id", "sse")]

def row8Trailers : List (String × String) :=
  [("usage", "12345"), ("done", "DONE")]

def row8Payload (index : Nat) : ByteArray :=
  if index % 2 == 0 then
    ("data: {\"token\":\"t" ++ toString index ++ "\"}\n\n").toUTF8
  else
    (": keep-alive t" ++ toString index ++ "\n\n").toUTF8

def row8Behavior (payloads : Array ByteArray) (framesConsumed : Gate) : H2Behavior := {
  onStream := fun ctx id req => do
    match req.path with
    | "/sse" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/event-stream"),
          ("x-stream-id", "sse")] false "200"
        let mut kept := true
        for index in [:row8FrameCount] do
          if kept then do
            match payloads[index]? with
            | some chunk =>
                let ok ← ctx.sendDataCredit id chunk
                if !ok then kept := false
            | none => pure ()
        if kept then
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await framesConsumed)
          let _ ← ctx.sendTrailers id #[("usage", "12345"), ("done", "DONE")]
          pure ()
    | _ => pure () }

def runLongLivedSse : IO Bool := do
  let label := "http2nr-long-lived-sse-over-frame-cap"
  let payloads : Array ByteArray := (Array.range row8FrameCount).map row8Payload
  let expectedConcat : ByteArray :=
    payloads.foldl (fun acc chunk => acc ++ chunk) ByteArray.empty
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let ackWaiter ← UpdateWaiter.new row8FrameCount
      let framesConsumed ← Gate.new
      let behavior : H2Behavior := {
        onStream := (row8Behavior payloads framesConsumed).onStream
        onClientFrame := some fun _ctx _frame record =>
          ackWaiter.onClientFrame clientPush record }
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let opened ← IO.mkRef false
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let before ← LeanIn.Task.Async.ofIO readRssKbStrict
              let openOut ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/sse") .streaming
                (options := { retainBody := false })
              match openOut with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let id? ← streamIdFromHandle label handle failRef
                  match id? with
                  | some id => LeanIn.Task.Async.ofIO (UpdateWaiter.setTarget ackWaiter id)
                  | none => pure ()
                  let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} head" headOut 200 row8Headers)
                  let mut dataFailures : List String := []
                  let mut actualConcat : ByteArray := ByteArray.empty
                  for index in [:row8FrameCount] do
                    let out ← TransportLeanin.Client.StreamHandle.next? handle
                    match payloads[index]? with
                    | some expected => do
                        dataFailures := dataFailures
                          ++ expectDataEvent s!"{label} data {index}" out expected
                        match out with
                        | .ok (some (.data bytes)) =>
                            actualConcat := actualConcat ++ bytes
                        | _ => pure ()
                    | none => pure ()
                  let _ ← noteFailures failRef dataFailures
                  let _ ← noteFailures failRef
                    (if bytesEqual expectedConcat actualConcat then []
                     else [s!"{label}: concatenated data events differ from the expected {expectedConcat.size} octets (got {describeBytes actualConcat})"])
                  match id? with
                  | some _ => ackWaiter.await
                  | none => pure ()
                  LeanIn.Task.Async.ofIO (peer.release framesConsumed)
                  let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                  let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                  let nextAfter ← TransportLeanin.Client.StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    ((expectTrailersEvent s!"{label} trailers" trailersOut row8Trailers)
                     ++ (expectEndEvent s!"{label} end" endOut)
                     ++ (expectNextNone s!"{label} after end" noneOut)
                     ++ (expectAwaitCached s!"{label} await" 200 row8Headers
                          row8Trailers awaitOne awaitTwo)
                     ++ (expectNextNone s!"{label} next? after await" nextAfter))
                  let after ← LeanIn.Task.Async.ofIO readRssKbStrict
                  LeanIn.Task.Async.ofIO do
                    match before, after with
                    | .ok b, .ok a => do
                        printEvidence label
                          s!"rss_before_kib={b} rss_after_kib={a} rss_delta_kib={a - b} frames={row8FrameCount} expected_octets={expectedConcat.size}"
                        if a <= b + 8192 then pure ()
                        else
                          failRef.atomically do
                            let current ← get
                            set (current ++ [s!"{label}: VmRSS delta {a - b} KiB exceeds the 8192 KiB ceiling (before={b}, after={a})"])
                    | .error detail, _ =>
                        failRef.atomically do
                          let current ← get
                          set (current ++ [s!"{label}: VmRSS before unreadable: {detail}"])
                    | _, .error detail =>
                        failRef.atomically do
                          let current ← get
                          set (current ++ [s!"{label}: VmRSS after unreadable: {detail}"])
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) =>
                     [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err =>
                     [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let wasOpened ← opened.get
        if !wasOpened then
          pure driverFailures
        else do
          let frames ← peer.framesSnapshot
          let requests ← peer.requestsSnapshot
          let accepts ← peer.acceptsCount
          let paths := requests.toList.map fun request => request.path
          let streamId :=
            match requests.toList with
            | request :: _ => request.streamId
            | [] => 0
          let serverFrames := serverFramesFor frames streamId
          let serverData := serverFrames.filter fun frame => frame.kind == "DATA"
          let trailerHeaders := serverFrames.filter fun frame =>
            frame.kind == "HEADERS" && frame.endStream
          let payloadSizes := payloads.toList.map fun chunk => some chunk.size
          let updates := (clientWindowUpdates frames streamId).map fun frame =>
            frame.increment?
          pure (driverFailures
            ++ (if accepts == 1 then []
                else [s!"{label}: expected 1 accepted connection, got {accepts}"])
            ++ (if paths == ["/sse"] then []
                else [s!"{label}: expected request [/sse], got {reprStr paths}"])
            ++ (if streamId == 1 then []
                else [s!"{label}: expected stream 1, got {streamId}"])
            ++ (if requests.toList.all (fun request => request.connId == 0) then []
                else [s!"{label}: expected the request on connection 0"])
            ++ (if serverData.length == row8FrameCount then []
                else [s!"{label}: expected {row8FrameCount} server DATA frames, got {serverData.length}"])
            ++ (if serverDataOctetsFor frames streamId == expectedConcat.size then []
                else [s!"{label}: expected {expectedConcat.size} server DATA octets, got {serverDataOctetsFor frames streamId}"])
            ++ (if trailerHeaders.length == 1 then []
                else [s!"{label}: expected one server trailing HEADERS frame, got {trailerHeaders.length}"])
            ++ (if updates == payloadSizes then []
                else [s!"{label}: expected {row8FrameCount} stream WINDOW_UPDATEs with exact per-frame payload increments, got {updates.length} updates"])
            ++ checkNoClientRsts label frames
            ++ checkNoRequestBodies label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row 9 — slow consumer backpressure and sibling progress -/

def row9ChunkCount : Nat := 128
def row9ChunkSize : Nat := 16384
def row9Seed : Nat := 163

def row9AHeaders : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-length", "2097152"),
   ("x-stream-id", "slow-a")]

def row9ATrailers : List (String × String) :=
  [("x-checksum", "slow-a-sum"), ("x-tail", "slow-a")]

def row9SHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "short-s")]

def row9STrailers : List (String × String) :=
  [("x-checksum", "short-sum")]

def row9Behavior (chunks : Array ByteArray)
    (gateAWindowFilled : Gate) (signalAWindowFilled : Signal)
    (chunksConsumed : Gate) (waiterA connWaiter : UpdateWaiter) (clientPush : Push) :
    H2Behavior := {
  onStream := fun ctx id req => do
    match req.path with
    | "/slow-a" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("content-length", "2097152"), ("x-stream-id", "slow-a")] false "200"
        let mut kept := true
        for index in [:row9ChunkCount] do
          if kept then do
            match chunks[index]? with
            | some chunk =>
                let onWait : IO Unit :=
                  if index == 3 then do
                    Gate.resolve gateAWindowFilled ctx.peerPush
                    Signal.resolve signalAWindowFilled ctx.peerPush
                  else pure ()
                let ok ← ctx.sendDataCredit id chunk false onWait
                if !ok then kept := false
            | none => pure ()
        if kept then
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await chunksConsumed)
          let _ ← ctx.sendTrailers id #[("x-checksum", "slow-a-sum"),
            ("x-tail", "slow-a")]
          pure ()
    | "/short-s" => do
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateAWindowFilled)
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "short-s")] false "200"
        let _ ← ctx.sendDataCredit id "short-one".toUTF8
        let _ ← ctx.sendDataCredit id "short-two".toUTF8
        let _ ← ctx.sendTrailers id #[("x-checksum", "short-sum")]
        pure ()
    | _ => pure ()
  onClientFrame := some fun _ctx _frame record => do
    waiterA.onClientFrame clientPush record
    connWaiter.onClientFrame clientPush record
    pure () }

def runSlowConsumerBackpressure : IO Bool := do
  let label := "http2nr-slow-consumer-backpressure"
  let chunks := makeChunks row9ChunkCount row9ChunkSize row9Seed
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let gateAWindowFilled ← Gate.new
      let signalAWindowFilled ← Signal.new
      let chunksConsumed ← Gate.new
      let waiterA ← UpdateWaiter.new row9ChunkCount (increment? := some row9ChunkSize)
      let connWaiter ← UpdateWaiter.new 3 (increment? := some row9ChunkSize)
      let behavior := row9Behavior chunks gateAWindowFilled signalAWindowFilled
        chunksConsumed waiterA connWaiter clientPush
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let opened ← IO.mkRef false
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              LeanIn.Task.Async.ofIO (UpdateWaiter.setTarget connWaiter 0)
              let before ← LeanIn.Task.Async.ofIO readRssKbStrict
              let openA ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/slow-a") .streaming
                (options := { retainBody := false })
              match openA with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream /slow-a failed: {describeFailure failure}"]
              | .ok handleA => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let idA? ← streamIdFromHandle label handleA failRef
                  match idA? with
                  | some idA => LeanIn.Task.Async.ofIO (UpdateWaiter.setTarget waiterA idA)
                  | none => pure ()
                  let headA ← TransportLeanin.Client.StreamHandle.next? handleA
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} A head" headA 200 row9AHeaders)
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/short-s") .streaming
                      (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} openStream /short-s failed: {describeFailure failure}"]
                  | .ok handleS => do
                      let sHead ← TransportLeanin.Client.StreamHandle.next? handleS
                      let sData1 ← TransportLeanin.Client.StreamHandle.next? handleS
                      let sData2 ← TransportLeanin.Client.StreamHandle.next? handleS
                      let sTrailers ← TransportLeanin.Client.StreamHandle.next? handleS
                      let sEnd ← TransportLeanin.Client.StreamHandle.next? handleS
                      let sNone ← TransportLeanin.Client.StreamHandle.next? handleS
                      let sAwait ← TransportLeanin.Client.StreamHandle.await handleS
                      let _ ← noteFailures failRef
                        (expectHeadEvent s!"{label} S head" sHead 200 row9SHeaders
                          ++ expectDataEvent s!"{label} S data one" sData1
                               "short-one".toUTF8
                          ++ expectDataEvent s!"{label} S data two" sData2
                               "short-two".toUTF8
                          ++ expectTrailersEvent s!"{label} S trailers" sTrailers
                               row9STrailers
                          ++ expectEndEvent s!"{label} S end" sEnd
                          ++ expectNextNone s!"{label} S after end" sNone
                          ++ expectAwaitEmptyBody s!"{label} S await" 200 row9SHeaders
                               row9STrailers sAwait)
                      let _ ← Signal.await signalAWindowFilled
                      let _ ← connWaiter.await
                      let framesMid ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                      let requestsMid ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                      let idA := idA?.getD 0
                      let sentAOctets := serverDataOctetsFor framesMid idA
                      let streamUpdatesA := clientWindowUpdates framesMid idA
                      let connUpdates := clientConnWindowUpdates framesMid
                      let connChunkUpdates := connUpdates.filter fun frame =>
                        frame.increment? == some row9ChunkSize
                      let failsMid : List String :=
                        (if sentAOctets > 0 then []
                         else [s!"{label}: peer wrote no DATA octets to paused stream {idA}"])
                        ++ (if sentAOctets <= Http.H2.defaultInitialWindowSize then []
                            else [s!"{label}: peer wrote {sentAOctets} DATA octets to paused stream {idA}, exceeding the {Http.H2.defaultInitialWindowSize}-octet stream window"])
                        ++ (if streamUpdatesA.isEmpty then []
                            else [s!"{label}: peer observed client stream WINDOW_UPDATE for paused stream {idA}: {reprStr (streamUpdatesA.map fun frame => frame.increment?)}"])
                        ++ (if !connChunkUpdates.isEmpty then []
                            else [s!"{label}: peer observed no connection WINDOW_UPDATE increment of {row9ChunkSize} for A's received DATA (connection updates: {reprStr (connUpdates.map fun frame => frame.increment?)})"])
                        ++ (if !(clientRsts framesMid).isEmpty then
                              [s!"{label}: peer observed client RST_STREAM during the paused phase: {reprStr ((clientRsts framesMid).map fun frame => (frame.streamId, frame.errorCode?))}"]
                            else [])
                      let _ ← noteFailures failRef failsMid
                      let _ ← noteFailures failRef
                        (if requestsMid.any (fun request => request.path == "/slow-a") then []
                         else [s!"{label}: peer recorded no /slow-a request"])
                      let after ← LeanIn.Task.Async.ofIO readRssKbStrict
                      LeanIn.Task.Async.ofIO do
                        match before, after with
                        | .ok b, .ok a => do
                            printEvidence label
                              s!"rss_before_kib={b} rss_after_kib={a} rss_delta_kib={a - b} paused_a_octets={sentAOctets} expected_body_octets={row9ChunkCount * row9ChunkSize}"
                            if a <= b + 8192 then pure ()
                            else
                              failRef.atomically do
                                let current ← get
                                set (current ++ [s!"{label}: paused VmRSS delta {a - b} KiB exceeds the 8192 KiB ceiling (before={b}, after={a})"])
                        | .error detail, _ =>
                            failRef.atomically do
                              let current ← get
                              set (current ++ [s!"{label}: VmRSS before unreadable: {detail}"])
                        | _, .error detail =>
                            failRef.atomically do
                              let current ← get
                              set (current ++ [s!"{label}: VmRSS after unreadable: {detail}"])
                      let mut dataFailures : List String := []
                      for index in [:row9ChunkCount] do
                        let out ← TransportLeanin.Client.StreamHandle.next? handleA
                        match chunks[index]? with
                        | some chunk =>
                            dataFailures := dataFailures
                              ++ expectDataEvent s!"{label} A data {index}" out chunk
                        | none => pure ()
                      let _ ← noteFailures failRef dataFailures
                      match idA? with
                      | some _ => waiterA.await
                      | none => pure ()
                      LeanIn.Task.Async.ofIO (peer.release chunksConsumed)
                      let trailsA ← TransportLeanin.Client.StreamHandle.next? handleA
                      let endA ← TransportLeanin.Client.StreamHandle.next? handleA
                      let noneA ← TransportLeanin.Client.StreamHandle.next? handleA
                      let awaitA ← TransportLeanin.Client.StreamHandle.await handleA
                      let _ ← noteFailures failRef
                        (expectTrailersEvent s!"{label} A trailers" trailsA row9ATrailers
                          ++ expectEndEvent s!"{label} A end" endA
                          ++ expectNextNone s!"{label} A after end" noneA
                          ++ expectAwaitEmptyBody s!"{label} A await" 200 row9AHeaders
                               row9ATrailers awaitA)
                      let closesBefore ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                      let _ ← noteFailures failRef
                        (if closesBefore.isEmpty then []
                         else [s!"{label}: peer observed connection close before Standalone.close: {closesBefore.toList}"])
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) =>
                     [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err =>
                     [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let wasOpened ← opened.get
        if !wasOpened then
          pure driverFailures
        else do
          let frames ← peer.framesSnapshot
          let requests ← peer.requestsSnapshot
          let accepts ← peer.acceptsCount
          let paths := requests.toList.map fun request => request.path
          let connIds := requests.toList.map fun request => request.connId
          let idA := ((requestForPath? requests "/slow-a").map fun request => request.streamId).getD 0
          let updatesA := clientWindowUpdates frames idA
          let expectedUpdates := List.replicate row9ChunkCount (some row9ChunkSize)
          let serverDataA := (serverFramesFor frames idA).filter fun frame =>
            frame.kind == "DATA"
          pure (driverFailures
            ++ (if accepts == 1 then []
                else [s!"{label}: expected 1 accepted connection, got {accepts}"])
            ++ (if paths == ["/slow-a", "/short-s"] then []
                else [s!"{label}: expected requests [/slow-a, /short-s], got {reprStr paths}"])
            ++ (if connIds == [0, 0] then []
                else [s!"{label}: expected both requests on connection 0, got {reprStr connIds}"])
            ++ (if serverDataA.length == row9ChunkCount then []
                else [s!"{label}: expected {row9ChunkCount} server DATA frames for A, got {serverDataA.length}"])
            ++ (if serverDataOctetsFor frames idA == row9ChunkCount * row9ChunkSize then []
                else [s!"{label}: expected {row9ChunkCount * row9ChunkSize} server DATA octets for A, got {serverDataOctetsFor frames idA}"])
            ++ (if updatesA.map (fun frame => frame.increment?) == expectedUpdates then []
                else [s!"{label}: expected {row9ChunkCount} stream A WINDOW_UPDATEs with increment {row9ChunkSize}, got {reprStr (updatesA.map fun frame => frame.increment?)}"])
            ++ checkNoClientRsts label frames
            ++ checkNoRequestBodies label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row 10 — cancel/deadline/reset scoping, GOAWAY drain, drain deadline and connection loss -/

def row10ConsumeEndStream (label : String) (headers : List (String × String))
    (body : String) (handle : StreamHandle) : LeanIn.Task.Async (List String) := do
  let head ← TransportLeanin.Client.StreamHandle.next? handle
  let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
  let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
  pure (expectHeadEvent s!"{label} head" head 200 headers
    ++ expectDataEvent s!"{label} data" dataOut body.toUTF8
    ++ expectEndEvent s!"{label} end" endOut
    ++ expectNextNone s!"{label} after end" noneOut
    ++ expectAwaitEmptyBody s!"{label} await" 200 headers [] awaitOut)

def row10ScopeBehavior (resetGate : Gate) (rstTracker : RstTracker) (clientPush : Push) :
    H2Behavior := {
  onStream := fun ctx id req => do
    match req.path with
    | "/sc-cancel" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("x-stream-id", "sc-cancel")] false "200"
        let _ ← ctx.sendDataCredit id "cancel-one".toUTF8
        ctx.awaitStreamReset id
        pure ()
    | "/sc-cancel-sib" =>
        row3SendSimple ctx id "sc-cancel-sib" ["sib-one", "sib-two"]
    | "/sc-deadline" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("x-stream-id", "sc-deadline")] false "200"
        let _ ← ctx.sendDataCredit id "deadline-one".toUTF8
        ctx.awaitStreamReset id
        pure ()
    | "/sc-deadline-sib" =>
        row3SendSimple ctx id "sc-deadline-sib" ["dsib-one", "dsib-two"]
    | "/sc-reset" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("x-stream-id", "sc-reset")] false "200"
        let _ ← ctx.sendDataCredit id "reset-one".toUTF8
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await resetGate)
        let _ ← ctx.sendRstStream id 7
        pure ()
    | "/sc-reset-sib" =>
        row3SendSimple ctx id "sc-reset-sib" ["rsib-one", "rsib-two"]
    | _ => pure ()
  onClientFrame := some fun _ctx _frame record => do
    if record.direction == "client" && record.kind == "RST_STREAM" then
      ioAsync (RstTracker.record rstTracker record.streamId clientPush)
    pure () }

def row10GoAwayBehavior (aboveSeen : Gate) : H2Behavior := {
  onStream := fun ctx id req => do
    match ctx.connId, req.path with
    | 0, "/above" => do
        ioAsync (Gate.resolve aboveSeen ctx.peerPush)
        pure ()
    | 0, "/below" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "below")] false "200"
        let _ ← ctx.sendDataCredit id "part1".toUTF8
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await aboveSeen)
        let _ ← ctx.sendGoAway 1 11
        let _ ← ctx.sendDataCredit id "part2".toUTF8
        let _ ← ctx.sendTrailers id #[("x-tail", "below")]
        pure ()
    | 1, "/fresh" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "fresh")] false "200"
        let _ ← ctx.sendDataCredit id "fresh".toUTF8 true
        pure ()
    | 1, "/fresh2" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "fresh2")] false "200"
        let _ ← ctx.sendDataCredit id "fresh2".toUTF8 true
        pure ()
    | _, _ => pure () }

def row10DrainDeadlineBehavior (goAwaySeen : Signal) : H2Behavior := {
  onStream := fun ctx id req => do
    match req.path with
    | "/held" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "held")] false "200"
        let _ ← ctx.sendDataCredit id "held-part".toUTF8
        let _ ← ctx.sendGoAway 1 11
        let _ ← ctx.enqueue {
          frameType := .ping
          flags := Http.H2.Codec.Flags.none
          streamId := 0
          payload := "drainpng".toUTF8 }
        pure ()
    | _ => pure ()
  onClientFrame := some fun ctx _frame record => do
    if record.direction == "client" && record.kind == "PING_ACK" then
      ioAsync (Signal.resolve goAwaySeen ctx.peerPush)
    pure () }

def row10LossBehavior : H2Behavior := {
  onStream := fun ctx id req => do
    match req.path with
    | "/loss" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "loss")] false "200"
        let _ ← ctx.sendDataCredit id "part".toUTF8
        ioAsync (ctx.closeAbrupt)
        pure ()
    | _ => pure () }

def runRow10ScopePhaseReal : IO (List String) := do
  let label := "http2nr-goaway-drain-loss-scoping scope"
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let resetGate ← Gate.new
  let rstTracker ← RstTracker.new
  let behavior := row10ScopeBehavior resetGate rstTracker clientPush
  withH2PeerFailures clientPush behavior label fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let opened ← IO.mkRef false
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig port .http2 (retryMaxAttempts := 1))
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          -- (a) cancel scoping with a completing sibling.
          match ← TransportLeanin.Client.Standalone.openStream standalone
              (getRequest port "/sc-cancel") .streaming
              (options := { retainBody := false }) with
          | .error failure =>
              noteFailures failRef [s!"{label} openStream /sc-cancel failed: {describeFailure failure}"]
          | .ok cancelHandle => do
              LeanIn.Task.Async.ofIO (opened.set true)
              let head ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let dataOut ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} cancel head" head 200
                    (row3Headers "sc-cancel")
                  ++ expectDataEvent s!"{label} cancel data" dataOut "cancel-one".toUTF8)
              let cancelOut ← TransportLeanin.Client.StreamHandle.cancel cancelHandle
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} cancel" cancelOut)
              let next1 ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let next2 ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let await1 ← TransportLeanin.Client.StreamHandle.await cancelHandle
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} cancel next?" isCancelledFailure
                    ".stream .cancelled" next1
                  ++ expectStreamFailure s!"{label} cancel sticky next?" isCancelledFailure
                    ".stream .cancelled" next2
                  ++ expectStreamFailure s!"{label} cancel await" isCancelledFailure
                    ".stream .cancelled" await1)
              let requests ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              match requestForPath? requests "/sc-cancel" with
              | some request =>
                  let _ ← RstTracker.await rstTracker request.streamId
                  pure ()
              | none => noteFailures failRef [s!"{label}: peer recorded no /sc-cancel request"]
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/sc-cancel-sib") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} openStream /sc-cancel-sib failed: {describeFailure failure}"]
              | .ok sibling => do
                  let sibFailures ← expectRow3Sibling s!"{label} cancel sibling"
                    "sc-cancel-sib" ["sib-one", "sib-two"] sibling
                  let _ ← noteFailures failRef sibFailures
          -- (b) deadline scoping with a completing sibling.
          match ← TransportLeanin.Client.Standalone.openStream standalone
              (getRequest port "/sc-deadline") .streaming
              (options := { retainBody := false }) with
          | .error failure =>
              noteFailures failRef [s!"{label} openStream /sc-deadline failed: {describeFailure failure}"]
          | .ok deadlineHandle => do
              LeanIn.Task.Async.ofIO (opened.set true)
              let head ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
              let dataOut ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} deadline head" head 200
                    (row3Headers "sc-deadline")
                  ++ expectDataEvent s!"{label} deadline data" dataOut "deadline-one".toUTF8)
              let deadlineOut ← TransportLeanin.Client.StreamHandle.deadline deadlineHandle
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} deadline" deadlineOut)
              let next1 ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
              let next2 ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
              let await1 ← TransportLeanin.Client.StreamHandle.await deadlineHandle
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} deadline next?" isDeadlineFailure
                    ".stream .deadline" next1
                  ++ expectStreamFailure s!"{label} deadline sticky next?"
                    isDeadlineFailure ".stream .deadline" next2
                  ++ expectStreamFailure s!"{label} deadline await" isDeadlineFailure
                    ".stream .deadline" await1)
              let requests ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              match requestForPath? requests "/sc-deadline" with
              | some request =>
                  let _ ← RstTracker.await rstTracker request.streamId
                  pure ()
              | none => noteFailures failRef [s!"{label}: peer recorded no /sc-deadline request"]
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/sc-deadline-sib") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} openStream /sc-deadline-sib failed: {describeFailure failure}"]
              | .ok sibling => do
                  let sibFailures ← expectRow3Sibling s!"{label} deadline sibling"
                    "sc-deadline-sib" ["dsib-one", "dsib-two"] sibling
                  let _ ← noteFailures failRef sibFailures
          -- (c) peer reset scoping with a completing sibling.
          match ← TransportLeanin.Client.Standalone.openStream standalone
              (getRequest port "/sc-reset") .streaming
              (options := { retainBody := false }) with
          | .error failure =>
              noteFailures failRef [s!"{label} openStream /sc-reset failed: {describeFailure failure}"]
          | .ok resetHandle => do
              LeanIn.Task.Async.ofIO (opened.set true)
              let head ← TransportLeanin.Client.StreamHandle.next? resetHandle
              let dataOut ← TransportLeanin.Client.StreamHandle.next? resetHandle
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} reset head" head 200
                    (row3Headers "sc-reset")
                  ++ expectDataEvent s!"{label} reset data" dataOut "reset-one".toUTF8)
              let _ ← LeanIn.Task.Async.ofIO (peer.release resetGate)
              let next1 ← TransportLeanin.Client.StreamHandle.next? resetHandle
              let next2 ← TransportLeanin.Client.StreamHandle.next? resetHandle
              let await1 ← TransportLeanin.Client.StreamHandle.await resetHandle
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} reset next?" (isResetStream 7)
                    "typed peer RST_STREAM code 7 failure" next1
                  ++ expectStreamFailure s!"{label} reset sticky next?" (isResetStream 7)
                    "typed peer RST_STREAM code 7 failure" next2
                  ++ expectStreamFailure s!"{label} reset await" (isResetStream 7)
                    "typed peer RST_STREAM code 7 failure" await1)
              let frames ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let requests ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              match requestForPath? requests "/sc-reset" with
              | some request =>
                  let serverRsts := frames.toList.filter fun frame =>
                    frame.direction == "server" && frame.kind == "RST_STREAM"
                      && frame.streamId == request.streamId
                  let _ ← noteFailures failRef
                    (if serverRsts.length == 1
                        && serverRsts.all (fun frame => frame.errorCode? == some 7) then []
                     else [s!"{label} (c): expected one server RST_STREAM code 7 for stream {request.streamId}, got {reprStr (serverRsts.map fun frame => frame.errorCode?)}"])
              | none => noteFailures failRef [s!"{label}: peer recorded no /sc-reset request"]
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/sc-reset-sib") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} openStream /sc-reset-sib failed: {describeFailure failure}"]
              | .ok sibling => do
                  let sibFailures ← expectRow3Sibling s!"{label} reset sibling"
                    "sc-reset-sib" ["rsib-one", "rsib-two"] sibling
                  let _ ← noteFailures failRef sibFailures
          let accepts ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let closesMid ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            ((if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
             ++ (if closesMid.isEmpty then []
                 else [s!"{label}: expected the connection to stay open, got closes {closesMid.toList}"]))
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) =>
                 [s!"{label} Standalone.close returned some error {reprStr err}"]
             | .error err =>
                 [s!"{label} Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let wasOpened ← opened.get
    if !wasOpened then
      pure driverFailures
    else do
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let paths := requests.toList.map fun request => request.path
      let connIds := requests.toList.map fun request => request.connId
      let cancelId? := (requestForPath? requests "/sc-cancel").map fun request => request.streamId
      let deadlineId? := (requestForPath? requests "/sc-deadline").map fun request => request.streamId
      let resetId? := (requestForPath? requests "/sc-reset").map fun request => request.streamId
      let allowedIds : List UInt32 := cancelId?.toList ++ deadlineId?.toList
      let rsts := clientRsts frames
      let expectedPaths := ["/sc-cancel", "/sc-cancel-sib", "/sc-deadline",
        "/sc-deadline-sib", "/sc-reset", "/sc-reset-sib"]
      pure (driverFailures
        ++ (if paths == expectedPaths then []
            else [s!"{label}: expected requests {reprStr expectedPaths}, got {reprStr paths}"])
        ++ (if connIds.all (fun id => id == 0) && connIds.length == expectedPaths.length then []
            else [s!"{label}: expected all requests on connection 0, got {reprStr connIds}"])
        ++ (if rsts.length == 2
              && rsts.all (fun frame => frame.errorCode? == some 8
                  && allowedIds.contains frame.streamId) then []
            else [s!"{label}: expected exactly two client RST_STREAM CANCEL frames for the cancel and deadline streams, got {reprStr (rsts.map fun frame => (frame.streamId, frame.errorCode?))}"])
        ++ (match resetId? with
            | some id =>
                if rsts.any (fun frame => frame.streamId == id) then
                  [s!"{label}: unexpected client RST_STREAM for the peer-reset stream {id}"]
                else []
            | none => [s!"{label}: peer recorded no /sc-reset request"])
        ++ checkNoRequestBodies label frames)

def runRow10GoAwayPhase : IO (List String) := do
  let label := "http2nr-goaway-drain-loss-scoping goaway"
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let aboveSeen ← Gate.new
  let behavior := row10GoAwayBehavior aboveSeen
  withH2PeerFailures clientPush behavior label fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let opened ← IO.mkRef false
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig port .http2 (retryMaxAttempts := 1))
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let openBelow ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/below") .streaming (options := { retainBody := false })
          let openAbove ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/above") .streaming (options := { retainBody := false })
          match openBelow, openAbove with
          | .ok below, .ok above => do
              LeanIn.Task.Async.ofIO (opened.set true)
              let belowHeaders := [("content-type", "text/plain"),
                ("x-stream-id", "below")]
              let head ← TransportLeanin.Client.StreamHandle.next? below
              let d1 ← TransportLeanin.Client.StreamHandle.next? below
              let d2 ← TransportLeanin.Client.StreamHandle.next? below
              let trails ← TransportLeanin.Client.StreamHandle.next? below
              let endOut ← TransportLeanin.Client.StreamHandle.next? below
              let noneOut ← TransportLeanin.Client.StreamHandle.next? below
              let awaitOut ← TransportLeanin.Client.StreamHandle.await below
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} below head" head 200 belowHeaders
                  ++ expectDataEvent s!"{label} below part1" d1 "part1".toUTF8
                  ++ expectDataEvent s!"{label} below part2" d2 "part2".toUTF8
                  ++ expectTrailersEvent s!"{label} below trailers" trails
                       [("x-tail", "below")]
                  ++ expectEndEvent s!"{label} below end" endOut
                  ++ expectNextNone s!"{label} below after end" noneOut
                  ++ expectAwaitEmptyBody s!"{label} below await" 200 belowHeaders
                       [("x-tail", "below")] awaitOut)
              let aboveNext ← TransportLeanin.Client.StreamHandle.next? above
              let aboveNext2 ← TransportLeanin.Client.StreamHandle.next? above
              let aboveAwait ← TransportLeanin.Client.StreamHandle.await above
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} above next?"
                    (isGoAwayUnprocessedStream 1)
                    ".stream (.transport (.goAwayUnprocessed 1))" aboveNext
                  ++ expectStreamFailure s!"{label} above sticky next?"
                    (isGoAwayUnprocessedStream 1)
                    ".stream (.transport (.goAwayUnprocessed 1))" aboveNext2
                  ++ expectStreamFailure s!"{label} above await"
                    (isGoAwayUnprocessedStream 1)
                    ".stream (.transport (.goAwayUnprocessed 1))" aboveAwait)
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/fresh") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} openStream /fresh failed: {describeFailure failure}"]
              | .ok freshHandle => do
                  let freshFailures ← row10ConsumeEndStream s!"{label} fresh"
                    [("content-type", "text/plain"), ("x-stream-id", "fresh")]
                    "fresh" freshHandle
                  let _ ← noteFailures failRef freshFailures
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/fresh2") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} openStream /fresh2 failed: {describeFailure failure}"]
              | .ok fresh2Handle => do
                  let fresh2Failures ← row10ConsumeEndStream s!"{label} fresh2"
                    [("content-type", "text/plain"), ("x-stream-id", "fresh2")]
                    "fresh2" fresh2Handle
                  let _ ← noteFailures failRef fresh2Failures
          | _, _ => do
              noteFailures failRef
                ((match openBelow with | .error failure => [s!"{label} openStream /below failed: {describeFailure failure}"] | _ => [])
                 ++ (match openAbove with | .error failure => [s!"{label} openStream /above failed: {describeFailure failure}"] | _ => []))
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) =>
                 [s!"{label} Standalone.close returned some error {reprStr err}"]
             | .error err =>
                 [s!"{label} Standalone.close returned error {reprStr err}"])
          let wasOpen ← LeanIn.Task.Async.ofIO opened.get
          if wasOpen then
            let _ ← peer.awaitCloses 2
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let wasOpened ← opened.get
    if !wasOpened then
      pure driverFailures
    else do
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let events ← peer.eventsSnapshot
      let paths := requests.toList.map fun request => request.path
      let connIds := requests.toList.map fun request => request.connId
      let aboveRequests := requests.toList.filter fun request =>
        request.path == "/above"
      let freshRequests := requests.toList.filter fun request =>
        request.path == "/fresh" || request.path == "/fresh2"
      let goAwayFrame? := frames.toList.findSome? fun frame =>
        if frame.direction == "server" && frame.kind == "GOAWAY"
            && frame.connId == 0 then some frame else none
      pure (driverFailures
        ++ (if accepts == 2 then []
            else [s!"{label}: expected 2 accepted connections, got {accepts}"])
        ++ (if paths == ["/below", "/above", "/fresh", "/fresh2"] then []
            else [s!"{label}: expected requests [/below, /above, /fresh, /fresh2], got {reprStr paths}"])
        ++ (if connIds == [0, 0, 1, 1] then []
            else [s!"{label}: expected connection ids [0, 0, 1, 1], got {reprStr connIds}"])
        ++ (if h2CloseEventsOk events 0 1 then []
            else [s!"{label}: expected connection 0 close before replacement accept 1, events {reprStr events.toList}"])
        ++ (if aboveRequests.length == 1 && aboveRequests.all (fun request => request.connId == 0)
              && aboveRequests.all (fun request => request.streamId == 3) then []
            else [s!"{label}: expected exactly one /above on connection 0 stream 3, got {reprStr (aboveRequests.map fun request => (request.connId, request.streamId))}"])
        ++ (if freshRequests.length == 2
              && freshRequests.all (fun request => request.connId == 1) then []
            else [s!"{label}: expected /fresh and /fresh2 only on connection 1, got {reprStr (freshRequests.map fun request => (request.connId, request.path))}"])
        ++ (match goAwayFrame? with
            | some frame =>
                (if frame.lastStreamId? == some 1 then []
                 else [s!"{label}: expected GOAWAY lastStreamId 1, got {reprStr frame.lastStreamId?}"])
                ++ (if frame.errorCode? == some 11 then []
                    else [s!"{label}: expected GOAWAY error code 11, got {reprStr frame.errorCode?}"])
            | none => [s!"{label}: peer recorded no server GOAWAY on connection 0"])
        ++ checkNoClientRsts label frames
        ++ checkNoRequestBodies label frames)

def runRow10DrainDeadlinePhase : IO (List String) := do
  let label := "http2nr-goaway-drain-loss-scoping drain-deadline"
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let (controls, hc) ← freshControlsWithClock e
  let clientPush := LeanIn.Runtime.sharedPush e
  let goAwaySent ← Signal.new
  let behavior := row10DrainDeadlineBehavior goAwaySent
  withH2PeerFailures clientPush behavior label fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let opened ← IO.mkRef false
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig port .http2 (drainDeadlineMs := 30)
          (retryMaxAttempts := 1))
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let openOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/held") .streaming
            (options := { retainBody := false })
          match openOut with
          | .error failure =>
              noteFailures failRef [s!"{label} openStream /held failed: {describeFailure failure}"]
          | .ok handle => do
              LeanIn.Task.Async.ofIO (opened.set true)
              let headers := [("content-type", "text/plain"),
                ("x-stream-id", "held")]
              let head ← TransportLeanin.Client.StreamHandle.next? handle
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} held head" head 200 headers
                  ++ expectDataEvent s!"{label} held data" dataOut "held-part".toUTF8)
              let _ ← Signal.await goAwaySent
              -- Observe the client-side PING ACK that follows GOAWAY so the lane has processed
              -- the GOAWAY and armed its injected drain timer before the clock advances.
              awaitHarnessPending hc 200
              let pending ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.pending hc)
              let armed := pending > 0
              if armed then do
                let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.advance hc)
                let next1 ← TransportLeanin.Client.StreamHandle.next? handle
                let next2 ← TransportLeanin.Client.StreamHandle.next? handle
                let await1 ← TransportLeanin.Client.StreamHandle.await handle
                let _ ← noteFailures failRef
                  (expectStreamFailure s!"{label} held next?" isDrainDeadlineStream
                      ".stream (.transport .drainDeadline)" next1
                    ++ expectStreamFailure s!"{label} held sticky next?"
                      isDrainDeadlineStream ".stream (.transport .drainDeadline)" next2
                    ++ expectStreamFailure s!"{label} held await" isDrainDeadlineStream
                      ".stream (.transport .drainDeadline)" await1)
              else
                noteFailures failRef
                  [s!"{label}: the injected drain deadline timer was never armed"]
              if armed then
                let _ ← peer.awaitCloses 1
              let closes ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
              let _ ← noteFailures failRef
                (if closes.contains 0 then []
                 else [s!"{label}: expected old connection 0 to close, got {reprStr closes.toList}"])
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) =>
                 [s!"{label} Standalone.close returned some error {reprStr err}"]
             | .error err =>
                 [s!"{label} Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let wasOpened ← opened.get
    if !wasOpened then
      pure driverFailures
    else do
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let closes ← peer.closesSnapshot
      let paths := requests.toList.map fun request => request.path
      let goAwayFrame? := frames.toList.findSome? fun frame =>
        if frame.direction == "server" && frame.kind == "GOAWAY" then some frame else none
      pure (driverFailures
        ++ (if accepts == 1 then []
            else [s!"{label}: expected 1 accepted connection, got {accepts}"])
        ++ (if paths == ["/held"] then []
            else [s!"{label}: expected request [/held], got {reprStr paths}"])
        ++ (if closes.contains 0 then []
            else [s!"{label}: expected peer to observe connection 0 close, got {reprStr closes.toList}"])
        ++ (match goAwayFrame? with
            | some frame =>
                if frame.lastStreamId? == some 1 && frame.errorCode? == some 11 then []
                else [s!"{label}: expected GOAWAY last 1 code 11, got {reprStr (frame.lastStreamId?, frame.errorCode?)}"]
            | none => [s!"{label}: peer recorded no server GOAWAY"])
        ++ checkNoClientRsts label frames)

def runRow10LossPhase : IO (List String) := do
  let label := "http2nr-goaway-drain-loss-scoping loss"
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  withH2PeerFailures clientPush row10LossBehavior label fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let opened ← IO.mkRef false
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig port .http2 (retryMaxAttempts := 1))
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let openOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/loss") .streaming
            (options := { retainBody := false })
          match openOut with
          | .error failure =>
              noteFailures failRef [s!"{label} openStream /loss failed: {describeFailure failure}"]
          | .ok handle => do
              LeanIn.Task.Async.ofIO (opened.set true)
              let headers := [("content-type", "text/plain"),
                ("x-stream-id", "loss")]
              let head ← TransportLeanin.Client.StreamHandle.next? handle
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} loss head" head 200 headers
                  ++ expectDataEvent s!"{label} loss data" dataOut "part".toUTF8)
              let next1 ← TransportLeanin.Client.StreamHandle.next? handle
              let next2 ← TransportLeanin.Client.StreamHandle.next? handle
              let await1 ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} loss next?" isConnectionLostStream
                    ".stream (.transport (.connectionLost detail)) with nonempty detail"
                    next1
                  ++ expectStreamFailure s!"{label} loss sticky next?"
                    isConnectionLostStream
                    ".stream (.transport (.connectionLost detail)) with nonempty detail"
                    next2
                  ++ expectStreamFailure s!"{label} loss await" isConnectionLostStream
                    ".stream (.transport (.connectionLost detail)) with nonempty detail"
                    await1)
              let _ ← peer.awaitCloses 1
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) =>
                 [s!"{label} Standalone.close returned some error {reprStr err}"]
             | .error err =>
                 [s!"{label} Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let wasOpened ← opened.get
    if !wasOpened then
      pure driverFailures
    else do
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let paths := requests.toList.map fun request => request.path
      let closes ← peer.closesSnapshot
      pure (driverFailures
        ++ (if accepts == 1 then []
            else [s!"{label}: expected 1 accepted connection, got {accepts}"])
        ++ (if paths == ["/loss"] then []
            else [s!"{label}: expected request [/loss] without replay, got {reprStr paths}"])
        ++ (if closes.contains 0 then []
            else [s!"{label}: expected peer to observe connection 0 close, got {reprStr closes.toList}"])
        ++ checkNoClientRsts label frames)

/-! ## Row 11 — large 16 MiB range streams with a paused slow reader -/

def row11ChunkCount : Nat := 1024
def row11ChunkSize : Nat := 16384
def row11ASeed : Nat := 211
def row11BSeed : Nat := 223
def row11PaletteSize : Nat := 251

def row11ChunkAt (palette : Array ByteArray) (seed index : Nat) : ByteArray :=
  palette[(seed + index * 37) % row11PaletteSize]?.getD ByteArray.empty

def row11AHeaders : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-range", "bytes 0-16777215/16777216"),
   ("content-length", "16777216"),
   ("x-stream-id", "nr-range-a")]

def row11ATrailers : List (String × String) :=
  [("x-checksum", "nr-range-a-sum"), ("x-tail", "nr-range-a")]

def row11BHeaders : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-range", "bytes 16777216-33554431/33554432"),
   ("content-length", "16777216"),
   ("x-stream-id", "nr-range-b")]

def row11BTrailers : List (String × String) :=
  [("x-checksum", "nr-range-b-sum"), ("x-tail", "nr-range-b")]

def row11EHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "nr-range-e")]

def row11ETrailers : List (String × String) :=
  [("x-checksum", "e-sum")]

def row11Behavior (palette : Array ByteArray) (gateAWindowFilled aConsumed bConsumed : Gate)
    (waiterA waiterB : UpdateWaiter) (clientPush : Push) : H2Behavior := {
  recordPayloads := false
  onStream := fun ctx id req => do
    match req.path with
    | "/range-a" => do
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("content-range", "bytes 0-16777215/16777216"),
          ("content-length", "16777216"),
          ("x-stream-id", "nr-range-a")] false "200"
        let mut kept := true
        for index in [:row11ChunkCount] do
          if kept then do
            let chunk := row11ChunkAt palette row11ASeed index
            let onWait : IO Unit :=
              if index == 3 then do
                Gate.resolve gateAWindowFilled ctx.peerPush
              else pure ()
            let ok ← ctx.sendDataCredit id chunk false onWait
            if !ok then kept := false
        if kept then
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await aConsumed)
          let _ ← ctx.sendTrailers id #[("x-checksum", "nr-range-a-sum"),
            ("x-tail", "nr-range-a")]
          pure ()
    | "/range-b" => do
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateAWindowFilled)
        let _ ← ctx.sendHeaders id #[("content-type", "application/octet-stream"),
          ("content-range", "bytes 16777216-33554431/33554432"),
          ("content-length", "16777216"),
          ("x-stream-id", "nr-range-b")] false "200"
        let mut kept := true
        for index in [:row11ChunkCount] do
          if kept then do
            let chunk := row11ChunkAt palette row11BSeed index
            let ok ← ctx.sendDataCredit id chunk
            if !ok then kept := false
        if kept then
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await bConsumed)
          let _ ← ctx.sendTrailers id #[("x-checksum", "nr-range-b-sum"),
            ("x-tail", "nr-range-b")]
          pure ()
    | "/range-e" => do
        let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
          ("x-stream-id", "nr-range-e")] false "200"
        let _ ← ctx.sendDataCredit id "range-e-body".toUTF8
        let _ ← ctx.sendTrailers id #[("x-checksum", "e-sum")]
        pure ()
    | _ => pure ()
  onClientFrame := some fun _ctx _frame record => do
    waiterA.onClientFrame clientPush record
    waiterB.onClientFrame clientPush record
    pure () }

def row11ChunkChecksum (index : Nat) (bytes : ByteArray) : Nat :=
  if bytes.size == 0 then index
  else
    (index * 131 + bytes.size * 17 + (bytes.get! 0).toNat + (bytes.get! (bytes.size - 1)).toNat + 7) % 1000003

def runLargeRangeSlowReader : IO Bool := do
  let label := "http2nr-large-range-slow-reader"
  let palette : Array ByteArray :=
    (Array.range row11PaletteSize).map fun start => patternBytes row11ChunkSize start
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let gateAWindowFilled ← Gate.new
      let aConsumed ← Gate.new
      let bConsumed ← Gate.new
      let waiterA ← UpdateWaiter.new row11ChunkCount (increment? := some row11ChunkSize)
      let waiterB ← UpdateWaiter.new row11ChunkCount (increment? := some row11ChunkSize)
      let behavior := row11Behavior palette gateAWindowFilled aConsumed bConsumed
        waiterA waiterB clientPush
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let opened ← IO.mkRef false
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let before ← LeanIn.Task.Async.ofIO readRssKbStrict
              let reqA ← LeanIn.Task.Async.ofIO
                (makeRequestIO port "/range-a"
                  [("range", "bytes=0-16777215"), ("x-signature", "r240-range-a")])
              match ← TransportLeanin.Client.Standalone.openStream standalone reqA
                  .streaming (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream /range-a failed: {describeFailure failure}"]
              | .ok handleA => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let idA? ← streamIdFromHandle label handleA failRef
                  match idA? with
                  | some idA => LeanIn.Task.Async.ofIO (UpdateWaiter.setTarget waiterA idA)
                  | none => pure ()
                  let headA ← TransportLeanin.Client.StreamHandle.next? handleA
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} A head" headA 200 row11AHeaders)
                  let reqB ← LeanIn.Task.Async.ofIO
                    (makeRequestIO port "/range-b"
                      [("range", "bytes=16777216-33554431"),
                       ("x-signature", "r240-range-b")])
                  match ← TransportLeanin.Client.Standalone.openStream standalone reqB
                      .streaming (options := { retainBody := false }) with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} openStream /range-b failed: {describeFailure failure}"]
                  | .ok handleB => do
                      let idB? ← streamIdFromHandle label handleB failRef
                      match idB? with
                      | some idB => LeanIn.Task.Async.ofIO (UpdateWaiter.setTarget waiterB idB)
                      | none => pure ()
                      -- Consume B fully while A is paused after its head.
                      let headB ← TransportLeanin.Client.StreamHandle.next? handleB
                      let _ ← noteFailures failRef
                        (expectHeadEvent s!"{label} B head" headB 200 row11BHeaders)
                      let mut bFailures : List String := []
                      let mut bExpectedChecksum := 0
                      let mut bActualChecksum := 0
                      let mut bCount := 0
                      for index in [:row11ChunkCount] do
                        let out ← TransportLeanin.Client.StreamHandle.next? handleB
                        let expected := row11ChunkAt palette row11BSeed index
                        bFailures := bFailures
                          ++ expectDataEvent s!"{label} B data {index}" out expected
                        bExpectedChecksum :=
                          (bExpectedChecksum + row11ChunkChecksum index expected) % 1000003
                        match out with
                        | .ok (some (.data bytes)) => do
                            bCount := bCount + 1
                            bActualChecksum :=
                              (bActualChecksum + row11ChunkChecksum index bytes) % 1000003
                        | _ => pure ()
                      let _ ← noteFailures failRef
                        (bFailures
                         ++ (if bCount == row11ChunkCount then []
                             else [s!"{label}: B delivered {bCount} DATA chunks, expected {row11ChunkCount}"])
                         ++ (if bActualChecksum == bExpectedChecksum then []
                             else [s!"{label}: B ordered chunk checksum {bActualChecksum} differs from expected {bExpectedChecksum}"]))
                      match idB? with
                      | some _ => waiterB.await
                      | none => pure ()
                      LeanIn.Task.Async.ofIO (peer.release bConsumed)
                      let bTrails ← TransportLeanin.Client.StreamHandle.next? handleB
                      let bEnd ← TransportLeanin.Client.StreamHandle.next? handleB
                      let bNone ← TransportLeanin.Client.StreamHandle.next? handleB
                      let bAwait ← TransportLeanin.Client.StreamHandle.await handleB
                      let _ ← noteFailures failRef
                        (expectTrailersEvent s!"{label} B trailers" bTrails row11BTrailers
                          ++ expectEndEvent s!"{label} B end" bEnd
                          ++ expectNextNone s!"{label} B after end" bNone
                          ++ expectAwaitEmptyBody s!"{label} B await" 200 row11BHeaders
                               row11BTrailers bAwait)
                      let framesMid ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                      let idA := idA?.getD 0
                      let sentAOctets := serverDataOctetsFor framesMid idA
                      let streamUpdatesA := clientWindowUpdates framesMid idA
                      let streamUpdatesB := clientWindowUpdates framesMid (idB?.getD 0)
                      let connUpdates := clientConnWindowUpdates framesMid
                      let failsMid : List String :=
                        (if sentAOctets > 0 then []
                         else [s!"{label}: peer wrote no DATA octets to paused stream {idA}"])
                        ++ (if sentAOctets <= Http.H2.defaultInitialWindowSize then []
                            else [s!"{label}: peer wrote {sentAOctets} DATA octets to paused stream {idA}, exceeding the {Http.H2.defaultInitialWindowSize}-octet stream window"])
                        ++ (if streamUpdatesA.isEmpty then []
                            else [s!"{label}: peer observed client stream WINDOW_UPDATE for paused stream {idA}: {reprStr (streamUpdatesA.map fun frame => frame.increment?)}"])
                        ++ (if !streamUpdatesB.isEmpty then []
                            else [s!"{label}: peer observed no stream WINDOW_UPDATE for B"])
                        ++ (if !connUpdates.isEmpty then []
                            else [s!"{label}: peer observed no connection WINDOW_UPDATE during the paused phase"])
                        ++ (if !(clientRsts framesMid).isEmpty then
                              [s!"{label}: peer observed client RST_STREAM during the paused phase: {reprStr ((clientRsts framesMid).map fun frame => (frame.streamId, frame.errorCode?))}"]
                            else [])
                      let _ ← noteFailures failRef failsMid
                      let after ← LeanIn.Task.Async.ofIO readRssKbStrict
                      LeanIn.Task.Async.ofIO do
                        match before, after with
                        | .ok b, .ok a => do
                            printEvidence label
                              s!"rss_before_kib={b} rss_after_kib={a} rss_delta_kib={a - b} paused_a_octets={sentAOctets} stream_octets={row11ChunkCount * row11ChunkSize}"
                            if a <= b + 8192 then pure ()
                            else
                              failRef.atomically do
                                let current ← get
                                set (current ++ [s!"{label}: paused VmRSS delta {a - b} KiB exceeds the 8192 KiB ceiling (before={b}, after={a})"])
                        | .error detail, _ =>
                            failRef.atomically do
                              let current ← get
                              set (current ++ [s!"{label}: VmRSS before unreadable: {detail}"])
                        | _, .error detail =>
                            failRef.atomically do
                              let current ← get
                              set (current ++ [s!"{label}: VmRSS after unreadable: {detail}"])
                      -- Resume A: exact chunks, order, count and checksum.
                      let mut aFailures : List String := []
                      let mut aExpectedChecksum := 0
                      let mut aActualChecksum := 0
                      let mut aCount := 0
                      for index in [:row11ChunkCount] do
                        let out ← TransportLeanin.Client.StreamHandle.next? handleA
                        let expected := row11ChunkAt palette row11ASeed index
                        aFailures := aFailures
                          ++ expectDataEvent s!"{label} A data {index}" out expected
                        aExpectedChecksum :=
                          (aExpectedChecksum + row11ChunkChecksum index expected) % 1000003
                        match out with
                        | .ok (some (.data bytes)) => do
                            aCount := aCount + 1
                            aActualChecksum :=
                              (aActualChecksum + row11ChunkChecksum index bytes) % 1000003
                        | _ => pure ()
                      let _ ← noteFailures failRef
                        (aFailures
                         ++ (if aCount == row11ChunkCount then []
                             else [s!"{label}: A delivered {aCount} DATA chunks, expected {row11ChunkCount}"])
                         ++ (if aActualChecksum == aExpectedChecksum then []
                             else [s!"{label}: A ordered chunk checksum {aActualChecksum} differs from expected {aExpectedChecksum}"]))
                      match idA? with
                      | some _ => waiterA.await
                      | none => pure ()
                      LeanIn.Task.Async.ofIO (peer.release aConsumed)
                      let aTrails ← TransportLeanin.Client.StreamHandle.next? handleA
                      let aEnd ← TransportLeanin.Client.StreamHandle.next? handleA
                      let aNone ← TransportLeanin.Client.StreamHandle.next? handleA
                      let aAwait ← TransportLeanin.Client.StreamHandle.await handleA
                      let _ ← noteFailures failRef
                        (expectTrailersEvent s!"{label} A trailers" aTrails row11ATrailers
                          ++ expectEndEvent s!"{label} A end" aEnd
                          ++ expectNextNone s!"{label} A after end" aNone
                          ++ expectAwaitEmptyBody s!"{label} A await" 200 row11AHeaders
                               row11ATrailers aAwait)
                      let closesBefore ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                      let _ ← noteFailures failRef
                        (if closesBefore.isEmpty then []
                         else [s!"{label}: peer observed connection close before Standalone.close: {closesBefore.toList}"])
                      -- Following request E reuses the same connection.
                      let reqE ← LeanIn.Task.Async.ofIO
                        (makeRequestIO port "/range-e"
                          [("range", "bytes=0-65535"), ("x-signature", "r240-e")])
                      match ← TransportLeanin.Client.Standalone.openStream standalone reqE
                          .streaming (options := { retainBody := false }) with
                      | .error failure =>
                          noteFailures failRef
                            [s!"{label} openStream /range-e failed: {describeFailure failure}"]
                      | .ok handleE => do
                          let headE ← TransportLeanin.Client.StreamHandle.next? handleE
                          let dataE ← TransportLeanin.Client.StreamHandle.next? handleE
                          let trailsE ← TransportLeanin.Client.StreamHandle.next? handleE
                          let endE ← TransportLeanin.Client.StreamHandle.next? handleE
                          let noneE ← TransportLeanin.Client.StreamHandle.next? handleE
                          let awaitE ← TransportLeanin.Client.StreamHandle.await handleE
                          let _ ← noteFailures failRef
                            (expectHeadEvent s!"{label} E head" headE 200 row11EHeaders
                              ++ expectDataEvent s!"{label} E data" dataE "range-e-body".toUTF8
                              ++ expectTrailersEvent s!"{label} E trailers" trailsE row11ETrailers
                              ++ expectEndEvent s!"{label} E end" endE
                              ++ expectNextNone s!"{label} E after end" noneE
                              ++ expectAwaitEmptyBody s!"{label} E await" 200 row11EHeaders
                                   row11ETrailers awaitE)
                      let acceptsE ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                      let _ ← noteFailures failRef
                        (if acceptsE == 1 then []
                         else [s!"{label}: expected 1 accepted connection after E, got {acceptsE}"])
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) =>
                     [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err =>
                     [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let wasOpened ← opened.get
        if !wasOpened then
          pure driverFailures
        else do
          let frames ← peer.framesSnapshot
          let requests ← peer.requestsSnapshot
          let accepts ← peer.acceptsCount
          let paths := requests.toList.map fun request => request.path
          let connIds := requests.toList.map fun request => request.connId
          let idA := ((requestForPath? requests "/range-a").map fun request => request.streamId).getD 0
          let updatesA := clientWindowUpdates frames idA
          let expectedUpdates := List.replicate row11ChunkCount (some row11ChunkSize)
          let serverDataA := (serverFramesFor frames idA).filter fun frame =>
            frame.kind == "DATA"
          let requestFailures : List String :=
            requests.toList.flatMap fun request =>
              let tag := s!"{label} request {request.path}"
              (if request.method == "GET" then []
               else [s!"{tag}: expected :method GET, got {reprStr request.method}"])
              ++ (if request.endStream then []
                  else [s!"{tag}: expected request HEADERS with END_STREAM"])
              ++ (match request.path with
                  | "/range-a" =>
                      (if requestField? request "range" == some "bytes=0-16777215" then []
                       else [s!"{tag}: expected range bytes=0-16777215, got {reprStr (requestField? request "range")}"])
                      ++ (if requestField? request "x-signature" == some "r240-range-a" then []
                          else [s!"{tag}: expected x-signature r240-range-a"])
                  | "/range-b" =>
                      (if requestField? request "range" == some "bytes=16777216-33554431" then []
                       else [s!"{tag}: expected range bytes=16777216-33554431, got {reprStr (requestField? request "range")}"])
                      ++ (if requestField? request "x-signature" == some "r240-range-b" then []
                          else [s!"{tag}: expected x-signature r240-range-b"])
                  | "/range-e" =>
                      (if requestField? request "range" == some "bytes=0-65535" then []
                       else [s!"{tag}: expected range bytes=0-65535, got {reprStr (requestField? request "range")}"])
                      ++ (if requestField? request "x-signature" == some "r240-e" then []
                          else [s!"{tag}: expected x-signature r240-e"])
                  | _ => [s!"{tag}: unexpected request path"])
          pure (driverFailures
            ++ (if accepts == 1 then []
                else [s!"{label}: expected 1 accepted connection, got {accepts}"])
            ++ (if paths == ["/range-a", "/range-b", "/range-e"] then []
                else [s!"{label}: expected requests [/range-a, /range-b, /range-e], got {reprStr paths}"])
            ++ (if connIds == [0, 0, 0] then []
                else [s!"{label}: expected all requests on connection 0, got {reprStr connIds}"])
            ++ (if serverDataA.length == row11ChunkCount then []
                else [s!"{label}: expected {row11ChunkCount} server DATA frames for A, got {serverDataA.length}"])
            ++ (if serverDataOctetsFor frames idA == row11ChunkCount * row11ChunkSize then []
                else [s!"{label}: expected {row11ChunkCount * row11ChunkSize} server DATA octets for A, got {serverDataOctetsFor frames idA}"])
            ++ (if updatesA.map (fun frame => frame.increment?) == expectedUpdates then []
                else [s!"{label}: expected {row11ChunkCount} stream A WINDOW_UPDATEs with increment {row11ChunkSize}, got {reprStr (updatesA.map fun frame => frame.increment?)}"])
            ++ requestFailures
            ++ checkNoRequestBodies label frames
            ++ checkNoClientRsts label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row 10 orchestration -/

def runRow10 : IO Bool := do
  let label := "http2nr-goaway-drain-loss-scoping"
  let fScope ← runRow10ScopePhaseReal
  let fGoAway ← runRow10GoAwayPhase
  let fDrain ← runRow10DrainDeadlinePhase
  let fLoss ← runRow10LossPhase
  finishRow label (fScope ++ fGoAway ++ fDrain ++ fLoss)

end ClientHttp2NonRetainingContract
def main : IO UInt32 := do
  let mut ok := true
  for run in [
      ClientHttp2NonRetainingContract.runDefaultRetainingControl,
      ClientHttp2NonRetainingContract.runEventOrderNoRetention,
      ClientHttp2NonRetainingContract.runAwaitSemantics,
      ClientHttp2NonRetainingContract.runMaxBodyBytes,
      ClientHttp2NonRetainingContract.runEndReuse,
      ClientHttp2NonRetainingContract.runNonstreamingRefusals,
      ClientHttp2NonRetainingContract.runConcurrentLargeRange,
      ClientHttp2NonRetainingContract.runLongLivedSse,
      ClientHttp2NonRetainingContract.runSlowConsumerBackpressure,
      ClientHttp2NonRetainingContract.runRow10,
      ClientHttp2NonRetainingContract.runLargeRangeSlowReader] do
    let passed ← run
    if !passed then ok := false
  if ok then pure 0 else pure 1

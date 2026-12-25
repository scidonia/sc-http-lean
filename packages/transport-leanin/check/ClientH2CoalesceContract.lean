/-
  Behavior contract for opt-in HTTP/2 response-DATA coalescing on the public
  `TransportLeanin.Client` facade.

  Actor: Lean caller tasks on an owner `LeanIn.Runtime.Executor` driving the public
  `TransportLeanin.Client` `Standalone` and `Client` `openStream` entries with `kind := .streaming`
  and `StreamOptions.coalesceChunkSize`, reading the owner-bound `StreamHandle`
  `next?`/`await`/`cancel`/`deadline`/`streamId?` outcomes; the wire actor is the check-owned
  in-process loopback h2c peer on `127.0.0.1` at an ephemeral port for the HTTP/2 rows and a
  compact check-owned in-process loopback HTTP/1.1 peer on `127.0.0.1` at an ephemeral port for
  the HTTP/1.1 preservation row.

  Boundary: public `Standalone.new`/`openStream`/`close`, `Client.new`/`openStream`/`close`,
  `StreamHandle` operations and typed outcomes; `StreamOptions.coalesceChunkSize`,
  `retainBody` and `maxBodyBytes`; typed `Http.Session.StreamPolicyFailure`/`StreamRefusal`/
  `StreamEvent` outcomes; the peers' recorded accepted connections and connection ids, decoded
  request HEADERS, per-stream recorded DATA frames (direction, stream id, flags, wire payload
  size, application payload octets), client frames (SETTINGS, DATA, WINDOW_UPDATE with stream id
  and increment, RST_STREAM with stream id and error code, GOAWAY), peer-observed stream and
  connection receive credit, HTTP/1.1 sent wire bytes, and process resident memory read from
  `/proc/self/status` `VmRSS`. No private connection, handle, queue, lane, mutex or backend state
  is named or read.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `HC1`: a lone small non-retaining DATA piece is delivered promptly without waiting for the
    coalescing target or for later network frames.
  * `HC2`: multiple already-queued small DATA pieces coalesce up to the target with exact
    boundaries, ordering, totals and stream credit, in non-retaining and retaining modes, beside
    a default per-frame control and a queued-window-bounded stream.
  * `HC3`: partial queued data flushes on idle/end, queue ordering is preserved, empty and
    padding-only DATA frames are omitted without splitting coalescing, and exact application and
    wire credit totals hold.
  * `HC4`: lone oversize piece, target-equal pieces and 16 KiB-frame controls, with the advertised
    frame and window limits recorded as evidence.
  * `HC5`: cumulative `maxBodyBytes` counting over coalesced events, sticky refusal, stream
    scoped reset, sibling progress, connection reuse, exact and under-bound acceptance and cached
    await semantics.
  * `HC6`: non-retaining summed wire credit including padding, no stream credit before
    consumption, padded coalesced delivery, and flat memory over a long coalesced stream.
  * `HC7`: peer reset, GOAWAY, caller cancel/deadline and abrupt loss with queued coalesced data,
    preserving queued delivery and exact typed terminal scoping.
  * `HC8`: default retaining and non-retaining per-frame preservation controls, HTTP/1.1
    unchanged with and without the option, and the cleartext/TLS scope note.

  Run from `packages/transport-leanin`:
    lake build transport-leanin-client-h2-coalesce-contract &&
    lake exe transport-leanin-client-h2-coalesce-contract

  The check uses no wall-clock sleep, elapsed-time assertion, external process, C peer, TLS or
  public network; ordering and queued-before-pop conditions are enforced through
  `LeanIn.Task.Join` cells, gates, mutexes and peer frame observations.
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

namespace ClientH2CoalesceContract

abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error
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

def isConnectionLostStream : PolicyFailure → Bool
  | .stream (.transport (.connectionLost detail)) => !detail.isEmpty
  | _ => false

def isGoAwayUnprocessedStream (lastStreamId : UInt32) : PolicyFailure → Bool
  | .stream (.transport (.goAwayUnprocessed id)) => id == lastStreamId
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
    (expectedStatus : Nat) (expectedVersion : Nat)
    (expectedHeaders : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.head response)) =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected head status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if response.version.major != expectedVersion then
          [s!"{label}: expected head version major {expectedVersion}, got {response.version.major}"]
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
    (expectedBody : ByteArray) (offset length : Nat) : List String :=
  match outcome with
  | .ok (some (.data bytes)) =>
      if bytes.size != length then
        [s!"{label}: expected a {length}-octet data piece at offset {offset}, got {bytes.size} octets"]
      else
        let expected := expectedBody.extract offset (offset + length)
        if bytesEqual expected bytes then []
        else [s!"{label}: data piece at offset {offset} ({length} octets) differs from the expected pattern"]
  | .ok event => [s!"{label}: expected data event at offset {offset}, got {describeStreamEvent? event}"]
  | .error failure =>
      [s!"{label}: expected data event at offset {offset}, got error {describeFailure failure}"]

def expectDataSize (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expectedSize : Nat) : List String :=
  match outcome with
  | .ok (some (.data bytes)) =>
      if bytes.size == expectedSize then []
      else [s!"{label}: expected a {expectedSize}-octet data piece, got {bytes.size} octets"]
  | .ok event => [s!"{label}: expected data event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected data event, got error {describeFailure failure}"]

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

def expectAwaitRetained (label : String) (expectedStatus expectedVersion : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String))
    (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      (if response.version.major != expectedVersion then
        [s!"{label}: expected response version major {expectedVersion}, got {response.version.major}"]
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

def expectAwaitEmptyBody (label : String) (expectedStatus expectedVersion : Nat)
    (expectedHeaders : List (String × String)) (expectedTrailers : List (String × String))
    (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      (if response.version.major != expectedVersion then
        [s!"{label}: expected response version major {expectedVersion}, got {response.version.major}"]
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

def expectAwaitCached (label : String) (expectedStatus expectedVersion : Nat)
    (expectedHeaders : List (String × String)) (expectedTrailers : List (String × String))
    (first second : Except PolicyFailure Response) : List String :=
  expectAwaitEmptyBody s!"{label} first" expectedStatus expectedVersion expectedHeaders
      expectedTrailers first
    ++ expectAwaitEmptyBody s!"{label} repeated" expectedStatus expectedVersion expectedHeaders
      expectedTrailers second
    ++ (match first, second with
        | .ok a, .ok b =>
            if responsesEqual a b then []
            else [s!"{label}: repeated await returned a different cached response: first=({describeResponse a}), second=({describeResponse b})"]
        | _, _ => [])

def noteFailures (ref : Std.Mutex (List String)) (failures : List String) :
    LeanIn.Task.Async Unit :=
  LeanIn.Task.Async.ofIO do
    if !failures.isEmpty then
      ref.atomically do
        let current ← get
        set (current ++ failures)

/-! ## Join cells, gates, waiters and readiness -/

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

def Gate.resolved (gate : Gate) : IO Bool :=
  gate.released.atomically do pure (← get)

def ioAsync {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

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

partial def makeSignalsFrom (count : Nat) (acc : Array Signal) : IO (Array Signal) := do
  if acc.size < count then do
    let signal ← Signal.new
    makeSignalsFrom count (acc.push signal)
  else
    pure acc

def makeSignals (count : Nat) : IO (Array Signal) := makeSignalsFrom count #[]

partial def makeGatesFrom (count : Nat) (acc : Array Gate) : IO (Array Gate) := do
  if acc.size < count then do
    let gate ← Gate.new
    makeGatesFrom count (acc.push gate)
  else
    pure acc

def makeGates (count : Nat) : IO (Array Gate) := makeGatesFrom count #[]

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

def concatChunks (chunks : Array ByteArray) : ByteArray :=
  chunks.foldl (fun acc chunk => acc ++ chunk) ByteArray.empty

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
  flags : UInt32 := 0
  padded : Bool := false
  payload : ByteArray := ByteArray.empty
  wirePayloadSize : Nat := 0
  payloadSize : Nat := 0
  path? : Option String := none
  increment? : Option Nat := none
  errorCode? : Option UInt32 := none
  lastStreamId? : Option UInt32 := none

structure H2RequestRecord where
  connId : Nat
  streamId : UInt32
  method : String
  path : String
  fields : List (String × String)
  endStream : Bool

structure FrameWaiter where
  pred : H2FrameRecord → Bool
  targetCount : Nat
  count : Std.Mutex Nat
  signal : Signal

def FrameWaiter.new (pred : H2FrameRecord → Bool) (targetCount : Nat) :
    IO FrameWaiter := do
  pure { pred := pred
         targetCount := targetCount
         count := ← Std.Mutex.new (0 : Nat)
         signal := ← Signal.new }

def FrameWaiter.await (waiter : FrameWaiter) : LeanIn.Task.Async Unit :=
  Signal.await waiter.signal

def FrameWaiter.onRecord (waiter : FrameWaiter) (push : Push)
    (record : H2FrameRecord) : LeanIn.Task.EAsync IO.Error Unit := do
  if waiter.pred record then do
    let reached ← ioAsync (waiter.count.atomically do
      let current ← get
      let next := current + 1
      set next
      pure (next == waiter.targetCount))
    if reached then
      ioAsync (Signal.resolve waiter.signal push)
  pure ()

structure WaiterRegistry where
  waiters : Std.Mutex (Array FrameWaiter)

def WaiterRegistry.new : IO WaiterRegistry := do
  pure { waiters := ← Std.Mutex.new (#[] : Array FrameWaiter) }

def WaiterRegistry.add (registry : WaiterRegistry)
    (pred : H2FrameRecord → Bool) (targetCount : Nat) : IO FrameWaiter := do
  let waiter ← FrameWaiter.new pred targetCount
  registry.waiters.atomically do
    set ((← get).push waiter)
  pure waiter

def WaiterRegistry.onFrame (registry : WaiterRegistry) (push : Push)
    (record : H2FrameRecord) : LeanIn.Task.EAsync IO.Error Unit := do
  let waiters ← ioAsync (registry.waiters.atomically do pure (← get))
  for waiter in waiters do
    waiter.onRecord push record
  pure ()

def isClientStreamUpdate (streamId : UInt32) (increments : List Nat)
    (record : H2FrameRecord) : Bool :=
  record.direction == "client" && record.kind == "WINDOW_UPDATE"
    && record.streamId == streamId
    && (match record.increment? with
        | some n => increments.contains n
        | none => false)

def isConnUpdate (increments : List Nat) (record : H2FrameRecord) : Bool :=
  isClientStreamUpdate 0 increments record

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
  closeState : Std.Mutex (Array Nat)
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
    flags := frame.flags.raw.toNat.toUInt32
    padded :=
      (frame.frameType == .data || frame.frameType == .headers)
        && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.padded
    payload := appPayload
    wirePayloadSize := frame.payload.size
    payloadSize := appPayload.size
    path? :=
      if direction == "client" && frame.frameType == .headers then
        h2HpackPath? frame
      else none
    increment? := increment?
    errorCode? := errorCode?
    lastStreamId? := lastStreamId? }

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
  let newly ← shared.closeState.atomically do
    let closed ← get
    if closed.contains connId then pure false
    else do
      set (closed.push connId)
      pure true
  if newly then
    shared.appendEvent s!"close {connId}"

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

def paddedDataPayload (bytes : ByteArray) (padLength : Nat) : ByteArray :=
  Id.run do
    let mut out := ByteArray.emptyWithCapacity (1 + bytes.size + padLength)
    out := out.push padLength.toUInt8
    out := out ++ bytes
    for _ in [:padLength] do
      out := out.push (0 : UInt8)
    return out

partial def H2ConnCtx.sendDataFrame (ctx : H2ConnCtx) (streamId : UInt32)
    (bytes : ByteArray) (padLength : Option Nat := none) (endStream : Bool := false)
    (onWait : IO Unit := pure ()) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let framePayload :=
    match padLength with
    | some pad => paddedDataPayload bytes pad
    | none => bytes
  let need := framePayload.size
  let decision : CreditDecision ← ioAsync do
    ctx.credit.atomically do
      let st ← get
      if st.closed || st.resetStreams.contains streamId then
        pure .cancelled
      else
        let needInt := Int.ofNat need
        let streamWindow := streamWindowOf st streamId
        if st.connWindow < needInt || streamWindow < needInt then
          let cell ← LeanIn.Task.Join.new (α := Unit)
          set { st with waiters := st.waiters.push cell }
          pure (.wait cell)
        else
          set { st with connWindow := st.connWindow - needInt,
                         streams := setStreamWindow st.streams streamId
                           (streamWindow - needInt) }
          pure .send
  match decision with
  | .cancelled => pure false
  | .wait cell =>
      ioAsync onWait
      let _ ← awaitJoinE cell
      ctx.sendDataFrame streamId bytes padLength endStream onWait
  | .send =>
      let flags :=
        if padLength.isSome then Http.H2.Codec.Flags.padded
        else Http.H2.Codec.Flags.none
      let flags :=
        if endStream then
          Http.H2.Codec.Flags.union flags Http.H2.Codec.Flags.endStream
        else flags
      ctx.enqueue {
        frameType := .data
        flags := flags
        streamId := streamId
        payload := framePayload }
      pure true

def H2ConnCtx.sendDataCredit (ctx : H2ConnCtx) (streamId : UInt32)
    (bytes : ByteArray) (endStream : Bool := false) (onWait : IO Unit := pure ()) :
    LeanIn.Task.EAsync IO.Error Bool :=
  ctx.sendDataFrame streamId bytes none endStream onWait

def H2ConnCtx.sendDataPadded (ctx : H2ConnCtx) (streamId : UInt32)
    (bytes : ByteArray) (padLength : Nat) (endStream : Bool := false)
    (onWait : IO Unit := pure ()) :
    LeanIn.Task.EAsync IO.Error Bool :=
  ctx.sendDataFrame streamId bytes (some padLength) endStream onWait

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
  let closeState ← Std.Mutex.new (#[] : Array Nat)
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
  peer.shared.closeState.atomically do pure (← get)

def H2Peer.failureText? (peer : H2Peer) : IO (Option String) :=
  peer.shared.failure.atomically do pure (← get)

def H2Peer.resolveSignal (peer : H2Peer) (signal : Signal) : IO Unit := do
  let push ← peer.shared.push
  Signal.resolve signal push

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

def waiterHook (registry : WaiterRegistry) :
    Option (H2ConnCtx → Http.H2.Codec.Frame → H2FrameRecord →
      LeanIn.Task.EAsync IO.Error Unit) :=
  some fun ctx _frame record => registry.onFrame ctx.peerPush record

/-! ## Executor, configurations and frame inspection helpers -/

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def defaultBodyBound : Nat := 16 * 1024 * 1024

def makeStandaloneConfig (port : Nat)
    (protocol : Http.Protocol.Preference := .http2)
    (maxBodyBytes : Nat := defaultBodyBound) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError "the loopback URL has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := protocol
          retry := { maxAttempts := 1 }
          maxBodyBytes := maxBodyBytes }
        maxConnections := 1
        pendingLimit := 64
        drainDeadlineMs := 5000 }

def makeClientConfig
    (protocol : Http.Protocol.Preference := .http2)
    (maxBodyBytes : Nat := defaultBodyBound) :
    TransportLeanin.Client.Config :=
  { connection := { protocol := protocol }
    retry := { maxAttempts := 1 }
    maxBodyBytes := maxBodyBytes
    maxConnections := 1
    pendingLimit := 64
    pool := none }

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

def serverDataFramesFor (frames : Array H2FrameRecord) (streamId : UInt32) :
    List H2FrameRecord :=
  (serverFramesFor frames streamId).filter fun frame => frame.kind == "DATA"

def serverDataIndexesFor (frames : Array H2FrameRecord) (streamId : UInt32) :
    List (Nat × H2FrameRecord) :=
  (frames.toList.zip (List.range frames.size)).filterMap fun (frame, index) =>
    if frame.direction == "server" && frame.streamId == streamId
        && frame.kind == "DATA" then
      some (index, frame)
    else none

def frameIndexOf? (frames : Array H2FrameRecord)
    (pred : H2FrameRecord → Bool) : Option Nat :=
  ((frames.toList.zip (List.range frames.size)).find? fun (frame, _) =>
    pred frame).map fun (_, index) => index

def clientWindowUpdates (frames : Array H2FrameRecord) (streamId : UInt32) :
    List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.kind == "WINDOW_UPDATE"
      && frame.streamId == streamId

def clientConnWindowUpdates (frames : Array H2FrameRecord) :
    List H2FrameRecord :=
  clientWindowUpdates frames 0

def updateIncrements (updates : List H2FrameRecord) : List (Option Nat) :=
  updates.map fun frame => frame.increment?

def clientRsts (frames : Array H2FrameRecord) : List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.kind == "RST_STREAM"

def clientFrames (frames : Array H2FrameRecord) : List H2FrameRecord :=
  frames.toList.filter fun frame => frame.direction == "client"

def requestForPath? (requests : Array H2RequestRecord) (path : String) :
    Option H2RequestRecord :=
  requests.find? fun request => request.path == path

def streamIdForPath? (requests : Array H2RequestRecord) (path : String) :
    Option UInt32 :=
  (requestForPath? requests path).map fun request => request.streamId

def checkNoClientRsts (label : String) (frames : Array H2FrameRecord) : List String :=
  let rsts := clientRsts frames
  if rsts.isEmpty then []
  else [s!"{label}: expected no client RST_STREAM, got {reprStr (rsts.map fun f => (f.streamId, f.errorCode?))}"]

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

def checkNoRequestBodies (label : String) (frames : Array H2FrameRecord) : List String :=
  let dataFrames := (clientFrames frames).filter fun frame => frame.kind == "DATA"
  if dataFrames.isEmpty then []
  else [s!"{label}: expected no client DATA frames (bodyless request), got {dataFrames.length}"]

def checkStreamUpdates (label : String) (frames : Array H2FrameRecord)
    (streamId : UInt32) (expected : List Nat) : List String :=
  let actual := updateIncrements (clientWindowUpdates frames streamId)
  let wanted := expected.map some
  if actual == wanted then []
  else [s!"{label}: expected stream {streamId} WINDOW_UPDATE increments {reprStr expected}, got {reprStr actual}"]

def checkNoStreamUpdates (label : String) (frames : Array H2FrameRecord)
    (streamId : UInt32) : List String :=
  let updates := clientWindowUpdates frames streamId
  if updates.isEmpty then []
  else [s!"{label}: expected no client stream {streamId} WINDOW_UPDATE, got {reprStr (updateIncrements updates)}"]

def checkConnUpdates (label : String) (frames : Array H2FrameRecord)
    (expected : List Nat) : List String :=
  let actual := updateIncrements (clientConnWindowUpdates frames)
  let wanted := expected.map some
  if actual == wanted then []
  else [s!"{label}: expected connection WINDOW_UPDATE increments {reprStr expected}, got {reprStr actual}"]

def checkRequestOrder (label : String) (requests : Array H2RequestRecord)
    (expectedPaths : List String) (expectedConnIds : List Nat) : List String :=
  let paths := requests.toList.map fun request => request.path
  let connIds := requests.toList.map fun request => request.connId
  (if paths == expectedPaths then []
   else [s!"{label}: expected requests {reprStr expectedPaths}, got {reprStr paths}"])
  ++ (if connIds == expectedConnIds then []
      else [s!"{label}: expected connection ids {reprStr expectedConnIds}, got {reprStr connIds}"])

def checkStandaloneClose (label : String)
    (closeOut : Except TransportLeanin.Client.Error (Option TransportLeanin.Client.Error)) :
    List String :=
  match closeOut with
  | .ok none => []
  | .ok (some err) => [s!"{label} Standalone.close returned some error {reprStr err}"]
  | .error err => [s!"{label} Standalone.close returned error {reprStr err}"]

/-! ## Check-owned in-process loopback HTTP/1.1 peer -/

def hexString (n : Nat) : String :=
  let rec go (n : Nat) (acc : String) : String :=
    if n < 16 then
      let digit := if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)
      String.ofList (digit :: acc.toList)
    else
      let r := n % 16
      let digit := if r < 10 then Char.ofNat (48 + r) else Char.ofNat (87 + r)
      go (n / 16) (String.ofList (digit :: acc.toList))
  if n == 0 then "0" else go n ""

def chunkedPieceBytes (bytes : ByteArray) : ByteArray :=
  (s!"{hexString bytes.size}\r\n").toUTF8 ++ bytes ++ ("\r\n").toUTF8

def chunkedTerminator (trailers : List (String × String)) : ByteArray :=
  let headerText := trailers.foldl (fun acc (name, value) =>
    acc ++ s!"{name}: {value}\r\n") ""
  (s!"0\r\n{headerText}\r\n").toUTF8

def h1ResponseHead (statusLine : String) (headers : List (String × String)) : ByteArray :=
  let headerText := headers.foldl (fun acc (name, value) =>
    acc ++ s!"{name}: {value}\r\n") ""
  (s!"HTTP/1.1 {statusLine}\r\n{headerText}\r\n").toUTF8

def h1ChunkedHeaders (tag : String) : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("transfer-encoding", "chunked"),
   ("x-tag", tag),
   ("connection", "keep-alive")]

structure H1Request where
  connId : Nat
  method : String
  path : String
  head : ByteArray
  body : ByteArray

structure H1ConnCtx where
  connId : Nat
  conn : LeanIn.Runtime.Conn
  hooks : LeanIn.Runtime.Hooks
  ackPush : Push
  addSent : Nat → IO Unit

def H1ConnCtx.sendBytesSafe (ctx : H1ConnCtx) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Bool := do
  if bytes.isEmpty then
    pure true
  else do
    try
      let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
      ioAsync (ctx.addSent bytes.size)
      pure true
    catch _ => pure false

structure H1PeerShared where
  onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool
  clientPush : Push
  accepts : Std.Mutex Nat
  requests : Std.Mutex (Array H1Request)
  closes : Std.Mutex (Array Nat)
  sentBytes : Std.Mutex Nat
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option Push)

def H1PeerShared.recordFailure (shared : H1PeerShared) (detail : String) : IO Unit := do
  shared.failure.atomically do
    let current ← get
    if current.isNone then set (some detail)

def H1PeerShared.recordRequest (shared : H1PeerShared) (request : H1Request) : IO Unit := do
  shared.requests.atomically do
    set ((← get).push request)

def H1PeerShared.nextConnId (shared : H1PeerShared) : IO Nat :=
  shared.accepts.atomically do
    let id ← get
    set (id + 1)
    pure id

def H1PeerShared.recordClose (shared : H1PeerShared) (connId : Nat) : IO Unit := do
  shared.closes.atomically do
    let closed ← get
    if closed.contains connId then pure ()
    else set (closed.push connId)

def H1PeerShared.push (shared : H1PeerShared) : IO Push := do
  shared.pushRef.atomically do
    match ← get with
    | some push => pure push
    | none => pure (fun _ => pure ())

structure H1ParsedHead where
  method : String
  path : String
  contentLength : Nat
  chunked : Bool

def h1FindHeadEnd (buf : ByteArray) : Option Nat :=
  let rec go (i : Nat) (fuel : Nat) : Option Nat :=
    match fuel with
    | 0 => none
    | fuel + 1 =>
        if i + 4 > buf.size then none
        else if buf.get! i == 13 && buf.get! (i + 1) == 10 &&
            buf.get! (i + 2) == 13 && buf.get! (i + 3) == 10 then
          some (i + 4)
        else go (i + 1) fuel
  go 0 buf.size

def h1FindSub? (hay needle : ByteArray) : Option Nat :=
  let rec go (i : Nat) (fuel : Nat) : Option Nat :=
    match fuel with
    | 0 => none
    | fuel + 1 =>
        if i + needle.size > hay.size then none
        else if (List.range needle.size).all
            (fun j => hay.get! (i + j) == needle.get! j) then
          some i
        else go (i + 1) fuel
  if needle.isEmpty then some 0 else go 0 (hay.size + 1)

def parseH1Head (head : ByteArray) : Option H1ParsedHead :=
  match String.fromUTF8? head with
  | none => none
  | some text =>
      let lines := text.splitOn "\r\n"
      match lines with
      | [] => none
      | first :: rest =>
          match first.splitOn " " with
          | method :: path :: _ =>
              let contentLength := rest.foldl (fun acc line =>
                let lower := line.toLower
                if lower.startsWith "content-length:" then
                  let value := (line.drop 15).toString.trimAscii.toString
                  value.toNat?.getD acc
                else acc) (0 : Nat)
              let chunked := rest.any fun line =>
                let lower := line.toLower
                lower.startsWith "transfer-encoding:" &&
                  (lower.splitOn "chunked").length > 1
              some ({ method := method, path := path, contentLength := contentLength,
                      chunked := chunked } : H1ParsedHead)
          | _ => none

partial def h1ReadHead (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) : LeanIn.Task.EAsync IO.Error (Option (ByteArray × ByteArray)) := do
  match h1FindHeadEnd buf with
  | some endPos => pure (some (buf.extract 0 endPos, buf.extract endPos buf.size))
  | none =>
      let outcome : Option (Option ByteArray) ← try
          let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
          pure (some got?)
        catch _ => pure (none : Option (Option ByteArray))
      match outcome with
      | none => pure none
      | some none => pure none
      | some (some chunk) =>
          if chunk.isEmpty then h1ReadHead conn hooks buf
          else h1ReadHead conn hooks (buf ++ chunk)

partial def h1ReadExact (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) (needed : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  if buf.size >= needed then
    pure (buf.extract 0 needed, buf.extract needed buf.size)
  else
    let outcome : Option (Option ByteArray) ← try
        let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
        pure (some got?)
      catch _ => pure (none : Option (Option ByteArray))
    match outcome with
    | none => throw (IO.userError "h1 peer: connection closed before request body completed")
    | some none => throw (IO.userError "h1 peer: connection closed before request body completed")
    | some (some chunk) =>
        if chunk.isEmpty then h1ReadExact conn hooks buf needed
        else h1ReadExact conn hooks (buf ++ chunk) needed

partial def h1ReadChunkedBody (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let terminator := "0\r\n\r\n".toUTF8
  match h1FindSub? buf terminator with
  | some idx =>
      let stop := idx + terminator.size
      pure (buf.extract 0 stop, buf.extract stop buf.size)
  | none =>
      let outcome : Option (Option ByteArray) ← try
          let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
          pure (some got?)
        catch _ => pure (none : Option (Option ByteArray))
      match outcome with
      | none => throw (IO.userError "h1 peer: connection closed before chunked request body ended")
      | some none => throw (IO.userError "h1 peer: connection closed before chunked request body ended")
      | some (some chunk) =>
          if chunk.isEmpty then h1ReadChunkedBody conn hooks buf
          else h1ReadChunkedBody conn hooks (buf ++ chunk)

def h1ReadRequestBody (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (head : H1ParsedHead) (rest : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) :=
  if head.chunked then h1ReadChunkedBody conn hooks rest
  else h1ReadExact conn hooks rest head.contentLength

partial def h1ServeConnection (shared : H1PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) (buf : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← h1ReadHead conn hooks buf with
  | none => ioAsync (shared.recordClose connId)
  | some (headBytes, rest) =>
      match parseH1Head headBytes with
      | none =>
          ioAsync (shared.recordFailure
            s!"h1 peer connection {connId}: could not parse request head")
          ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
          ioAsync (shared.recordClose connId)
      | some parsed =>
          let (body, extra) ← h1ReadRequestBody conn hooks parsed rest
          let request : H1Request :=
            { connId := connId, method := parsed.method, path := parsed.path,
              head := headBytes, body := body }
          ioAsync (shared.recordRequest request)
          let ctx : H1ConnCtx :=
            { connId := connId, conn := conn, hooks := hooks,
              ackPush := shared.clientPush,
              addSent := fun count => shared.sentBytes.atomically do
                let total ← get
                set (total + count) }
          let keepGoing : Bool ←
            try
              shared.onRequest ctx request
            catch error => do
              ioAsync (shared.recordFailure
                s!"h1 peer connection {connId}: handler failed: {error}")
              pure false
          if keepGoing then
            h1ServeConnection shared connId conn hooks extra
          else do
            ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
            ioAsync (shared.recordClose connId)

partial def h1ConnectionMain (shared : H1PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    h1ServeConnection shared connId conn hooks ByteArray.empty
  catch error => do
    ioAsync (shared.recordFailure s!"h1 peer connection {connId} failed: {error}")
    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
    ioAsync (shared.recordClose connId)

partial def h1AcceptLoop (shared : H1PeerShared) (listener : LeanIn.Runtime.Listener)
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
      let _ ← LeanIn.Task.MonadAsync.spawn (h1ConnectionMain shared connId conn hooks)
      h1AcceptLoop shared listener hooks

def h1PeerProgram (shared : H1PeerShared) (stopCell : LeanIn.Task.Join Unit) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  let port :=
    match address with
    | .v4 bound => bound.port.toNat
    | .v6 bound => bound.port.toNat
  ioAsync (shared.ready.publish (.ok port))
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let acceptHandle ← LeanIn.Task.MonadAsync.spawn (h1AcceptLoop shared listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  ioAsync (try LeanIn.Runtime.Listener.close listener catch _ => pure ())
  let _ ← try
    LeanIn.Task.MonadAwait.await acceptHandle
  catch _ => pure ()
  pure ()

def h1PeerThreadMain (ready : Ready) (shared : H1PeerShared)
    (stopCell : LeanIn.Task.Join Unit) : IO Unit := do
  try
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let peerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      shared.pushRef.atomically do
        set (some (LeanIn.Runtime.sharedPush peerExecutor))
      let outcome ← LeanIn.Runtime.runOn lp peerExecutor (h1PeerProgram shared stopCell)
      match outcome with
      | .ok () => pure ()
      | .error error =>
          shared.recordFailure s!"h1 peer program failed: {error}"
  catch error => do
    ready.publish (.error (toString error))
    shared.recordFailure s!"h1 peer thread failed: {error}"

structure H1Peer where
  port : Nat
  shared : H1PeerShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

def startH1Peer (clientPush : Push)
    (onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool) :
    IO H1Peer := do
  let ready ← Ready.new
  let accepts ← Std.Mutex.new (0 : Nat)
  let requests ← Std.Mutex.new (#[] : Array H1Request)
  let closes ← Std.Mutex.new (#[] : Array Nat)
  let sentBytes ← Std.Mutex.new (0 : Nat)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option Push)
  let shared : H1PeerShared := {
    onRequest := onRequest
    clientPush := clientPush
    accepts := accepts
    requests := requests
    closes := closes
    sentBytes := sentBytes
    failure := failure
    ready := ready
    pushRef := pushRef }
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let thread ← IO.asTask (h1PeerThreadMain ready shared stopCell)
    _root_.Task.Priority.dedicated
  match ← Ready.wait ready with
  | .ok port => do
      let stopped ← Std.Mutex.new (false : Bool)
      pure { port := port, shared := shared, stopCell := stopCell,
             thread := thread, stopped := stopped }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the check-owned HTTP/1.1 peer failed to start: {detail}")

def H1Peer.acceptsCount (peer : H1Peer) : IO Nat :=
  peer.shared.accepts.atomically do pure (← get)

def H1Peer.requestsSnapshot (peer : H1Peer) : IO (Array H1Request) :=
  peer.shared.requests.atomically do pure (← get)

def H1Peer.closesSnapshot (peer : H1Peer) : IO (Array Nat) :=
  peer.shared.closes.atomically do pure (← get)

def H1Peer.sentBytesSnapshot (peer : H1Peer) : IO Nat :=
  peer.shared.sentBytes.atomically do pure (← get)

def H1Peer.failureText? (peer : H1Peer) : IO (Option String) :=
  peer.shared.failure.atomically do pure (← get)

def H1Peer.stop (peer : H1Peer) : IO (Except IO.Error Unit) := do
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

def withH1PeerFailures (clientPush : Push)
    (onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool)
    (label : String) (body : H1Peer → IO (List String)) : IO (List String) := do
  let started : Except String H1Peer ←
    try pure (.ok (← startH1Peer clientPush onRequest))
    catch error => pure (.error (toString error))
  match started with
  | .error detail => pure [s!"{label}: starting the check-owned HTTP/1.1 peer failed: {detail}"]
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
            | .error error => [s!"{label}: the HTTP/1.1 peer failed during teardown: {error}"]
            | .ok () => [])
        ++ (match peerFailure? with
            | some detail => [s!"{label}: the HTTP/1.1 peer recorded a failure: {detail}"]
            | none => []))

partial def h1SendWireList (ctx : H1ConnCtx) (wire : List ByteArray) :
    LeanIn.Task.EAsync IO.Error Bool := do
  match wire with
  | [] => pure true
  | piece :: rest => do
      let ok ← ctx.sendBytesSafe piece
      if ok then h1SendWireList ctx rest else pure false

partial def h1SendGatedList (ctx : H1ConnCtx) (wire : List ByteArray)
    (gates : Array Gate) (acks : Array Signal) (index : Nat) :
    LeanIn.Task.EAsync IO.Error Bool := do
  match wire, gates[index]? with
  | [], _ => pure true
  | piece :: rest, some gate => do
      let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
      let ok ← ctx.sendBytesSafe piece
      (match acks[index]? with
       | some ack => ioAsync (Signal.resolve ack ctx.ackPush)
       | none => pure ())
      if ok then h1SendGatedList ctx rest gates acks (index + 1) else pure false
  | _ :: _, none => pure false

def h1SendGatedChunkedResponse (ctx : H1ConnCtx) (tag : String)
    (wire : List ByteArray) (gates : Array Gate) (acks : Array Signal)
    (trailers : List (String × String)) : LeanIn.Task.EAsync IO.Error Bool := do
  let ok ← ctx.sendBytesSafe (h1ResponseHead "200 OK" (h1ChunkedHeaders tag))
  if !ok then pure false else do
    let ok2 ← h1SendGatedList ctx wire gates acks 0
    if !ok2 then pure false
    else ctx.sendBytesSafe (chunkedTerminator trailers)

partial def h1ReleaseGatesFrom (peer : H1Peer) (gates : Array Gate) (start : Nat) :
    LeanIn.Task.Async Unit := do
  if start < gates.size then
    match gates[start]? with
    | some gate => do
        LeanIn.Task.Async.ofIO (peer.shared.push >>= fun push => Gate.resolve gate push)
        h1ReleaseGatesFrom peer gates (start + 1)
    | none => pure ()
  else pure ()

def makeChunksFrom (count size seed startIndex : Nat) : Array ByteArray :=
  (Array.range count).map fun index =>
    patternBytes size ((seed + (startIndex + index) * 37) % 251)

def H2ConnCtx.sendShortOk (ctx : H2ConnCtx) (streamId : UInt32)
    (tag body : String) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← ctx.sendHeaders streamId #[("x-row", tag)] false "200"
  let _ ← ctx.sendDataCredit streamId body.toUTF8 true
  pure ()

def consumeShortNonRetaining (label : String) (handle : StreamHandle)
    (tag body : String) : LeanIn.Task.Async (List String) := do
  let headers := [("x-row", tag)]
  let headOut ← TransportLeanin.Client.StreamHandle.next? handle
  let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
  let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
  let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
  pure (expectHeadEvent s!"{label} head" headOut 200 2 headers
    ++ expectDataEvent s!"{label} data" dataOut body.toUTF8
    ++ expectEndEvent s!"{label} end" endOut
    ++ expectNextNone s!"{label} after end" noneOut
    ++ expectAwaitCached s!"{label} await" 200 2 headers [] awaitOne awaitTwo)

/-! ## HC1 — lone small piece delivered promptly -/

def hc1Headers : List (String × String) :=
  [("content-type", "text/plain"), ("x-row", "hc1")]

def hc1Body : ByteArray := patternBytes 16484 1
def hc1First : ByteArray := hc1Body.extract 0 16384
def hc1Tail : ByteArray := hc1Body.extract 16384 16484

def runHC1 : IO Bool := do
  let label := "HC1"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let registry ← WaiterRegistry.new
      let updateWaiter ← registry.add (isClientStreamUpdate 1 [16384]) 1
      let popSignal ← Signal.new
      let tailGate ← Gate.new
      let behavior : H2Behavior := {
        onStream := fun ctx id req => do
          match req.path with
          | "/hc1" => do
              let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
                ("x-row", "hc1")] false "200"
              let ok ← ctx.sendDataCredit id hc1First
              if ok then do
                let _ ← LeanIn.Task.EAsync.ofAsync updateWaiter.await
                let _ ← LeanIn.Task.EAsync.ofAsync popSignal.await
                ioAsync (Gate.resolve tailGate ctx.peerPush)
                let _ ← ctx.sendDataCredit id hc1Tail
                let _ ← ctx.sendTrailers id #[("x-tail", "hc1-done")]
                pure ()
          | _ => pure ()
        onClientFrame := waiterHook registry }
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
              let openOut ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc1") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 65536 })
              match openOut with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} head" headOut 200 2 hc1Headers)
                  let dataOne ← TransportLeanin.Client.StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    (expectDataEvent s!"{label} first data" dataOne hc1First)
                  let released ← LeanIn.Task.Async.ofIO (Gate.resolved tailGate)
                  let _ ← noteFailures failRef
                    (if released then
                       [s!"{label}: peer released the tail gate before the data result was recorded"]
                     else [])
                  LeanIn.Task.Async.ofIO (peer.resolveSignal popSignal)
                  let dataTwo ← TransportLeanin.Client.StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    (expectDataEvent s!"{label} tail data" dataTwo hc1Tail)
                  let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                  let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                  let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                  let afterAwait ← TransportLeanin.Client.StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    ((expectTrailersEvent s!"{label} trailers" trailersOut
                        [("x-tail", "hc1-done")])
                     ++ (expectEndEvent s!"{label} end" endOut)
                     ++ (expectNextNone s!"{label} after end" noneOut)
                     ++ (expectAwaitCached s!"{label} await" 200 2 hc1Headers
                          [("x-tail", "hc1-done")] awaitOne awaitTwo)
                     ++ (expectNextNone s!"{label} next? after await" afterAwait))
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let wasOpened ← opened.get
        if !wasOpened then pure driverFailures
        else do
          let frames ← peer.framesSnapshot
          let requests ← peer.requestsSnapshot
          let accepts ← peer.acceptsCount
          let dataFrames := serverDataFramesFor frames 1
          let deliveredWire := dataFrames.foldl (fun acc frame => acc + frame.wirePayloadSize) 0
          let updates := clientWindowUpdates frames 1
          pure (driverFailures
            ++ (if accepts == 1 then []
                else [s!"{label}: expected 1 accepted connection, got {accepts}"])
            ++ checkRequestOrder label requests ["/hc1"] [0]
            ++ (if dataFrames.length == 2 then []
                else [s!"{label}: expected 2 server DATA frames, got {dataFrames.length}"])
            ++ (if deliveredWire == hc1Body.size then []
                else [s!"{label}: expected {hc1Body.size} server DATA wire octets, got {deliveredWire}"])
            ++ (match updates.map (fun frame => frame.increment?) with
                | some 16384 :: _ => []
                | other => [s!"{label}: expected the first stream 1 WINDOW_UPDATE increment 16384, got {reprStr other}"])
            ++ checkNoClientRsts label frames
            ++ checkNoRequestBodies label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## HC2 — multiple queued small frames coalesced up to target -/

def hc2BatchChunksFirst : Array ByteArray := makeChunksFrom 4 8192 2 0
def hc2BatchChunksSecond : Array ByteArray := makeChunksFrom 4 8192 2 4
def hc2BatchFirstBody : ByteArray := concatChunks hc2BatchChunksFirst
def hc2BatchSecondBody : ByteArray := concatChunks hc2BatchChunksSecond
def hc2RetainSeed : Nat := 41
def hc2RetainChunks : Array ByteArray := makeChunks 4 16384 hc2RetainSeed
def hc2RetainBody : ByteArray := concatChunks hc2RetainChunks
def hc2WindowSeed : Nat := 43
def hc2WindowChunks : Array ByteArray := makeChunks 4 16384 hc2WindowSeed


def runHC2BatchPhase : IO (List String) := do
  let label := "HC2(a)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter4 ← registry.add (isConnUpdate [8192]) 4
    let connWaiter8 ← registry.add (isConnUpdate [8192]) 8
    let streamUpdateWaiter ← registry.add (isClientStreamUpdate 1 [32768]) 1
    let streamUpdateWaiterDone ← registry.add (isClientStreamUpdate 1 [32768]) 2
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc2-batch" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc2-batch")] false "200"
            let mut kept := true
            for index in [:4] do
              if kept then
                match hc2BatchChunksFirst[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                | none => pure ()
            if kept then do
              let _ ← LeanIn.Task.EAsync.ofAsync streamUpdateWaiter.await
              for index in [:4] do
                if kept then
                  match hc2BatchChunksSecond[index]? with
                  | some chunk =>
                      let ok ← ctx.sendDataCredit id chunk
                      if !ok then kept := false
                  | none => pure ()
            if kept then do
              let _ ← LeanIn.Task.EAsync.ofAsync streamUpdateWaiterDone.await
              let _ ← ctx.sendTrailers id #[("x-tail", "hc2-batch")]
              pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let opened ← IO.mkRef false
      let driver : LeanIn.Task.Async Unit := do
        let cfg := makeClientConfig (.http2)
        match ← LeanIn.Task.Async.ofIO
            (TransportLeanin.Client.Client.new e cfg controls) with
        | .error err =>
            noteFailures failRef [s!"{label} Client.new failed: {reprStr err}"]
        | .ok client => do
            let openOut ← TransportLeanin.Client.Client.openStream client
              (getRequest port "/hc2-batch") .streaming
              (options := { retainBody := false, coalesceChunkSize := some 32768 })
            match openOut with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 [("x-row", "hc2-batch")])
                let _ ← connWaiter4.await
                let dataOne ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectDataEvent s!"{label} first coalesced batch" dataOne hc2BatchFirstBody)
                let _ ← connWaiter8.await
                let dataTwo ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectDataEvent s!"{label} second coalesced batch" dataTwo hc2BatchSecondBody)
                let _ ← streamUpdateWaiterDone.await
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} trailers" trailersOut [("x-tail", "hc2-batch")])
                   ++ (expectEndEvent s!"{label} end" endOut)
                   ++ (expectNextNone s!"{label} after end" noneOut)
                   ++ (expectAwaitCached s!"{label} await" 200 2 [("x-row", "hc2-batch")]
                        [("x-tail", "hc2-batch")] awaitOne awaitTwo))
            let closeOut ← runUnpinnedIO clientPush (TransportLeanin.Client.Client.close client)
            let _ ← noteFailures failRef
              (match closeOut with
               | none => []
               | some err => [s!"{label} Client.close returned {reprStr err}"])
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let updates1 := updateIncrements (clientWindowUpdates frames 1)
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc2-batch"] [0]
          ++ checkStreamUpdates label frames 1 [32768, 32768]
          ++ (if updates1.length == 2 then []
              else [s!"{label}: expected exactly two stream 1 WINDOW_UPDATE frames, got {updates1.length}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC2RetainPhase : IO (List String) := do
  let label := "HC2(b)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter4 ← registry.add (isConnUpdate [16384]) 4
    let connWaiter8 ← registry.add (isConnUpdate [16384]) 8
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc2-retain" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc2-retain")] false "200"
            let mut kept := true
            for index in [:4] do
              if kept then
                match hc2RetainChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                | none => pure ()
            if kept then
              let _ ← ctx.sendTrailers id #[("x-tail", "hc2-retain")]
              pure ()
        | "/hc2-retain-control" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc2-retain-control")] false "200"
            let mut kept := true
            for index in [:4] do
              if kept then
                match hc2RetainChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                | none => pure ()
            if kept then
              let _ ← ctx.sendTrailers id #[("x-tail", "hc2-retain-control")]
              pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let retainHeaders := [("x-row", "hc2-retain")]
            let controlHeaders := [("x-row", "hc2-retain-control")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc2-retain") .streaming
                (options := { coalesceChunkSize := some 65536 }) with
            | .error failure =>
                noteFailures failRef
                  [s!"{label} retain openStream failed: {describeFailure failure}"]
            | .ok retainHandle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? retainHandle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} retain head" headOut 200 2 retainHeaders)
                let _ ← connWaiter4.await
                let dataOut ← TransportLeanin.Client.StreamHandle.next? retainHandle
                let _ ← noteFailures failRef
                  (expectDataEvent s!"{label} retain coalesced data" dataOut hc2RetainBody)
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? retainHandle
                let endOut ← TransportLeanin.Client.StreamHandle.next? retainHandle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? retainHandle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await retainHandle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await retainHandle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} retain trailers" trailersOut
                      [("x-tail", "hc2-retain")])
                   ++ (expectEndEvent s!"{label} retain end" endOut)
                   ++ (expectNextNone s!"{label} retain after end" noneOut)
                   ++ (expectAwaitRetained s!"{label} retain await first" 200 2
                        retainHeaders hc2RetainBody [("x-tail", "hc2-retain")] awaitOne)
                   ++ (expectAwaitRetained s!"{label} retain await repeated" 200 2
                        retainHeaders hc2RetainBody [("x-tail", "hc2-retain")] awaitTwo))
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc2-retain-control") .streaming
                (options := {}) with
            | .error failure =>
                noteFailures failRef
                  [s!"{label} control openStream failed: {describeFailure failure}"]
            | .ok controlHandle => do
                let headOut ← TransportLeanin.Client.StreamHandle.next? controlHandle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} control head" headOut 200 2 controlHeaders)
                let _ ← connWaiter8.await
                let mut dataFailures : List String := []
                let mut offset := 0
                for index in [:4] do
                  let out ← TransportLeanin.Client.StreamHandle.next? controlHandle
                  dataFailures := dataFailures
                    ++ expectDataSlice s!"{label} control data {index}" out
                         hc2RetainBody offset 16384
                  offset := offset + 16384
                let _ ← noteFailures failRef dataFailures
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? controlHandle
                let endOut ← TransportLeanin.Client.StreamHandle.next? controlHandle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? controlHandle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} control trailers" trailersOut
                      [("x-tail", "hc2-retain-control")])
                   ++ (expectEndEvent s!"{label} control end" endOut)
                   ++ (expectNextNone s!"{label} control after end" noneOut))
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let expectedConn := List.replicate 8 16384
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc2-retain", "/hc2-retain-control"] [0, 0]
          ++ checkConnUpdates label frames expectedConn
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC2WindowPhase : IO (List String) := do
  let label := "HC2(c)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter3 ← registry.add (isConnUpdate [16384]) 3
    let fourthUpdateWaiter ← registry.add (isClientStreamUpdate 1 [16384]) 1
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc2-window" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc2-window")] false "200"
            let mut kept := true
            for index in [:3] do
              if kept then
                match hc2WindowChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                | none => pure ()
            if kept then
              match hc2WindowChunks[3]? with
              | some fourth =>
                  let ok ← ctx.sendDataCredit id fourth false
                    (onWait := do
                      ctx.shared.appendEvent s!"credit-block stream={id} wire=16384")
                  if ok then do
                    let _ ← LeanIn.Task.EAsync.ofAsync fourthUpdateWaiter.await
                    let _ ← ctx.sendTrailers id #[("x-tail", "hc2-window")]
                    pure ()
              | none => pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc2-window")]
            let firstThree : ByteArray :=
              concatChunks (hc2WindowChunks.extract 0 3)
            let fourth : ByteArray :=
              match hc2WindowChunks[3]? with | some chunk => chunk | none => ByteArray.empty
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc2-window") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
            | .error failure =>
                noteFailures failRef
                  [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                let _ ← connWaiter3.await
                let dataOne ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectDataEvent s!"{label} partial coalesced batch" dataOne firstThree)
                let dataTwo ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectDataEvent s!"{label} fourth data" dataTwo fourth)
                let _ ← fourthUpdateWaiter.await
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} trailers" trailersOut
                      [("x-tail", "hc2-window")])
                   ++ (expectEndEvent s!"{label} end" endOut)
                   ++ (expectNextNone s!"{label} after end" noneOut)
                   ++ (expectAwaitCached s!"{label} await" 200 2 headers
                        [("x-tail", "hc2-window")] awaitOne awaitTwo))
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let events ← peer.eventsSnapshot
        let dataFrames := serverDataFramesFor frames 1
        let serverData := serverDataIndexesFor frames 1
        let clientUpdateIndex? := frameIndexOf? frames fun frame =>
          frame.direction == "client" && frame.kind == "WINDOW_UPDATE"
            && frame.streamId == 1 && frame.increment? == some 49152
        let fourthIndex? := match serverData[3]? with
          | some (index, _) => some index
          | none => none
        let fourthAfter : Bool :=
          match clientUpdateIndex?, fourthIndex? with
          | some updateIndex, some dataIndex => dataIndex > updateIndex
          | _, _ => false
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc2-window"] [0]
          ++ (if dataFrames.length == 4 then []
              else [s!"{label}: expected 4 server DATA frames, got {dataFrames.length}"])
          ++ (if (dataFrames.foldl (fun acc f => acc + f.wirePayloadSize) 0) == 65536 then []
              else [s!"{label}: expected 65536 server DATA wire octets"])
          ++ checkStreamUpdates label frames 1 [49152, 16384]
          ++ (if fourthAfter then []
              else [s!"{label}: expected the fourth server DATA frame after the client 49152 stream WINDOW_UPDATE"])
          ++ (if events.any (fun event => event.startsWith "credit-block") then []
              else [s!"{label}: peer recorded no credit-block event: {reprStr events.toList}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC2 : IO Bool := do
  let fBatch ← runHC2BatchPhase
  let fRetain ← runHC2RetainPhase
  let fWindow ← runHC2WindowPhase
  finishRow "HC2" (fBatch ++ fRetain ++ fWindow)

/-! ## HC3 — partial flush, ordering, empty/padding omission and exact totals -/

def hc3aChunks : Array ByteArray := makeChunks 2 4096 31
def hc3aBody : ByteArray := concatChunks hc3aChunks
def hc3bChunk : ByteArray := patternBytes 4096 32
def hc3cChunk : ByteArray := patternBytes 4096 33
def hc3SecondBody : ByteArray := hc3bChunk ++ hc3cChunk
def hc3dChunks : Array ByteArray := makeChunks 3 1000 34
def hc3dBody : ByteArray := concatChunks hc3dChunks

def runHC3IdlePhase : IO (List String) := do
  let label := "HC3(a)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let updateWaiter ← registry.add (isClientStreamUpdate 1 [8192]) 1
    let firstBatchWaiter ← registry.add (isConnUpdate [4096]) 2
    let secondBatchWaiter ← registry.add (isConnUpdate [8, 4104]) 2
    let finalUpdateWaiter ← registry.add (isClientStreamUpdate 1 [8200]) 1
    let popSignal ← Signal.new
    let restGate ← Gate.new
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc3-idle" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc3-idle")] false "200"
            let mut kept := true
            for index in [:2] do
              if kept then
                match hc3aChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                | none => pure ()
            if kept then do
              let _ ← LeanIn.Task.EAsync.ofAsync updateWaiter.await
              let _ ← LeanIn.Task.EAsync.ofAsync popSignal.await
              ioAsync (Gate.resolve restGate ctx.peerPush)
              let _ ← ctx.sendDataCredit id ByteArray.empty
              let _ ← ctx.sendDataCredit id hc3bChunk
              let _ ← ctx.sendDataPadded id ByteArray.empty 7
              let _ ← ctx.sendDataPadded id hc3cChunk 7
              let _ ← LeanIn.Task.EAsync.ofAsync finalUpdateWaiter.await
              let _ ← ctx.sendTrailers id #[("x-tail", "hc3-idle")]
              pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc3-idle")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc3-idle") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                let _ ← firstBatchWaiter.await
                let dataOne ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectDataEvent s!"{label} first partial flush" dataOne hc3aBody)
                let released ← LeanIn.Task.Async.ofIO (Gate.resolved restGate)
                let _ ← noteFailures failRef
                  (if released then
                     [s!"{label}: peer released the rest gate before the data result was recorded"]
                   else [])
                LeanIn.Task.Async.ofIO (peer.resolveSignal popSignal)
                let _ ← secondBatchWaiter.await
                let dataTwo ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectDataEvent s!"{label} second coalesced batch" dataTwo hc3SecondBody)
                let _ ← finalUpdateWaiter.await
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                let afterAwait ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} trailers" trailersOut
                      [("x-tail", "hc3-idle")])
                   ++ (expectEndEvent s!"{label} end" endOut)
                   ++ (expectNextNone s!"{label} after end" noneOut)
                   ++ (expectAwaitCached s!"{label} await" 200 2 headers
                        [("x-tail", "hc3-idle")] awaitOne awaitTwo)
                   ++ (expectNextNone s!"{label} next? after await" afterAwait))
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let dataFrames := serverDataFramesFor frames 1
        let wireSizes := dataFrames.map fun frame => frame.wirePayloadSize
        let appSizes := dataFrames.map fun frame => frame.payloadSize
        let paddedFlags := dataFrames.map fun frame => frame.padded
        let wireTotal := dataFrames.foldl (fun acc frame => acc + frame.wirePayloadSize) 0
        let appTotal := dataFrames.foldl (fun acc frame => acc + frame.payloadSize) 0
        let updates := clientWindowUpdates frames 1
        let updateTotal := updates.foldl (fun acc frame =>
          acc + (frame.increment?.getD 0)) 0
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc3-idle"] [0]
          ++ (if wireSizes == [4096, 4096, 0, 4096, 8, 4104] then []
              else [s!"{label}: expected server DATA wire sizes [4096, 4096, 0, 4096, 8, 4104], got {reprStr wireSizes}"])
          ++ (if appSizes == [4096, 4096, 0, 4096, 0, 4096] then []
              else [s!"{label}: expected server DATA application sizes [4096, 4096, 0, 4096, 0, 4096], got {reprStr appSizes}"])
          ++ (if paddedFlags == [false, false, false, false, true, true] then []
              else [s!"{label}: expected only the padding-bearing frames padded, got {reprStr paddedFlags}"])
          ++ (if appTotal == 16384 then []
              else [s!"{label}: expected 16384 application octets, got {appTotal}"])
          ++ (if wireTotal == 16400 then []
              else [s!"{label}: expected 16400 wire DATA octets, got {wireTotal}"])
          ++ checkStreamUpdates label frames 1 [8192, 8, 8200]
          ++ (if updateTotal == wireTotal then []
              else [s!"{label}: stream WINDOW_UPDATE total {updateTotal} differs from wire DATA total {wireTotal}"])
          ++ checkConnUpdates label frames [4096, 4096, 4096, 8, 4104]
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC3UnderTargetPhase : IO (List String) := do
  let label := "HC3(b)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter ← registry.add (isConnUpdate [1000]) 3
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc3-under-target-end" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc3-end")] false "200"
            let mut kept := true
            for index in [:3] do
              if kept then
                match hc3dChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                | none => pure ()
            if kept then do
              let _ ← ctx.sendDataCredit id ByteArray.empty
              let _ ← ctx.sendDataPadded id ByteArray.empty 7
              let _ ← ctx.sendTrailers id #[("x-tail", "hc3-end")]
              pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc3-end")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc3-under-target-end") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                let _ ← connWaiter.await
                let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectDataEvent s!"{label} coalesced under-target data" dataOut hc3dBody)
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} trailers" trailersOut
                      [("x-tail", "hc3-end")])
                   ++ (expectEndEvent s!"{label} end" endOut)
                   ++ (expectNextNone s!"{label} after end" noneOut)
                   ++ (expectAwaitCached s!"{label} await" 200 2 headers
                        [("x-tail", "hc3-end")] awaitOne awaitTwo))
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let dataFrames := serverDataFramesFor frames 1
        let appTotal := dataFrames.foldl (fun acc frame => acc + frame.payloadSize) 0
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc3-under-target-end"] [0]
          ++ (if appTotal == 3000 then []
              else [s!"{label}: expected 3000 server DATA application octets, got {appTotal}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC3 : IO Bool := do
  let fIdle ← runHC3IdlePhase
  let fUnder ← runHC3UnderTargetPhase
  finishRow "HC3" (fIdle ++ fUnder)

/-! ## HC4 — target and frame-size controls -/

def hc4OversizeChunk : ByteArray := patternBytes 16384 41
def hc4OversizePairs : Array ByteArray := makeChunks 2 4096 42
def hc4OversizeTail : ByteArray := concatChunks hc4OversizePairs
def hc4EqualChunks : Array ByteArray := makeChunks 3 16384 43
def hc4EqualBody : ByteArray := concatChunks hc4EqualChunks
def hc4FrameChunks : Array ByteArray := makeChunks 3 16384 44
def hc4FrameBody : ByteArray := concatChunks hc4FrameChunks

def runHC4OversizePhase : IO (List String) := do
  let label := "HC4(a)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter ← registry.add (isConnUpdate [16384, 4096]) 3
    let updateWaiter16384 ← registry.add (isClientStreamUpdate 1 [16384]) 1
    let updateWaiter8192 ← registry.add (isClientStreamUpdate 1 [8192]) 1
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc4-oversize" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc4-oversize")] false "200"
            let _ ← ctx.sendDataCredit id hc4OversizeChunk
            for chunk in hc4OversizePairs do
              let _ ← ctx.sendDataCredit id chunk
            let _ ← LeanIn.Task.EAsync.ofAsync updateWaiter16384.await
            let _ ← LeanIn.Task.EAsync.ofAsync updateWaiter8192.await
            let _ ← ctx.sendTrailers id #[("x-tail", "hc4-oversize")]
            pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc4-oversize")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc4-oversize") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 8192 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                let _ ← connWaiter.await
                let dataOne ← TransportLeanin.Client.StreamHandle.next? handle
                let dataTwo ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  ((expectDataEvent s!"{label} lone oversize piece" dataOne hc4OversizeChunk)
                   ++ (expectDataEvent s!"{label} coalesced pair" dataTwo hc4OversizeTail))
                let _ ← updateWaiter16384.await
                let _ ← updateWaiter8192.await
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} trailers" trailersOut
                      [("x-tail", "hc4-oversize")])
                   ++ (expectEndEvent s!"{label} end" endOut)
                   ++ (expectNextNone s!"{label} after end" noneOut)
                   ++ (expectAwaitCached s!"{label} await" 200 2 headers
                        [("x-tail", "hc4-oversize")] awaitOne awaitTwo))
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let dataFrames := serverDataFramesFor frames 1
        let appTotal := dataFrames.foldl (fun acc frame => acc + frame.payloadSize) 0
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc4-oversize"] [0]
          ++ (if appTotal == 24576 then []
              else [s!"{label}: expected 24576 server DATA application octets, got {appTotal}"])
          ++ checkStreamUpdates label frames 1 [16384, 8192]
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC4EqualPhase : IO (List String) := do
  let label := "HC4(b)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter ← registry.add (isConnUpdate [16384]) 3
    let updatesWaiter ← registry.add (isClientStreamUpdate 1 [16384]) 3
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc4-equal" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc4-equal")] false "200"
            for chunk in hc4EqualChunks do
              let _ ← ctx.sendDataCredit id chunk
            let _ ← LeanIn.Task.EAsync.ofAsync updatesWaiter.await
            let _ ← ctx.sendTrailers id #[("x-tail", "hc4-equal")]
            pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc4-equal")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc4-equal") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 16384 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                let _ ← connWaiter.await
                let mut dataFailures : List String := []
                let mut offset := 0
                for index in [:3] do
                  let out ← TransportLeanin.Client.StreamHandle.next? handle
                  dataFailures := dataFailures
                    ++ expectDataSlice s!"{label} data {index}" out hc4EqualBody offset 16384
                  offset := offset + 16384
                let _ ← noteFailures failRef dataFailures
                let _ ← updatesWaiter.await
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} trailers" trailersOut
                      [("x-tail", "hc4-equal")])
                   ++ (expectEndEvent s!"{label} end" endOut)
                   ++ (expectNextNone s!"{label} after end" noneOut)
                   ++ (expectAwaitCached s!"{label} await" 200 2 headers
                        [("x-tail", "hc4-equal")] awaitOne awaitTwo))
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let dataFrames := serverDataFramesFor frames 1
        let appTotal := dataFrames.foldl (fun acc frame => acc + frame.payloadSize) 0
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc4-equal"] [0]
          ++ (if appTotal == 49152 then []
              else [s!"{label}: expected 49152 server DATA application octets, got {appTotal}"])
          ++ checkStreamUpdates label frames 1 [16384, 16384, 16384]
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC4FramePhase : IO (List String) := do
  let label := "HC4(c)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter ← registry.add (isConnUpdate [16384]) 2
    let streamUpdateWaiter ← registry.add (isClientStreamUpdate 1 [32768]) 1
    let thirdUpdateWaiter ← registry.add (isClientStreamUpdate 1 [16384]) 1
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc4-frame16" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc4-frame16")] false "200"
            let mut kept := true
            for index in [:2] do
              if kept then
                match hc4FrameChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                | none => pure ()
            if kept then do
              let _ ← LeanIn.Task.EAsync.ofAsync streamUpdateWaiter.await
              match hc4FrameChunks[2]? with
              | some third =>
                  let _ ← ctx.sendDataCredit id third
                  let _ ← LeanIn.Task.EAsync.ofAsync thirdUpdateWaiter.await
                  let _ ← ctx.sendTrailers id #[("x-tail", "hc4-frame16")]
                  pure ()
              | none => pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc4-frame16")]
            let firstTwo : ByteArray := concatChunks (hc4FrameChunks.extract 0 2)
            let third : ByteArray := hc4FrameBody.extract 32768 49152
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc4-frame16") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                let _ ← connWaiter.await
                let dataOne ← TransportLeanin.Client.StreamHandle.next? handle
                let dataTwo ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  ((expectDataEvent s!"{label} first queued pair" dataOne firstTwo)
                   ++ (expectDataEvent s!"{label} third after credit" dataTwo third))
                let _ ← thirdUpdateWaiter.await
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} trailers" trailersOut
                      [("x-tail", "hc4-frame16")])
                   ++ (expectEndEvent s!"{label} end" endOut)
                   ++ (expectNextNone s!"{label} after end" noneOut)
                   ++ (expectAwaitCached s!"{label} await" 200 2 headers
                        [("x-tail", "hc4-frame16")] awaitOne awaitTwo))
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let dataFrames := serverDataFramesFor frames 1
        let appTotal := dataFrames.foldl (fun acc frame => acc + frame.payloadSize) 0
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc4-frame16"] [0]
          ++ (if appTotal == 49152 then []
              else [s!"{label}: expected 49152 server DATA application octets, got {appTotal}"])
          ++ checkStreamUpdates label frames 1 [32768, 16384]
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC4 : IO Bool := do
  let fOversize ← runHC4OversizePhase
  let fEqual ← runHC4EqualPhase
  let fFrame ← runHC4FramePhase
  printEvidence "HC4" "advertised_max_frame_size=16384 advertised_stream_window=65535 target=65536 max_nonretaining_queued_batch=49152; legal inbound DATA frames stay <=16384; no 64 KiB inbound DATA frame is sent or claimed"
  finishRow "HC4" (fOversize ++ fEqual ++ fFrame)

/-! ## HC5 — maxBodyBytes, sticky refusal, reset scoping, siblings and reuse -/

def hc5aChunks : Array ByteArray := makeChunks 2 8192 51
def hc5aBody : ByteArray := concatChunks hc5aChunks
def hc5bChunks : Array ByteArray := makeChunks 2 8192 52
def hc5bBody : ByteArray := concatChunks hc5bChunks
def hc5ExactChunks : Array ByteArray := makeChunks 4 8192 53
def hc5ExactBody : ByteArray := concatChunks hc5ExactChunks
def hc5UnderChunks : Array ByteArray := makeChunks 4 8192 54
def hc5UnderBody : ByteArray := concatChunks hc5UnderChunks

def runHC5OverPhase : IO (List String) := do
  let label := "HC5(a)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter2 ← registry.add (isConnUpdate [8192]) 2
    let connWaiter4 ← registry.add (isConnUpdate [8192]) 4
    let streamUpdateWaiter ← registry.add (isClientStreamUpdate 1 [16384]) 1
    let rstWaiter ← registry.add (fun record =>
      record.direction == "client" && record.kind == "RST_STREAM"
        && record.streamId == 1) 1
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc5-over" => do
            let _ ← ctx.sendHeaders id #[("content-type", "text/plain"),
              ("x-row", "hc5-over")] false "200"
            let mut kept := true
            for index in [:2] do
              if kept then
                match hc5aChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                | none => pure ()
            if kept then do
              let _ ← LeanIn.Task.EAsync.ofAsync streamUpdateWaiter.await
              for index in [:2] do
                if kept then
                  match hc5bChunks[index]? with
                  | some chunk =>
                      let ok ← ctx.sendDataCredit id chunk
                      if !ok then kept := false
                  | none => pure ()
            if kept then do
              let _ ← LeanIn.Task.EAsync.ofAsync rstWaiter.await
              let _ ← ctx.sendTrailers id #[("x-tail", "hc5-over")]
              pure ()
        | "/hc5-sibling" => ctx.sendShortOk id "hc5-sibling" "sibling-ok"
        | "/hc5-follow" => ctx.sendShortOk id "hc5-follow" "follow-ok"
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let overHeaders := [("content-type", "text/plain"), ("x-row", "hc5-over")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc5-over") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 32768,
                              maxBodyBytes := some 20000 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} over openStream failed: {describeFailure failure}"]
            | .ok overHandle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                match ← TransportLeanin.Client.Standalone.openStream standalone
                    (getRequest port "/hc5-sibling") .streaming
                    (options := { retainBody := false }) with
                | .error failure =>
                    noteFailures failRef
                      [s!"{label} sibling openStream failed: {describeFailure failure}"]
                | .ok siblingHandle => do
                    let headOut ← TransportLeanin.Client.StreamHandle.next? overHandle
                    let _ ← noteFailures failRef
                      (expectHeadEvent s!"{label} over head" headOut 200 2 overHeaders)
                    let _ ← connWaiter2.await
                    let dataOut ← TransportLeanin.Client.StreamHandle.next? overHandle
                    let _ ← noteFailures failRef
                      (expectDataEvent s!"{label} over batch one" dataOut hc5aBody)
                    let _ ← connWaiter4.await
                    let refusalOne ← TransportLeanin.Client.StreamHandle.next? overHandle
                    let refusalTwo ← TransportLeanin.Client.StreamHandle.next? overHandle
                    let refusalThree ← TransportLeanin.Client.StreamHandle.next? overHandle
                    let awaitRefusal ← TransportLeanin.Client.StreamHandle.await overHandle
                    let _ ← noteFailures failRef
                      ((expectStreamFailure s!"{label} over crossing" (isBodyTooLargeRefusal 20000)
                          ".refusal (.bodyTooLarge 20000)" refusalOne)
                       ++ (expectStreamFailure s!"{label} over sticky next? one"
                            (isBodyTooLargeRefusal 20000) ".refusal (.bodyTooLarge 20000)"
                            refusalTwo)
                       ++ (expectStreamFailure s!"{label} over sticky next? two"
                            (isBodyTooLargeRefusal 20000) ".refusal (.bodyTooLarge 20000)"
                            refusalThree)
                       ++ (expectStreamFailure s!"{label} over sticky await"
                            (isBodyTooLargeRefusal 20000) ".refusal (.bodyTooLarge 20000)"
                            awaitRefusal))
                    let siblingFailures ← consumeShortNonRetaining s!"{label} sibling"
                      siblingHandle "hc5-sibling" "sibling-ok"
                    let _ ← noteFailures failRef siblingFailures
                    match ← TransportLeanin.Client.Standalone.openStream standalone
                        (getRequest port "/hc5-follow") .streaming
                        (options := { retainBody := false }) with
                    | .error failure =>
                        noteFailures failRef
                          [s!"{label} follow openStream failed: {describeFailure failure}"]
                    | .ok followHandle => do
                        let followFailures ← consumeShortNonRetaining s!"{label} follow"
                          followHandle "hc5-follow" "follow-ok"
                        let _ ← noteFailures failRef followFailures
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let overId? := streamIdForPath? requests "/hc5-over"
        let siblingId? := streamIdForPath? requests "/hc5-sibling"
        let followId? := streamIdForPath? requests "/hc5-follow"
        let conn8192 : List (Option Nat) :=
          (clientConnWindowUpdates frames).map fun frame => frame.increment?
        let fourWays := conn8192.filter (fun inc => inc == some 8192)
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc5-over", "/hc5-sibling", "/hc5-follow"] [0, 0, 0]
          ++ (if overId? == some 1 then []
              else [s!"{label}: expected /hc5-over on stream 1, got {reprStr overId?}"])
          ++ (if siblingId? == some 3 then []
              else [s!"{label}: expected /hc5-sibling on stream 3, got {reprStr siblingId?}"])
          ++ (if followId? == some 5 then []
              else [s!"{label}: expected /hc5-follow on stream 5, got {reprStr followId?}"])
          ++ checkSingleRstFor label frames 1 8
          ++ checkStreamUpdates label frames 1 [16384]
          ++ (if fourWays.length == 4 then []
              else [s!"{label}: expected four connection WINDOW_UPDATE increments of 8192 (two per batch), got {reprStr conn8192}"])
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC5AwaitPhase : IO (List String) := do
  let label := "HC5(b)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter2 ← registry.add (isConnUpdate [8192]) 2
    let connWaiter4 ← registry.add (isConnUpdate [8192]) 4
    let streamUpdateWaiter ← registry.add (isClientStreamUpdate 1 [16384]) 1
    let rstWaiter ← registry.add (fun record =>
      record.direction == "client" && record.kind == "RST_STREAM"
        && record.streamId == 1) 1
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc5-await" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc5-await")] false "200"
            let mut kept := true
            for index in [:2] do
              if kept then
                match hc5aChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                | none => pure ()
            if kept then do
              let _ ← LeanIn.Task.EAsync.ofAsync streamUpdateWaiter.await
              for index in [:2] do
                if kept then
                  match hc5bChunks[index]? with
                  | some chunk =>
                      let ok ← ctx.sendDataCredit id chunk
                      if !ok then kept := false
                  | none => pure ()
            if kept then do
              let _ ← LeanIn.Task.EAsync.ofAsync rstWaiter.await
              let _ ← ctx.sendTrailers id #[("x-tail", "hc5-await")]
              pure ()
        | "/hc5-await-sibling" =>
            ctx.sendShortOk id "hc5-await-sibling" "sibling-ok"
        | "/hc5-await-follow" =>
            ctx.sendShortOk id "hc5-await-follow" "follow-ok"
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc5-await")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc5-await") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 32768,
                              maxBodyBytes := some 20000 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} await openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                match ← TransportLeanin.Client.Standalone.openStream standalone
                    (getRequest port "/hc5-await-sibling") .streaming
                    (options := { retainBody := false }) with
                | .error failure =>
                    noteFailures failRef
                      [s!"{label} sibling openStream failed: {describeFailure failure}"]
                | .ok siblingHandle => do
                    let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                    let _ ← noteFailures failRef
                      (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                    let _ ← connWaiter2.await
                    let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
                    let _ ← noteFailures failRef
                      (expectDataEvent s!"{label} batch one" dataOut hc5aBody)
                    let _ ← connWaiter4.await
                    let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                    let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                    let nextAfter ← TransportLeanin.Client.StreamHandle.next? handle
                    let _ ← noteFailures failRef
                      ((expectStreamFailure s!"{label} await crossing"
                          (isBodyTooLargeRefusal 20000) ".refusal (.bodyTooLarge 20000)"
                          awaitOne)
                       ++ (expectStreamFailure s!"{label} await sticky repeated"
                            (isBodyTooLargeRefusal 20000) ".refusal (.bodyTooLarge 20000)"
                            awaitTwo)
                       ++ (expectStreamFailure s!"{label} next? after await refusal"
                            (isBodyTooLargeRefusal 20000) ".refusal (.bodyTooLarge 20000)"
                            nextAfter))
                    let siblingFailures ← consumeShortNonRetaining s!"{label} sibling"
                      siblingHandle "hc5-await-sibling" "sibling-ok"
                    let _ ← noteFailures failRef siblingFailures
                    match ← TransportLeanin.Client.Standalone.openStream standalone
                        (getRequest port "/hc5-await-follow") .streaming
                        (options := { retainBody := false }) with
                    | .error failure =>
                        noteFailures failRef
                          [s!"{label} follow openStream failed: {describeFailure failure}"]
                    | .ok followHandle => do
                        let followFailures ← consumeShortNonRetaining s!"{label} follow"
                          followHandle "hc5-await-follow" "follow-ok"
                        let _ ← noteFailures failRef followFailures
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let conn8192 := (clientConnWindowUpdates frames).map fun frame => frame.increment?
        let fourWays := conn8192.filter (fun inc => inc == some 8192)
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests
              ["/hc5-await", "/hc5-await-sibling", "/hc5-await-follow"] [0, 0, 0]
          ++ checkSingleRstFor label frames 1 8
          ++ checkStreamUpdates label frames 1 [16384]
          ++ (if fourWays.length == 4 then []
              else [s!"{label}: expected four connection WINDOW_UPDATE increments of 8192, got {reprStr conn8192}"])
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC5BoundsPhase : IO (List String) := do
  let label := "HC5(c)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter4 ← registry.add (isConnUpdate [8192]) 4
    let connWaiter8 ← registry.add (isConnUpdate [8192]) 8
    let exactUpdateWaiter ← registry.add (isClientStreamUpdate 1 [32768]) 1
    let underUpdateWaiter ← registry.add (isClientStreamUpdate 3 [32768]) 1
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc5-exact" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc5-exact")] false "200"
            for chunk in hc5ExactChunks do
              let _ ← ctx.sendDataCredit id chunk
            let _ ← LeanIn.Task.EAsync.ofAsync exactUpdateWaiter.await
            let _ ← ctx.sendTrailers id #[("x-tail", "hc5-exact")]
            pure ()
        | "/hc5-under" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc5-under")] false "200"
            for chunk in hc5UnderChunks do
              let _ ← ctx.sendDataCredit id chunk
            let _ ← LeanIn.Task.EAsync.ofAsync underUpdateWaiter.await
            let _ ← ctx.sendTrailers id #[("x-tail", "hc5-under")]
            pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc5-exact") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 32768,
                              maxBodyBytes := some 32768 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} exact openStream failed: {describeFailure failure}"]
            | .ok exactHandle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headers := [("x-row", "hc5-exact")]
                let headOut ← TransportLeanin.Client.StreamHandle.next? exactHandle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} exact head" headOut 200 2 headers)
                let _ ← connWaiter4.await
                let dataOut ← TransportLeanin.Client.StreamHandle.next? exactHandle
                let _ ← noteFailures failRef
                  (expectDataEvent s!"{label} exact coalesced data" dataOut hc5ExactBody)
                let _ ← exactUpdateWaiter.await
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? exactHandle
                let endOut ← TransportLeanin.Client.StreamHandle.next? exactHandle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? exactHandle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await exactHandle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await exactHandle
                let afterAwait ← TransportLeanin.Client.StreamHandle.next? exactHandle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} exact trailers" trailersOut
                      [("x-tail", "hc5-exact")])
                   ++ (expectEndEvent s!"{label} exact end" endOut)
                   ++ (expectNextNone s!"{label} exact after end" noneOut)
                   ++ (expectAwaitCached s!"{label} exact await" 200 2 headers
                        [("x-tail", "hc5-exact")] awaitOne awaitTwo)
                   ++ (expectNextNone s!"{label} exact next? after await" afterAwait))
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc5-under") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 32768,
                              maxBodyBytes := some 65536 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} under openStream failed: {describeFailure failure}"]
            | .ok underHandle => do
                let headers := [("x-row", "hc5-under")]
                let headOut ← TransportLeanin.Client.StreamHandle.next? underHandle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} under head" headOut 200 2 headers)
                let _ ← connWaiter8.await
                let dataOut ← TransportLeanin.Client.StreamHandle.next? underHandle
                let _ ← noteFailures failRef
                  (expectDataEvent s!"{label} under coalesced data" dataOut hc5UnderBody)
                let _ ← underUpdateWaiter.await
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? underHandle
                let endOut ← TransportLeanin.Client.StreamHandle.next? underHandle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? underHandle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await underHandle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await underHandle
                let afterAwait ← TransportLeanin.Client.StreamHandle.next? underHandle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} under trailers" trailersOut
                      [("x-tail", "hc5-under")])
                   ++ (expectEndEvent s!"{label} under end" endOut)
                   ++ (expectNextNone s!"{label} under after end" noneOut)
                   ++ (expectAwaitCached s!"{label} under await" 200 2 headers
                        [("x-tail", "hc5-under")] awaitOne awaitTwo)
                   ++ (expectNextNone s!"{label} under next? after await" afterAwait))
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let exactId? := streamIdForPath? requests "/hc5-exact"
        let underId? := streamIdForPath? requests "/hc5-under"
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc5-exact", "/hc5-under"] [0, 0]
          ++ (match exactId?, underId? with
              | some exactId, some underId =>
                  checkStreamUpdates label frames exactId [32768]
                  ++ checkStreamUpdates label frames underId [32768]
              | _, _ => [s!"{label}: peer recorded no request for one of the bounded paths"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC5 : IO Bool := do
  let fOver ← runHC5OverPhase
  let fAwait ← runHC5AwaitPhase
  let fBounds ← runHC5BoundsPhase
  finishRow "HC5" (fOver ++ fAwait ++ fBounds)

/-! ## HC6 — padded summed wire credit, no pre-consumption credit and flat memory -/

def hc6aChunks : Array ByteArray := makeChunks 3 10000 61
def hc6aBody : ByteArray := concatChunks hc6aChunks
def hc6bChunk : ByteArray := patternBytes 1000 62
def hc6LongCount : Nat := 512
def hc6LongSize : Nat := 16384
def hc6LongSeed : Nat := 63
def hc6LongChunks : Array ByteArray := makeChunks hc6LongCount hc6LongSize hc6LongSeed
def hc6LongBody : ByteArray := expectedPatternBody hc6LongCount hc6LongSize hc6LongSeed

def runHC6CreditPhase : IO (List String) := do
  let label := "HC6(a)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter ← registry.add (isConnUpdate [10008]) 3
    let streamUpdateWaiter ← registry.add (isClientStreamUpdate 1 [30024]) 1
    let finalStreamUpdateWaiter ← registry.add (isClientStreamUpdate 1 [1008]) 1
    let finalConnWaiter ← registry.add (isConnUpdate [1008]) 1
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc6-credit" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc6-credit")] false "200"
            let mut kept := true
            for chunk in hc6aChunks do
              if kept then
                let ok ← ctx.sendDataPadded id chunk 7
                if !ok then kept := false
            if kept then do
              let _ ← LeanIn.Task.EAsync.ofAsync streamUpdateWaiter.await
              let _ ← ctx.sendDataPadded id hc6bChunk 7
              let _ ← LeanIn.Task.EAsync.ofAsync finalStreamUpdateWaiter.await
              -- The final piece's withheld credit is acknowledged while the stream is live;
              -- an empty trailing HEADERS block then ends the stream with no trailers event.
              let _ ← ctx.sendTrailers id #[]
              pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc6-credit")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc6-credit") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                let _ ← connWaiter.await
                let framesBefore ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                let updatesBefore := clientWindowUpdates framesBefore 1
                let _ ← noteFailures failRef
                  (if updatesBefore.isEmpty then []
                   else [s!"{label}: peer observed {updatesBefore.length} stream 1 WINDOW_UPDATE frames before any consumption: {reprStr (updateIncrements updatesBefore)}"])
                let dataOne ← TransportLeanin.Client.StreamHandle.next? handle
                let dataTwo ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                let _ ← noteFailures failRef
                  ((expectDataEvent s!"{label} coalesced padded batch" dataOne hc6aBody)
                   ++ (expectDataEvent s!"{label} final padded piece" dataTwo hc6bChunk)
                   ++ (expectEndEvent s!"{label} end" endOut)
                   ++ (expectNextNone s!"{label} after end" noneOut)
                   ++ (expectAwaitCached s!"{label} await" 200 2 headers [] awaitOne awaitTwo))
                let _ ← finalStreamUpdateWaiter.await
                let _ ← finalConnWaiter.await
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let dataFrames := serverDataFramesFor frames 1
        let wireSizes := dataFrames.map fun frame => frame.wirePayloadSize
        let appSizes := dataFrames.map fun frame => frame.payloadSize
        let paddedFlags := dataFrames.map fun frame => frame.padded
        let wireTotal := dataFrames.foldl (fun acc frame => acc + frame.wirePayloadSize) 0
        let appTotal := dataFrames.foldl (fun acc frame => acc + frame.payloadSize) 0
        let streamUpdates := clientWindowUpdates frames 1
        let streamCredit := streamUpdates.foldl (fun acc frame =>
          acc + (frame.increment?.getD 0)) 0
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc6-credit"] [0]
          ++ (if wireSizes == [10008, 10008, 10008, 1008] then []
              else [s!"{label}: expected padded DATA wire sizes [10008, 10008, 10008, 1008], got {reprStr wireSizes}"])
          ++ (if appSizes == [10000, 10000, 10000, 1000] then []
              else [s!"{label}: expected DATA application sizes [10000, 10000, 10000, 1000], got {reprStr appSizes}"])
          ++ (if paddedFlags == [true, true, true, true] then []
              else [s!"{label}: expected every response DATA frame padded, got {reprStr paddedFlags}"])
          ++ (if appTotal == 31000 then []
              else [s!"{label}: expected 31000 application octets, got {appTotal}"])
          ++ (if wireTotal == 31032 then []
              else [s!"{label}: expected 31032 wire DATA octets, got {wireTotal}"])
          ++ checkStreamUpdates label frames 1 [30024, 1008]
          ++ (if streamCredit == wireTotal then []
              else [s!"{label}: summed stream credit {streamCredit} differs from wire DATA total {wireTotal}"])
          ++ checkConnUpdates label frames [10008, 10008, 10008, 1008]
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC6LongPhase : IO (List String) := do
  let label := "HC6(b)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc6-long" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc6-long")] false "200"
            let mut kept := true
            for index in [:hc6LongCount] do
              if kept then
                match hc6LongChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk (index + 1 == hc6LongCount)
                    if !ok then kept := false
                | none => pure ()
            pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc6-long")]
            let beforeRss ← LeanIn.Task.Async.ofIO readRssKbStrict
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc6-long") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 32768 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                let mut done := false
                let mut offset := 0
                let mut pieceCount := 0
                let mut loopFailures : List String := []
                for _ in [:2048] do
                  if !done then do
                    let out ← TransportLeanin.Client.StreamHandle.next? handle
                    match out with
                    | .ok (some (.data bytes)) => do
                        if bytes.size != 16384 && bytes.size != 32768 then
                          loopFailures := loopFailures
                            ++ [s!"{label}: coalesced piece size {bytes.size} is neither 16384 nor 32768"]
                        if offset + bytes.size > hc6LongBody.size then
                          loopFailures := loopFailures
                            ++ [s!"{label}: delivered bytes exceed the expected 8388608 octets"]
                        else
                          let expected := hc6LongBody.extract offset (offset + bytes.size)
                          if !bytesEqual expected bytes then
                            loopFailures := loopFailures
                              ++ [s!"{label}: data at offset {offset} differs from the expected pattern"]
                        offset := offset + bytes.size
                        pieceCount := pieceCount + 1
                    | .ok (some .end) => done := true
                    | .ok (some event) =>
                        loopFailures := loopFailures
                          ++ [s!"{label}: unexpected streaming event {describeStreamEvent? (some event)}"]
                        done := true
                    | .ok none =>
                        loopFailures := loopFailures ++ [s!"{label}: next? returned none before .end"]
                        done := true
                    | .error failure =>
                        loopFailures := loopFailures
                          ++ [s!"{label}: next? returned error {describeFailure failure}"]
                        done := true
                let _ ← noteFailures failRef loopFailures
                if !done then
                  noteFailures failRef [s!"{label}: stream did not reach .end within 2048 events"]
                else do
                  let _ ← noteFailures failRef
                    (if offset == 8388608 && hc6LongBody.size == 8388608 then []
                     else [s!"{label}: expected 8388608 delivered application octets, got {offset}"])
                  let afterEnd ← TransportLeanin.Client.StreamHandle.next? handle
                  let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                  let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
                  let _ ← noteFailures failRef
                    ((expectNextNone s!"{label} after end" afterEnd)
                     ++ (expectAwaitCached s!"{label} await" 200 2 headers [] awaitOne awaitTwo))
                let afterRss ← LeanIn.Task.Async.ofIO readRssKbStrict
                LeanIn.Task.Async.ofIO do
                  match beforeRss, afterRss with
                  | .ok b, .ok a => do
                      printEvidence label
                        s!"rss_before_kib={b} rss_after_kib={a} rss_delta_kib={a - b} coalesced_events={pieceCount}"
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
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let dataFrames := serverDataFramesFor frames 1
        let appTotal := dataFrames.foldl (fun acc frame => acc + frame.payloadSize) 0
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc6-long"] [0]
          ++ (if dataFrames.length == hc6LongCount then []
              else [s!"{label}: expected {hc6LongCount} server DATA frames, got {dataFrames.length}"])
          ++ (if appTotal == 8388608 then []
              else [s!"{label}: expected 8388608 server DATA application octets, got {appTotal}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC6 : IO Bool := do
  let fCredit ← runHC6CreditPhase
  let fLong ← runHC6LongPhase
  finishRow "HC6" (fCredit ++ fLong)

/-! ## HC7 — reset, GOAWAY, cancel, deadline and abrupt loss with queued data -/

def hc7ResetChunks : Array ByteArray := makeChunks 3 4096 71
def hc7ResetBody : ByteArray := concatChunks hc7ResetChunks
def hc7GoAwayChunks : Array ByteArray := makeChunks 2 4096 72
def hc7GoAwayBody : ByteArray := concatChunks hc7GoAwayChunks
def hc7CancelChunks : Array ByteArray := makeChunks 2 4096 73
def hc7CancelBody : ByteArray := concatChunks hc7CancelChunks
def hc7DeadlineChunks : Array ByteArray := makeChunks 2 4096 74
def hc7DeadlineBody : ByteArray := concatChunks hc7DeadlineChunks
def hc7LossChunks : Array ByteArray := makeChunks 2 4096 75
def hc7LossBody : ByteArray := concatChunks hc7LossChunks

def runHC7ResetPhase : IO (List String) := do
  let label := "HC7(a)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter ← registry.add (isConnUpdate [4096]) 3
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc7-reset" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc7-reset")] false "200"
            for chunk in hc7ResetChunks do
              let _ ← ctx.sendDataCredit id chunk
            let _ ← LeanIn.Task.EAsync.ofAsync connWaiter.await
            let _ ← ctx.sendRstStream id 7
            pure ()
        | "/hc7-reset-sibling" =>
            ctx.sendShortOk id "hc7-reset-sibling" "reset-sib-ok"
        | "/hc7-reset-follow" =>
            ctx.sendShortOk id "hc7-reset-follow" "reset-follow-ok"
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc7-reset")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc7-reset") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} reset openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                match ← TransportLeanin.Client.Standalone.openStream standalone
                    (getRequest port "/hc7-reset-sibling") .streaming
                    (options := { retainBody := false }) with
                | .error failure =>
                    noteFailures failRef
                      [s!"{label} sibling openStream failed: {describeFailure failure}"]
                | .ok siblingHandle => do
                    let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                    let _ ← noteFailures failRef
                      (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                    let _ ← connWaiter.await
                    let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
                    let _ ← noteFailures failRef
                      (expectDataEvent s!"{label} queued coalesced data" dataOut hc7ResetBody)
                    let failOne ← TransportLeanin.Client.StreamHandle.next? handle
                    let failTwo ← TransportLeanin.Client.StreamHandle.next? handle
                    let awaitFail ← TransportLeanin.Client.StreamHandle.await handle
                    let _ ← noteFailures failRef
                      ((expectStreamFailure s!"{label} reset next?" (isResetStream 7)
                          "typed peer RST_STREAM code 7 failure" failOne)
                       ++ (expectStreamFailure s!"{label} reset sticky next?" (isResetStream 7)
                            "typed peer RST_STREAM code 7 failure" failTwo)
                       ++ (expectStreamFailure s!"{label} reset await" (isResetStream 7)
                            "typed peer RST_STREAM code 7 failure" awaitFail))
                    let siblingFailures ← consumeShortNonRetaining s!"{label} sibling"
                      siblingHandle "hc7-reset-sibling" "reset-sib-ok"
                    let _ ← noteFailures failRef siblingFailures
                    match ← TransportLeanin.Client.Standalone.openStream standalone
                        (getRequest port "/hc7-reset-follow") .streaming
                        (options := { retainBody := false }) with
                    | .error failure =>
                        noteFailures failRef
                          [s!"{label} follow openStream failed: {describeFailure failure}"]
                    | .ok followHandle => do
                        let followFailures ← consumeShortNonRetaining s!"{label} follow"
                          followHandle "hc7-reset-follow" "reset-follow-ok"
                        let _ ← noteFailures failRef followFailures
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let serverRsts := frames.toList.filter fun frame =>
          frame.direction == "server" && frame.kind == "RST_STREAM" && frame.streamId == 1
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests
              ["/hc7-reset", "/hc7-reset-sibling", "/hc7-reset-follow"] [0, 0, 0]
          ++ (if serverRsts.length == 1 && serverRsts.all (fun frame => frame.errorCode? == some 7) then []
              else [s!"{label}: expected one server RST_STREAM code 7 for stream 1, got {reprStr (serverRsts.map fun frame => frame.errorCode?)}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC7GoAwayPhase : IO (List String) := do
  let label := "HC7(b)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter ← registry.add (isConnUpdate [4096]) 2
    let lateArrived ← Signal.new
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match ctx.connId, req.path with
        | 0, "/hc7-goaway" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc7-goaway")] false "200"
            for chunk in hc7GoAwayChunks do
              let _ ← ctx.sendDataCredit id chunk
            let _ ← LeanIn.Task.EAsync.ofAsync connWaiter.await
            let _ ← LeanIn.Task.EAsync.ofAsync lateArrived.await
            let _ ← ctx.sendGoAway 1 0
            let _ ← ctx.sendTrailers id #[("x-tail", "hc7-goaway")]
            pure ()
        | 0, "/hc7-goaway-late" =>
            ioAsync (Signal.resolve lateArrived ctx.peerPush)
        | _, "/hc7-goaway-fresh" =>
            ctx.sendShortOk id "hc7-fresh" "goaway-fresh-ok"
        | _, _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc7-goaway")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc7-goaway") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} goaway openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                match ← TransportLeanin.Client.Standalone.openStream standalone
                    (getRequest port "/hc7-goaway-late") .streaming
                    (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
                | .error failure =>
                    noteFailures failRef
                      [s!"{label} late openStream failed: {describeFailure failure}"]
                | .ok lateHandle => do
                    let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                    let _ ← noteFailures failRef
                      (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                    let _ ← connWaiter.await
                    let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
                    let _ ← noteFailures failRef
                      (expectDataEvent s!"{label} queued coalesced data" dataOut hc7GoAwayBody)
                    let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                    let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                    let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                    let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
                    let awaitOutTwo ← TransportLeanin.Client.StreamHandle.await handle
                    let _ ← noteFailures failRef
                      ((expectTrailersEvent s!"{label} trailers" trailersOut
                          [("x-tail", "hc7-goaway")])
                       ++ (expectEndEvent s!"{label} end" endOut)
                       ++ (expectNextNone s!"{label} after end" noneOut)
                       ++ (expectAwaitCached s!"{label} await" 200 2 headers
                            [("x-tail", "hc7-goaway")] awaitOut awaitOutTwo))
                    let lateOne ← TransportLeanin.Client.StreamHandle.next? lateHandle
                    let lateTwo ← TransportLeanin.Client.StreamHandle.next? lateHandle
                    let lateAwait ← TransportLeanin.Client.StreamHandle.await lateHandle
                    let _ ← noteFailures failRef
                      ((expectStreamFailure s!"{label} late next?" (isGoAwayUnprocessedStream 1)
                          ".stream (.transport (.goAwayUnprocessed 1))" lateOne)
                       ++ (expectStreamFailure s!"{label} late sticky next?"
                            (isGoAwayUnprocessedStream 1)
                            ".stream (.transport (.goAwayUnprocessed 1))" lateTwo)
                       ++ (expectStreamFailure s!"{label} late await"
                            (isGoAwayUnprocessedStream 1)
                            ".stream (.transport (.goAwayUnprocessed 1))" lateAwait))
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc7-goaway-fresh") .streaming
                (options := { retainBody := false }) with
            | .error failure =>
                noteFailures failRef [s!"{label} fresh openStream failed: {describeFailure failure}"]
            | .ok freshHandle => do
                let freshFailures ← consumeShortNonRetaining s!"{label} fresh"
                  freshHandle "hc7-fresh" "goaway-fresh-ok"
                let _ ← noteFailures failRef freshFailures
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let closes ← peer.closesSnapshot
        let goAwayFrame? := frames.toList.findSome? fun frame =>
          if frame.direction == "server" && frame.kind == "GOAWAY" then some frame else none
        pure (driverFailures
          ++ (if accepts == 2 then []
              else [s!"{label}: expected 2 accepted connections, got {accepts}"])
          ++ checkRequestOrder label requests
              ["/hc7-goaway", "/hc7-goaway-late", "/hc7-goaway-fresh"] [0, 0, 1]
          ++ (if closes.contains 0 then []
              else [s!"{label}: expected connection 0 to close, got {reprStr closes.toList}"])
          ++ (match goAwayFrame? with
              | some frame =>
                  if frame.lastStreamId? == some 1 && frame.errorCode? == some 0 then []
                  else [s!"{label}: expected GOAWAY last-stream 1 code 0, got {reprStr (frame.lastStreamId?, frame.errorCode?)}"]
              | none => [s!"{label}: peer recorded no server GOAWAY"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC7SignalsPhase : IO (List String) := do
  let label := "HC7(c)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter ← registry.add (isConnUpdate [4096]) 4
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc7-cancel" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc7-cancel")] false "200"
            for chunk in hc7CancelChunks do
              let _ ← ctx.sendDataCredit id chunk
            pure ()
        | "/hc7-deadline" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc7-deadline")] false "200"
            for chunk in hc7DeadlineChunks do
              let _ ← ctx.sendDataCredit id chunk
            pure ()
        | "/hc7-signal-sibling" =>
            ctx.sendShortOk id "hc7-signal-sibling" "signal-sib-ok"
        | "/hc7-signal-follow" =>
            ctx.sendShortOk id "hc7-signal-follow" "signal-follow-ok"
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let cancelHeaders := [("x-row", "hc7-cancel")]
            let deadlineHeaders := [("x-row", "hc7-deadline")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc7-cancel") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
            | .error failure =>
                noteFailures failRef
                  [s!"{label} cancel openStream failed: {describeFailure failure}"]
            | .ok cancelHandle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                match ← TransportLeanin.Client.Standalone.openStream standalone
                    (getRequest port "/hc7-deadline") .streaming
                    (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
                | .error failure =>
                    noteFailures failRef
                      [s!"{label} deadline openStream failed: {describeFailure failure}"]
                | .ok deadlineHandle => do
                    match ← TransportLeanin.Client.Standalone.openStream standalone
                        (getRequest port "/hc7-signal-sibling") .streaming
                        (options := { retainBody := false }) with
                    | .error failure =>
                        noteFailures failRef
                          [s!"{label} sibling openStream failed: {describeFailure failure}"]
                    | .ok siblingHandle => do
                        let cancelHead ← TransportLeanin.Client.StreamHandle.next? cancelHandle
                        let deadlineHead ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
                        let _ ← noteFailures failRef
                          ((expectHeadEvent s!"{label} cancel head" cancelHead 200 2 cancelHeaders)
                           ++ (expectHeadEvent s!"{label} deadline head" deadlineHead 200 2
                                deadlineHeaders))
                        let _ ← connWaiter.await
                        let cancelOut ← TransportLeanin.Client.StreamHandle.cancel cancelHandle
                        let deadlineOut ← TransportLeanin.Client.StreamHandle.deadline deadlineHandle
                        let _ ← noteFailures failRef
                          ((expectStreamOkUnit s!"{label} cancel" cancelOut)
                           ++ (expectStreamOkUnit s!"{label} deadline" deadlineOut))
                        let cancelData ← TransportLeanin.Client.StreamHandle.next? cancelHandle
                        let deadlineData ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
                        let _ ← noteFailures failRef
                          ((expectDataEvent s!"{label} cancel queued data" cancelData hc7CancelBody)
                           ++ (expectDataEvent s!"{label} deadline queued data" deadlineData
                                hc7DeadlineBody))
                        let cancelFail1 ← TransportLeanin.Client.StreamHandle.next? cancelHandle
                        let cancelFail2 ← TransportLeanin.Client.StreamHandle.next? cancelHandle
                        let cancelAwait ← TransportLeanin.Client.StreamHandle.await cancelHandle
                        let deadlineFail1 ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
                        let deadlineFail2 ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
                        let deadlineAwait ← TransportLeanin.Client.StreamHandle.await deadlineHandle
                        let _ ← noteFailures failRef
                          ((expectStreamFailure s!"{label} cancel next? one"
                              isCancelledFailure ".stream .cancelled" cancelFail1)
                           ++ (expectStreamFailure s!"{label} cancel sticky next? two"
                                isCancelledFailure ".stream .cancelled" cancelFail2)
                           ++ (expectStreamFailure s!"{label} cancel await"
                                isCancelledFailure ".stream .cancelled" cancelAwait)
                           ++ (expectStreamFailure s!"{label} deadline next? one"
                                isDeadlineFailure ".stream .deadline" deadlineFail1)
                           ++ (expectStreamFailure s!"{label} deadline sticky next? two"
                                isDeadlineFailure ".stream .deadline" deadlineFail2)
                           ++ (expectStreamFailure s!"{label} deadline await"
                                isDeadlineFailure ".stream .deadline" deadlineAwait))
                        let siblingFailures ← consumeShortNonRetaining s!"{label} sibling"
                          siblingHandle "hc7-signal-sibling" "signal-sib-ok"
                        let _ ← noteFailures failRef siblingFailures
                        match ← TransportLeanin.Client.Standalone.openStream standalone
                            (getRequest port "/hc7-signal-follow") .streaming
                            (options := { retainBody := false }) with
                        | .error failure =>
                            noteFailures failRef
                              [s!"{label} follow openStream failed: {describeFailure failure}"]
                        | .ok followHandle => do
                            let followFailures ← consumeShortNonRetaining s!"{label} follow"
                              followHandle "hc7-signal-follow" "signal-follow-ok"
                            let _ ← noteFailures failRef followFailures
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let rsts := clientRsts frames
        let rstIds := rsts.map fun frame => frame.streamId
        let allowedKinds := ["PREFACE", "SETTINGS", "SETTINGS_ACK", "HEADERS",
          "WINDOW_UPDATE", "RST_STREAM"]
        let unexpectedKinds := (clientFrames frames).filter fun frame =>
          !allowedKinds.contains frame.kind
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests
              ["/hc7-cancel", "/hc7-deadline", "/hc7-signal-sibling",
                "/hc7-signal-follow"] [0, 0, 0, 0]
          ++ checkNoStreamUpdates label frames 1
          ++ checkNoStreamUpdates label frames 3
          ++ (if rsts.length == 2 && rstIds.contains 1 && rstIds.contains 3
                && rsts.all (fun frame => frame.errorCode? == some 8) then []
              else [s!"{label}: expected exactly two client RST_STREAM CANCEL frames for streams 1 and 3, got {reprStr (rsts.map fun frame => (frame.streamId, frame.errorCode?))}"])
          ++ (if unexpectedKinds.isEmpty then []
              else [s!"{label}: unexpected client frame kinds {reprStr (unexpectedKinds.map fun frame => frame.kind)}"])
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC7LossPhase : IO (List String) := do
  let label := "HC7(d)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let registry ← WaiterRegistry.new
    let connWaiter ← registry.add (isConnUpdate [4096]) 2
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc7-loss" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc7-loss")] false "200"
            for chunk in hc7LossChunks do
              let _ ← ctx.sendDataCredit id chunk
            let _ ← LeanIn.Task.EAsync.ofAsync connWaiter.await
            ioAsync (ctx.closeAbrupt)
            pure ()
        | _ => pure ()
      onClientFrame := waiterHook registry }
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
            let headers := [("x-row", "hc7-loss")]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc7-loss") .streaming
                (options := { retainBody := false, coalesceChunkSize := some 65536 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                let _ ← connWaiter.await
                let mut received := ByteArray.empty
                let mut done := false
                let mut lossSeen := false
                let mut loopFailures : List String := []
                for _ in [:16] do
                  if !done then do
                    let out ← TransportLeanin.Client.StreamHandle.next? handle
                    match out with
                    | .ok (some (.data bytes)) => received := received ++ bytes
                    | .ok (some .end) =>
                        loopFailures := loopFailures
                          ++ [s!"{label}: observed a clean .end after connection loss"]
                        done := true
                    | .ok (some (.trailers fields)) =>
                        loopFailures := loopFailures
                          ++ [s!"{label}: observed a synthetic .trailers event after connection loss: {reprStr (headerPairs fields)}"]
                        done := true
                    | .ok (some event) =>
                        loopFailures := loopFailures
                          ++ [s!"{label}: unexpected event {describeStreamEvent? (some event)}"]
                        done := true
                    | .ok none =>
                        loopFailures := loopFailures
                          ++ [s!"{label}: next? returned none before the typed connection-loss failure"]
                        done := true
                    | .error failure =>
                        if isConnectionLostStream failure then
                          lossSeen := true
                        else
                          loopFailures := loopFailures
                            ++ [s!"{label}: expected typed connection-lost failure, got {describeFailure failure}"]
                        done := true
                let _ ← noteFailures failRef loopFailures
                if !lossSeen then
                  noteFailures failRef [s!"{label}: no typed connection-lost failure observed"]
                else do
                  let _ ← noteFailures failRef
                    (if received.size <= hc7LossBody.size
                        && bytesEqual (hc7LossBody.extract 0 received.size) received then []
                     else [s!"{label}: delivered {received.size} octets do not match the scripted prefix of {hc7LossBody.size}"])
                  let nextOne ← TransportLeanin.Client.StreamHandle.next? handle
                  let nextTwo ← TransportLeanin.Client.StreamHandle.next? handle
                  let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
                  let _ ← noteFailures failRef
                    ((expectStreamFailure s!"{label} sticky next? one"
                        isConnectionLostStream
                        ".stream (.transport (.connectionLost detail)) with nonempty detail"
                        nextOne)
                     ++ (expectStreamFailure s!"{label} sticky next? two"
                          isConnectionLostStream
                          ".stream (.transport (.connectionLost detail)) with nonempty detail"
                          nextTwo)
                     ++ (expectStreamFailure s!"{label} sticky await"
                          isConnectionLostStream
                          ".stream (.transport (.connectionLost detail)) with nonempty detail"
                          awaitOne))
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let lossRequests := requests.toList.filter fun request => request.path == "/hc7-loss"
        let dataFrames := serverDataFramesFor frames 1
        let appTotal := dataFrames.foldl (fun acc frame => acc + frame.payloadSize) 0
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if lossRequests.length == 1 then []
              else [s!"{label}: expected exactly one /hc7-loss request (no replay), got {lossRequests.length}"])
          ++ (if appTotal == 8192 then []
              else [s!"{label}: expected 8192 scripted server DATA application octets, got {appTotal}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC7 : IO Bool := do
  let fReset ← runHC7ResetPhase
  let fGoAway ← runHC7GoAwayPhase
  let fSignals ← runHC7SignalsPhase
  let fLoss ← runHC7LossPhase
  finishRow "HC7" (fReset ++ fGoAway ++ fSignals ++ fLoss)

/-! ## HC8 — preservation controls, HTTP/1.1 and scope note -/

def hc8DefaultCount : Nat := 512
def hc8DefaultSize : Nat := 16384
def hc8DefaultSeed : Nat := 8
def hc8DefaultChunks : Array ByteArray :=
  makeChunks hc8DefaultCount hc8DefaultSize hc8DefaultSeed
def hc8DefaultBody : ByteArray :=
  expectedPatternBody hc8DefaultCount hc8DefaultSize hc8DefaultSeed
def hc8DefaultHeaders : List (String × String) := [("x-row", "hc8-default")]
def hc8DefaultTrailers : List (String × String) := [("x-tail", "hc8-default")]

def hc8H1Seed : Nat := 81
def hc8H1Body : ByteArray := patternBytes 9216 hc8H1Seed
def hc8H1Chunks : Array ByteArray :=
  #[hc8H1Body.extract 0 4096, hc8H1Body.extract 4096 8192,
    hc8H1Body.extract 8192 9216]
def hc8H1Trailers : List (String × String) := [("x-tail", "hc8-h1")]
def hc8H1Headers : List (String × String) := h1ChunkedHeaders "hc8-h1"

def runHC8DefaultPhase : IO (List String) := do
  let label := "HC8(a)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc8-default" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc8-default")] false "200"
            let mut kept := true
            for index in [:hc8DefaultCount] do
              if kept then
                match hc8DefaultChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                    if kept && (index == 100 || index == 300) then
                      let ok2 ← ctx.sendDataCredit id ByteArray.empty
                      if !ok2 then kept := false
                | none => pure ()
            if kept then
              let _ ← ctx.sendTrailers id #[("x-tail", "hc8-default")]
              pure ()
        | _ => pure () }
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
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc8-default") .streaming
                (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 hc8DefaultHeaders)
                let mut dataFailures : List String := []
                let mut offset := 0
                for index in [:hc8DefaultCount] do
                  let out ← TransportLeanin.Client.StreamHandle.next? handle
                  dataFailures := dataFailures
                    ++ expectDataSlice s!"{label} data {index}" out hc8DefaultBody
                         offset hc8DefaultSize
                  offset := offset + hc8DefaultSize
                let _ ← noteFailures failRef dataFailures
                let _ ← noteFailures failRef
                  (if offset == hc8DefaultBody.size then []
                   else [s!"{label}: expected {hc8DefaultBody.size} delivered octets, got {offset}"])
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
                let _ ← noteFailures failRef
                  ((expectTrailersEvent s!"{label} trailers" trailersOut hc8DefaultTrailers)
                   ++ (expectEndEvent s!"{label} end" endOut)
                   ++ (expectNextNone s!"{label} after end" noneOut)
                   ++ (expectAwaitRetained s!"{label} await" 200 2 hc8DefaultHeaders
                        hc8DefaultBody hc8DefaultTrailers awaitOut))
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let dataFrames := serverDataFramesFor frames 1
        let nonEmpty := dataFrames.filter fun frame => frame.payloadSize > 0
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ checkRequestOrder label requests ["/hc8-default"] [0]
          ++ (if nonEmpty.length == hc8DefaultCount then []
              else [s!"{label}: expected {hc8DefaultCount} non-empty server DATA frames, got {nonEmpty.length}"])
          ++ (if dataFrames.length == hc8DefaultCount + 2 then []
              else [s!"{label}: expected {hc8DefaultCount + 2} server DATA frames including two zero-length frames, got {dataFrames.length}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def consumeHC8NonRetaining512 (label : String) (handle : StreamHandle) :
    LeanIn.Task.Async (List String) := do
  let headOut ← TransportLeanin.Client.StreamHandle.next? handle
  let mut failures := expectHeadEvent s!"{label} head" headOut 200 2 hc8DefaultHeaders
  let mut offset := 0
  for index in [:hc8DefaultCount] do
    let out ← TransportLeanin.Client.StreamHandle.next? handle
    failures := failures
      ++ expectDataSlice s!"{label} data {index}" out hc8DefaultBody offset hc8DefaultSize
    offset := offset + hc8DefaultSize
  failures := failures
    ++ (if offset == hc8DefaultBody.size then []
        else [s!"{label}: expected {hc8DefaultBody.size} delivered octets, got {offset}"])
  let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
  let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
  let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
  pure (failures
    ++ expectTrailersEvent s!"{label} trailers" trailersOut hc8DefaultTrailers
    ++ expectEndEvent s!"{label} end" endOut
    ++ expectNextNone s!"{label} after end" noneOut
    ++ expectAwaitCached s!"{label} await" 200 2 hc8DefaultHeaders hc8DefaultTrailers
         awaitOne awaitTwo)

def runHC8NonRetainingPhase : IO (List String) := do
  let label := "HC8(b)"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let behavior : H2Behavior := {
      onStream := fun ctx id req => do
        match req.path with
        | "/hc8-nr-standalone" | "/hc8-nr-client" => do
            let _ ← ctx.sendHeaders id #[("x-row", "hc8-default")] false "200"
            let mut kept := true
            for index in [:hc8DefaultCount] do
              if kept then
                match hc8DefaultChunks[index]? with
                | some chunk =>
                    let ok ← ctx.sendDataCredit id chunk
                    if !ok then kept := false
                    if kept && (index == 100 || index == 300) then
                      let ok2 ← ctx.sendDataCredit id ByteArray.empty
                      if !ok2 then kept := false
                | none => pure ()
            if kept then
              let _ ← ctx.sendTrailers id #[("x-tail", "hc8-default")]
              pure ()
        | _ => pure () }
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
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/hc8-nr-standalone") .streaming
                (options := { retainBody := false }) with
            | .error failure =>
                noteFailures failRef
                  [s!"{label} standalone openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let failures ← consumeHC8NonRetaining512 s!"{label} standalone" handle
                let _ ← noteFailures failRef failures
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
        let cfgClient := makeClientConfig (.http2)
        match ← LeanIn.Task.Async.ofIO
            (TransportLeanin.Client.Client.new e cfgClient controls) with
        | .error err =>
            noteFailures failRef [s!"{label} Client.new failed: {reprStr err}"]
        | .ok client => do
            match ← TransportLeanin.Client.Client.openStream client
                (getRequest port "/hc8-nr-client") .streaming
                (options := { retainBody := false }) with
            | .error failure =>
                noteFailures failRef
                  [s!"{label} client openStream failed: {describeFailure failure}"]
            | .ok handle => do
                let failures ← consumeHC8NonRetaining512 s!"{label} client" handle
                let _ ← noteFailures failRef failures
            let closeOut ← runUnpinnedIO clientPush
              (TransportLeanin.Client.Client.close client)
            let _ ← noteFailures failRef
              (match closeOut with
               | none => []
               | some err => [s!"{label} Client.close returned {reprStr err}"])
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        pure (driverFailures
          ++ (if accepts == 2 then []
              else [s!"{label}: expected 2 accepted connections, got {accepts}"])
          ++ checkRequestOrder label requests
              ["/hc8-nr-standalone", "/hc8-nr-client"] [0, 1]
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

partial def h1ConsumeGatedChunks (label : String) (handle : StreamHandle)
    (chunks : Array ByteArray) (gates : Array Gate) (acks : Array Signal)
    (peer : H1Peer) (index : Nat) (failRef : Std.Mutex (List String)) :
    LeanIn.Task.Async Unit := do
  if index < chunks.size then
    match chunks[index]?, gates[index]?, acks[index]? with
    | some expected, some gate, some ack => do
        let push ← LeanIn.Task.Async.ofIO peer.shared.push
        LeanIn.Task.Async.ofIO (Gate.resolve gate push)
        let _ ← Signal.await ack
        let out ← TransportLeanin.Client.StreamHandle.next? handle
        let _ ← noteFailures failRef
          (expectDataEvent s!"{label} data {index}" out expected)
        h1ConsumeGatedChunks label handle chunks gates acks peer (index + 1) failRef
    | _, _, _ =>
        noteFailures failRef [s!"{label}: missing gate or ack for data piece {index}"]
  else pure ()

def runH1Case (label : String) (options : Http.Session.StreamOptions)
    (retainBody : Bool) (viaClient : Bool) : IO (List String) := do
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let tag := "hc8-h1"
    let gates ← makeGates 3
    let acks ← makeSignals 3
    let wirePieces := hc8H1Chunks.toList.map chunkedPieceBytes
    let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool :=
      fun ctx req => do
        if req.path == "/hc8-h1" then
          h1SendGatedChunkedResponse ctx tag wirePieces gates acks hc8H1Trailers
        else pure true
    let expectedSent :=
      (h1ResponseHead "200 OK" hc8H1Headers).size
        + (wirePieces.foldl (fun acc piece => acc + piece.size) 0)
        + (chunkedTerminator hc8H1Trailers).size
    withH1PeerFailures clientPush onRequest label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let opened ← IO.mkRef false
      let consumeAndCheck : StreamHandle → LeanIn.Task.Async Unit := fun handle => do
        let headOut ← TransportLeanin.Client.StreamHandle.next? handle
        let _ ← noteFailures failRef
          (expectHeadEvent s!"{label} head" headOut 200 1 hc8H1Headers)
        h1ConsumeGatedChunks label handle hc8H1Chunks gates acks peer 0 failRef
        let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
        let endOut ← TransportLeanin.Client.StreamHandle.next? handle
        let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
        let _ ← noteFailures failRef
          ((expectTrailersEvent s!"{label} trailers" trailersOut hc8H1Trailers)
           ++ (expectEndEvent s!"{label} end" endOut)
           ++ (expectNextNone s!"{label} after end" noneOut))
        if retainBody then do
          let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
          let _ ← noteFailures failRef
            (expectAwaitRetained s!"{label} await" 200 1 hc8H1Headers hc8H1Body
              hc8H1Trailers awaitOut)
        else do
          let awaitOne ← TransportLeanin.Client.StreamHandle.await handle
          let awaitTwo ← TransportLeanin.Client.StreamHandle.await handle
          let _ ← noteFailures failRef
            (expectAwaitCached s!"{label} await" 200 1 hc8H1Headers hc8H1Trailers
              awaitOne awaitTwo)
      let driver : LeanIn.Task.Async Unit := do
        if viaClient then do
          let cfg := makeClientConfig (.http1)
          match ← LeanIn.Task.Async.ofIO
              (TransportLeanin.Client.Client.new e cfg controls) with
          | .error err =>
              noteFailures failRef [s!"{label} Client.new failed: {reprStr err}"]
          | .ok client => do
              match ← TransportLeanin.Client.Client.openStream client
                  (getRequest port "/hc8-h1") .streaming options with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  consumeAndCheck handle
              let closeOut ← runUnpinnedIO clientPush
                (TransportLeanin.Client.Client.close client)
              let _ ← noteFailures failRef
                (match closeOut with
                 | none => []
                 | some err => [s!"{label} Client.close returned {reprStr err}"])
        else do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/hc8-h1") .streaming options with
              | .error failure =>
                  noteFailures failRef
                    [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  consumeAndCheck handle
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef (checkStandaloneClose label closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let accepts ← peer.acceptsCount
        let requests ← peer.requestsSnapshot
        let sentBytes ← peer.sentBytesSnapshot
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if requests.size == 1 then []
              else [s!"{label}: expected 1 request, got {requests.size}"])
          ++ (if requests.all (fun request =>
                  request.path == "/hc8-h1" && request.method == "GET" && request.body.isEmpty) then []
              else [s!"{label}: expected one bodyless GET /hc8-h1"])
          ++ (if sentBytes == expectedSent then []
              else [s!"{label}: expected {expectedSent} response wire bytes, got {sentBytes}"]))
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runHC8H1Phase : IO (List String) := do
  let f0 ← runH1Case "HC8(c) standalone default"
    (options := {}) true false
  let f1 ← runH1Case "HC8(c) standalone retain coalesce"
    (options := { coalesceChunkSize := some 65536 }) true false
  let f2 ← runH1Case "HC8(c) standalone non-retaining"
    (options := { retainBody := false }) false false
  let f3 ← runH1Case "HC8(c) standalone non-retaining coalesce"
    (options := { retainBody := false, coalesceChunkSize := some 65536 }) false false
  let f4 ← runH1Case "HC8(c) client non-retaining coalesce"
    (options := { retainBody := false, coalesceChunkSize := some 65536 }) false true
  pure (f0 ++ f1 ++ f2 ++ f3 ++ f4)

def runHC8 : IO Bool := do
  let fDefault ← runHC8DefaultPhase
  let fNonRetaining ← runHC8NonRetainingPhase
  let fH1 ← runHC8H1Phase
  printEvidence "HC8" "cleartext_h2c_rows=HC1-HC7,HC8a,HC8b shared_handle_path=H2Connection verified_tls_h2_contract=transport-leanin-tls-h2-client-contract separate_control=true no_tls_peer=true"
  finishRow "HC8" (fDefault ++ fNonRetaining ++ fH1)

end ClientH2CoalesceContract

def main : IO UInt32 := do
  let mut ok := true
  for run in [
      ClientH2CoalesceContract.runHC1,
      ClientH2CoalesceContract.runHC2,
      ClientH2CoalesceContract.runHC3,
      ClientH2CoalesceContract.runHC4,
      ClientH2CoalesceContract.runHC5,
      ClientH2CoalesceContract.runHC6,
      ClientH2CoalesceContract.runHC7,
      ClientH2CoalesceContract.runHC8] do
    let passed ← run
    if !passed then ok := false
  if ok then pure 0 else pure 1

/-
  Behavior contract for the typed HTTP/2 retaining response-frame-budget refusal of the public
  `TransportLeanin.Client` facade.

  Actor: Lean caller tasks on an owner `LeanIn.Runtime.Executor` driving the public
  `TransportLeanin.Client` `Standalone` and `Client` entries (`run`, `openStream`, `close`) and
  reading the returned `Http.Session.Failure Error`, `Http.Session.StreamPolicyFailure Error`,
  `StreamHandle.next?` and `StreamHandle.await` outcomes; the wire actor is the check-owned
  in-process loopback h2c peer on `127.0.0.1` at an ephemeral port.

  Boundary: public `Standalone.new`/`run`/`openStream`/`close`, `Client.new`/`run`/`openStream`/
  `close`, `StreamHandle.next?`/`await`, typed `Http.Session.Failure`/`StreamPolicyFailure`/
  `StreamFailure`/`StreamRefusal` outcomes, the public budget constant
  `Http.H2.maxFramesPerStreamResponse`, and the peer's recorded accepted connections, request
  HEADERS, client frames (`WINDOW_UPDATE`, `RST_STREAM`) and connection close observations. No
  private connection, handle, queue, lane, latch or backend state is named or read.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):

  ### HB1 — Budget constant and 16 MiB retaining refusal at every public surface
  * `Http.H2.maxFramesPerStreamResponse == 1024`.
  * Over-budget 16 MiB retaining response (HEADERS `:status 200`, `content-length: 16777216`,
    1024 x 16384-byte DATA frames, trailing HEADERS) refused with the typed budget error at every
    public surface: `Standalone` streaming `next?`, streaming `await`, `.awaitOnly` `await`,
    buffered `run`; `Client` buffered `run`, streaming `next?`, streaming `await`. The inner
    error's exact `toString` and `reprStr` renderings are asserted, all base-available generic
    error classes are rejected, no `.refusal (.bodyTooLarge _)` / `.stream .cancelled` /
    `.stream .deadline` shape is accepted, repeated operations stay sticky, and each path is
    requested exactly once on one newly accepted connection (no replay).

  ### HB2 — Connection/stream scoping after refusal and replacement connection
  * One accepted connection carries `/over-a` (over-budget retaining) and a held sibling
    `/sibling-b` whose 200 HEADERS arrive without END_STREAM before the over-budget response;
    both handles report the same typed budget error sticky, with no client per-stream
    `RST_STREAM`, and connection 0 closes. A later `/after` request opens replacement
    connection 1, succeeds with 200 body `ok`, and the earlier handles stay sticky.

  ### HB3 — 8 MiB retaining success control
  * Scripted `/retain-8m` (HEADERS with `content-length: 8388608`, 512 x 16384-byte DATA frames,
    non-empty trailers): `next?` yields exact head, 512 exact data pieces, exact trailers, end
    and `none`; `await` returns the exact 8 MiB response and repeats cached; connection reuse
    serves `/reuse-8m` with 200 body `ok` on the same accepted connection; no client
    `RST_STREAM`.

  ### HB4 — 16 MiB non-retaining success control
  * Scripted `/nonretain-16m` (HEADERS with `content-length: 16777216`, 1024 x 16384-byte DATA
    frames under credit-gated sending, non-empty trailers) with `retainBody := false`: `next?`
    yields head, 1024 exact data pieces, trails, end and `none`; `await` returns exact metadata
    and trailers with an empty body and repeats cached; the peer observes the stream and
    connection credit updates, all 1024 DATA frames, no client `RST_STREAM`.

  Run from `packages/transport-leanin`:
    lake build transport-leanin-client-h2-retaining-budget-contract &&
    lake exe transport-leanin-client-h2-retaining-budget-contract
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

namespace ClientH2RetainingBudgetContract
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
  expectClose : Std.Mutex Bool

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

def H2PeerShared.setExpectClose (shared : H2PeerShared) : IO Unit := do
  shared.expectClose.atomically do
    set (true : Bool)

def H2PeerShared.expectingClose (shared : H2PeerShared) : IO Bool :=
  shared.expectClose.atomically do pure (← get)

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
      let expected ← ioAsync (ctx.shared.expectingClose)
      if expected then pure ()
      else throw (IO.userError "h2 peer connection writer is closed")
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
          catch error => do
            let expected ← ioAsync (ctx.shared.expectingClose)
            if !expected then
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
              catch error => do
                let expected ← ioAsync (ctx.shared.expectingClose)
                if !expected then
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
  let expectClose ← Std.Mutex.new (false : Bool)
  let shared : H2PeerShared := {
    clientPush := clientPush
    accepts := accepts
    frames := frames
    requests := requests
    events := events
    closeState := closeState
    failure := failure
    ready := ready
    pushRef := pushRef
    expectClose := expectClose }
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
    retry := { maxAttempts := 3 }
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
/-! ### Budget error vocabulary helpers -/

def expectedBudgetToString : String :=
  "HTTP/2 response frame budget exceeded: 1024 frames"

def expectedBudgetReprStr : String :=
  "TransportLeanin.Client.Error.h2ResponseFrameBudgetExceeded 1024"

/-- Reject every generic error class that exists at the pre-change vocabulary; only the
new typed budget constructor falls through the wildcard. -/
def genericErrorClass? : Error → Option String
  | .protocolRefused _ => some "protocolRefused"
  | .unresolvedDestination _ => some "unresolvedDestination"
  | .wrongDestination _ _ => some "wrongDestination"
  | .unboundContext => some "unboundContext"
  | .wrongWorker _ _ => some "wrongWorker"
  | .wrongExecutor => some "wrongExecutor"
  | .busy _ => some "busy"
  | .closing => some "closing"
  | .closed => some "closed"
  | .drainDeadline => some "drainDeadline"
  | .connectionLost _ => some "connectionLost"
  | .goAwayUnprocessed _ => some "goAwayUnprocessed"
  | .transport _ => some "transport"
  | other =>
      match other with
      | .signer _ => some "signer"
      | _ => none

def checkBudgetInner (label : String) (err : Error) : List String :=
  let classFailures :=
    match genericErrorClass? err with
    | some cls =>
        [s!"{label}: expected typed budget error, got generic class {cls} with toString {reprStr (toString err)}"]
    | none => []
  classFailures
    ++ (if toString err == expectedBudgetToString then []
        else [s!"{label}: expected toString {reprStr expectedBudgetToString}, got {reprStr (toString err)}"])
    ++ (if reprStr err == expectedBudgetReprStr then []
        else [s!"{label}: expected reprStr {reprStr expectedBudgetReprStr}, got {reprStr (reprStr err)}"])

def checkBufferedBudget (label : String)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response =>
      [s!"{label}: expected typed budget error, got response status {response.status.code} body {describeBytes response.body}"]
  | .error failure =>
      match failure with
      | .transport err => checkBudgetInner label err
      | other =>
          [s!"{label}: expected Failure.transport carrying the typed budget error, got {reprStr other}"]

def checkStreamBudgetFailure {α : Type} (label : String)
    (outcome : Except PolicyFailure α) : List String :=
  match outcome with
  | .ok _ =>
      [s!"{label}: expected typed budget stream failure, got success"]
  | .error failure =>
      match failure with
      | .stream (.transport err) => checkBudgetInner label err
      | .refusal refusal =>
          match refusal with
          | .bodyTooLarge limit =>
              [s!"{label}: expected typed budget stream failure, got .refusal (.bodyTooLarge {limit})"]
          | _ =>
              [s!"{label}: expected typed budget stream failure, got .refusal {reprStr refusal}"]
      | .stream .cancelled =>
          [s!"{label}: expected typed budget stream failure, got .stream .cancelled"]
      | .stream .deadline =>
          [s!"{label}: expected typed budget stream failure, got .stream .deadline"]
      | .stream other =>
          [s!"{label}: expected typed budget stream failure, got .stream {reprStr other}"]
      | .deliveryFailed detail =>
          [s!"{label}: expected typed budget stream failure, got .deliveryFailed {reprStr detail}"]

partial def drainUntilBudgetFailure (label : String) (handle : StreamHandle)
    (steps : Nat := 1100) : LeanIn.Task.Async (List String) := do
  let out ← StreamHandle.next? handle
  match out with
  | .ok none =>
      pure [s!"{label}: next? returned .ok none before a typed failure"]
  | .ok (some (.head _)) =>
      if steps == 0 then
        pure [s!"{label}: next? did not surface a typed failure within the step limit"]
      else
        drainUntilBudgetFailure label handle (steps - 1)
  | .ok (some (.data _)) =>
      if steps == 0 then
        pure [s!"{label}: next? did not surface a typed failure within the step limit"]
      else
        drainUntilBudgetFailure label handle (steps - 1)
  | .ok (some event) =>
      pure [s!"{label}: expected only head/data events before the typed failure, got {describeStreamEvent? (some event)}"]
  | .error failure =>
      let sticky1 ← StreamHandle.next? handle
      let sticky2 ← StreamHandle.next? handle
      let await1 ← StreamHandle.await handle
      let await2 ← StreamHandle.await handle
      pure (checkStreamBudgetFailure label out
        ++ checkStreamBudgetFailure s!"{label} repeated next? 1" sticky1
        ++ checkStreamBudgetFailure s!"{label} repeated next? 2" sticky2
        ++ checkStreamBudgetFailure s!"{label} await" await1
        ++ checkStreamBudgetFailure s!"{label} repeated await" await2)

def acceptDeltaFailure (label : String) (before after : Nat) : List String :=
  if after == before + 1 then []
  else [s!"{label}: expected exactly 1 new accepted connection, got before={before} after={after}"]

def requestPathCountsFailures (label : String) (requests : Array H2RequestRecord)
    (paths : List String) : List String :=
  paths.flatMap fun path =>
    let count := (requests.toList.filter fun request => request.path == path).length
    if count == 1 then []
    else [s!"{label}: expected exactly one request for {path}, got {count}"]

def expectStandaloneClose (label : String)
    (outcome : Except Error (Option Error)) : List String :=
  match outcome with
  | .ok none => []
  | .ok (some err) => [s!"{label}: expected .ok none, got .ok (some {reprStr err})"]
  | .error err => [s!"{label}: expected .ok none, got .error {reprStr err}"]

/-! ### Over-budget retaining peer script -/

def overBudgetChunkCount : Nat := 1024
def overBudgetChunkSize : Nat := 16384
def overBudgetSeed : Nat := 41

def sendOverBudgetResponse (ctx : H2ConnCtx) (id : UInt32) (tag : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  ioAsync (ctx.shared.setExpectClose)
  let _ ← ctx.sendHeaders id
    #[("content-type", "application/octet-stream"),
      ("content-length", "16777216"),
      ("x-stream-id", tag)] false "200"
  let mut kept := true
  for index in [:overBudgetChunkCount] do
    if kept then do
      let chunk := patternBytes overBudgetChunkSize
        ((overBudgetSeed + index * 37) % 251)
      let ok ← ctx.sendDataCredit id chunk
      if !ok then kept := false
  if kept then
    let _ ← ctx.sendTrailers id
      #[("x-checksum", tag ++ "-sum"), ("x-tail", tag)]
    pure ()

def hb1Behavior : H2Behavior := {
  recordPayloads := false
  onStream := fun ctx id req => do
    match req.path with
    | "/hb1-stream-next" => sendOverBudgetResponse ctx id "hb1-stream-next"
    | "/hb1-stream-await" => sendOverBudgetResponse ctx id "hb1-stream-await"
    | "/hb1-await-only" => sendOverBudgetResponse ctx id "hb1-await-only"
    | "/hb1-buffered" => sendOverBudgetResponse ctx id "hb1-buffered"
    | "/hb1-client-run" => sendOverBudgetResponse ctx id "hb1-client-run"
    | "/hb1-client-next" => sendOverBudgetResponse ctx id "hb1-client-next"
    | "/hb1-client-stream-await" =>
        sendOverBudgetResponse ctx id "hb1-client-stream-await"
    | _ => pure () }

/-! ### HB1 — Budget constant and 16 MiB retaining refusal at every public surface -/

def runHB1 : IO Bool := do
  let label := "HB1"
  let constantFailures :=
    if Http.H2.maxFramesPerStreamResponse == 1024 then []
    else [s!"{label}: expected Http.H2.maxFramesPerStreamResponse == 1024, got {Http.H2.maxFramesPerStreamResponse}"]
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let behavior := hb1Behavior
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              let _ ← noteFailures failRef
                [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              -- Streaming next? refusal.
              let before1 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/hb1-stream-next") .streaming (options := {}) with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} Standalone streaming next? openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let rowFailures ← drainUntilBudgetFailure
                    s!"{label} Standalone streaming next?" handle
                  let after1 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    (rowFailures
                     ++ acceptDeltaFailure s!"{label} Standalone streaming next?"
                          before1 after1)
              -- Streaming await refusal.
              let before2 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/hb1-stream-await") .streaming (options := {}) with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} Standalone streaming await openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let a1 ← StreamHandle.await handle
                  let a2 ← StreamHandle.await handle
                  let after2 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    (checkStreamBudgetFailure s!"{label} Standalone streaming await 1" a1
                     ++ checkStreamBudgetFailure s!"{label} Standalone streaming await 2" a2
                     ++ acceptDeltaFailure s!"{label} Standalone streaming await"
                          before2 after2)
              -- Await-only openStream refusal.
              let before3 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/hb1-await-only") .awaitOnly with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} Standalone awaitOnly openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let a1 ← StreamHandle.await handle
                  let a2 ← StreamHandle.await handle
                  let after3 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    (checkStreamBudgetFailure s!"{label} Standalone awaitOnly await 1" a1
                     ++ checkStreamBudgetFailure s!"{label} Standalone awaitOnly await 2" a2
                     ++ acceptDeltaFailure s!"{label} Standalone awaitOnly"
                          before3 after3)
              -- Buffered Standalone.run refusal.
              let before4 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let runOut ← TransportLeanin.Client.Standalone.run standalone
                (getRequest port "/hb1-buffered")
              let after4 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                (checkBufferedBudget s!"{label} Standalone.run" runOut
                 ++ acceptDeltaFailure s!"{label} Standalone.run" before4 after4)
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneClose s!"{label} Standalone.close" closeOut)
          -- Buffered and streaming Client refusals.
          let cfgClient := makeClientConfig (.http2)
          match ← LeanIn.Task.Async.ofIO
              (TransportLeanin.Client.Client.new e cfgClient controls) with
          | .error err =>
              let _ ← noteFailures failRef [s!"{label} Client.new failed: {reprStr err}"]
          | .ok client => do
              let before5 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let runOut ← TransportLeanin.Client.Client.run client
                (getRequest port "/hb1-client-run")
              let after5 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let _ ← noteFailures failRef
                (checkBufferedBudget s!"{label} Client.run" runOut
                 ++ acceptDeltaFailure s!"{label} Client.run" before5 after5)
              let before6 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              match ← TransportLeanin.Client.Client.openStream client
                  (getRequest port "/hb1-client-next") .streaming (options := {}) with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} Client streaming next? openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let rowFailures ← drainUntilBudgetFailure
                    s!"{label} Client streaming next?" handle
                  let after6 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    (rowFailures
                     ++ acceptDeltaFailure s!"{label} Client streaming next?"
                          before6 after6)
              let before7 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              match ← TransportLeanin.Client.Client.openStream client
                  (getRequest port "/hb1-client-stream-await") .streaming
                  (options := {}) with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} Client streaming await openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let a1 ← StreamHandle.await handle
                  let a2 ← StreamHandle.await handle
                  let after7 ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let _ ← noteFailures failRef
                    (checkStreamBudgetFailure s!"{label} Client streaming await 1" a1
                     ++ checkStreamBudgetFailure s!"{label} Client streaming await 2" a2
                     ++ acceptDeltaFailure s!"{label} Client streaming await"
                          before7 after7)
              let closeOne ← runUnpinnedIO clientPush
                (TransportLeanin.Client.Client.close client)
              let closeTwo ← runUnpinnedIO clientPush
                (TransportLeanin.Client.Client.close client)
              let _ ← noteFailures failRef
                ((match closeOne with
                  | none => []
                  | some err => [s!"{label} Client.close returned {reprStr err}"])
                 ++ (match closeTwo with
                     | none => []
                     | some err =>
                         [s!"{label} repeated Client.close returned {reprStr err}"]))
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let paths : List String :=
          ["/hb1-stream-next", "/hb1-stream-await", "/hb1-await-only",
           "/hb1-buffered", "/hb1-client-run", "/hb1-client-next",
           "/hb1-client-stream-await"]
        pure (driverFailures
          ++ requestPathCountsFailures label requests paths
          ++ (if accepts == 7 then []
              else [s!"{label}: expected 7 accepted connections, got {accepts}"]))
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label (constantFailures ++ failures)

/-! ### HB2 — Connection/stream scoping after refusal and replacement connection -/

structure TwoPathBarrier where
  seen : Std.Mutex (List String)
  gate : Gate

def TwoPathBarrier.new : IO TwoPathBarrier := do
  pure { seen := ← Std.Mutex.new ([] : List String), gate := ← Gate.new }

def TwoPathBarrier.arrive (barrier : TwoPathBarrier) (path : String) (push : Push) :
    IO Unit := do
  let ready ← barrier.seen.atomically do
    let current ← get
    let seen := if current.contains path then current else path :: current
    set seen
    pure (seen.contains "/over-a" && seen.contains "/sibling-b")
  if ready then
    Gate.resolve barrier.gate push

def hb2SiblingHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "hb2-sibling")]

def hb2AfterHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "hb2-after")]

def hb2Behavior (barrier : TwoPathBarrier) (siblingHeadersSent : Gate) : H2Behavior := {
  recordPayloads := false
  onStream := fun ctx id req => do
    match req.path with
    | "/over-a" => do
        ioAsync (barrier.arrive "/over-a" ctx.peerPush)
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await barrier.gate)
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await siblingHeadersSent)
        sendOverBudgetResponse ctx id "hb2-over-a"
    | "/sibling-b" => do
        ioAsync (barrier.arrive "/sibling-b" ctx.peerPush)
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await barrier.gate)
        let _ ← ctx.sendHeaders id hb2SiblingHeaders.toArray false "200"
        ioAsync (Gate.resolve siblingHeadersSent ctx.peerPush)
        pure ()
    | "/after" => do
        let _ ← ctx.sendHeaders id hb2AfterHeaders.toArray false "200"
        let _ ← ctx.sendDataCredit id "ok".toUTF8 true
        pure ()
    | _ => pure () }

def expectBufferedResponse (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String))
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus}, got error {reprStr failure}"]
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

def runHB2 : IO Bool := do
  let label := "HB2"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let barrier ← TwoPathBarrier.new
      let siblingHeadersSent ← Gate.new
      let behavior := hb2Behavior barrier siblingHeadersSent
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              let _ ← noteFailures failRef
                [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/over-a") .streaming (options := {}) with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} openStream /over-a failed: {describeFailure failure}"]
              | .ok handleA => do
                  match ← TransportLeanin.Client.Standalone.openStream standalone
                      (getRequest port "/sibling-b") .streaming (options := {}) with
                  | .error failure =>
                      let _ ← noteFailures failRef
                        [s!"{label} openStream /sibling-b failed: {describeFailure failure}"]
                  | .ok handleB => do
                      let aFailures ← drainUntilBudgetFailure
                        s!"{label} /over-a" handleA
                      let bFailures ← drainUntilBudgetFailure
                        s!"{label} /sibling-b" handleB
                      let _ ← noteFailures failRef (aFailures ++ bFailures)
                      let _ ← peer.awaitCloses 1
                      let afterOut ← TransportLeanin.Client.Standalone.run
                        standalone (getRequest port "/after")
                      let _ ← noteFailures failRef
                        (expectBufferedResponse s!"{label} /after" 200
                          hb2AfterHeaders "ok".toUTF8 [] afterOut)
                      let aNext ← StreamHandle.next? handleA
                      let aAwait ← StreamHandle.await handleA
                      let bNext ← StreamHandle.next? handleB
                      let bAwait ← StreamHandle.await handleB
                      let _ ← noteFailures failRef
                        (checkStreamBudgetFailure s!"{label} sticky A next?" aNext
                         ++ checkStreamBudgetFailure s!"{label} sticky A await" aAwait
                         ++ checkStreamBudgetFailure s!"{label} sticky B next?" bNext
                         ++ checkStreamBudgetFailure s!"{label} sticky B await" bAwait)
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneClose s!"{label} Standalone.close" closeOut)
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let frames ← peer.framesSnapshot
        let events ← peer.eventsSnapshot
        let overA := requests.toList.filter fun request => request.path == "/over-a"
        let siblingB := requests.toList.filter fun request => request.path == "/sibling-b"
        let after := requests.toList.filter fun request => request.path == "/after"
        let onConn0 := requests.toList.filter fun request => request.connId == 0
        pure (driverFailures
          ++ (if accepts == 2 then []
              else [s!"{label}: expected 2 accepted connections, got {accepts}"])
          ++ (if overA.length == 1 && overA.all (fun request => request.connId == 0) then []
              else [s!"{label}: expected /over-a once on connection 0, got {reprStr (overA.map fun r => (r.path, r.connId))}"])
          ++ (if siblingB.length == 1 && siblingB.all (fun request => request.connId == 0) then []
              else [s!"{label}: expected /sibling-b once on connection 0, got {reprStr (siblingB.map fun r => (r.path, r.connId))}"])
          ++ (if onConn0.length == 2 then []
              else [s!"{label}: expected exactly two requests on connection 0, got {onConn0.length}"])
          ++ (if after.length == 1 && after.all (fun request => request.connId == 1) then []
              else [s!"{label}: expected /after once on connection 1, got {reprStr (after.map fun r => (r.path, r.connId))}"])
          ++ (if requests.size == 3 then []
              else [s!"{label}: expected 3 requests total, got {requests.size}"])
          ++ (if h2CloseEventsOk events 0 1 then []
              else [s!"{label}: expected connection 0 close before connection 1 accept, events {reprStr events.toList}"])
          ++ checkNoClientRsts label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ### HB3 — 8 MiB retaining success control -/

def hb3ChunkCount : Nat := 512
def hb3ChunkSize : Nat := 16384
def hb3Seed : Nat := 101

def hb3Headers : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-length", "8388608"),
   ("x-stream-id", "hb3-retain-8m")]

def hb3Trailers : List (String × String) :=
  [("x-checksum", "hb3-sum"), ("x-tail", "hb3-done")]

def hb3ReuseHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "hb3-reuse")]

def hb3Behavior (chunks : Array ByteArray) : H2Behavior := {
  recordPayloads := false
  onStream := fun ctx id req => do
    match req.path with
    | "/retain-8m" => do
        let _ ← ctx.sendHeaders id hb3Headers.toArray false "200"
        let mut kept := true
        for index in [:hb3ChunkCount] do
          if kept then do
            match chunks[index]? with
            | some chunk =>
                let ok ← ctx.sendDataCredit id chunk
                if !ok then kept := false
            | none => pure ()
        if kept then
          let _ ← ctx.sendTrailers id hb3Trailers.toArray
          pure ()
    | "/reuse-8m" => do
        let _ ← ctx.sendHeaders id hb3ReuseHeaders.toArray false "200"
        let _ ← ctx.sendDataCredit id "ok".toUTF8 true
        pure ()
    | _ => pure () }

def runHB3 : IO Bool := do
  let label := "HB3"
  let chunks := makeChunks hb3ChunkCount hb3ChunkSize hb3Seed
  let expectedBody := expectedPatternBody hb3ChunkCount hb3ChunkSize hb3Seed
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let behavior := hb3Behavior chunks
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              let _ ← noteFailures failRef
                [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/retain-8m") .streaming (options := {}) with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} openStream /retain-8m failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} head" headOut 200 hb3Headers)
                  let mut offset := 0
                  let mut dataFailures : List String := []
                  for index in [:hb3ChunkCount] do
                    let out ← StreamHandle.next? handle
                    dataFailures := dataFailures
                      ++ expectDataSlice s!"{label} data {index}" out expectedBody
                           offset hb3ChunkSize
                    offset := offset + hb3ChunkSize
                  let _ ← noteFailures failRef dataFailures
                  let _ ← noteFailures failRef
                    (if offset == expectedBody.size then []
                     else [s!"{label}: expected {expectedBody.size} delivered octets, got {offset}"])
                  let trailersOut ← StreamHandle.next? handle
                  let endOut ← StreamHandle.next? handle
                  let noneOut ← StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    (expectTrailersEvent s!"{label} trailers" trailersOut hb3Trailers
                     ++ expectEndEvent s!"{label} end" endOut
                     ++ expectNextNone s!"{label} after end" noneOut)
                  let awaitOne ← StreamHandle.await handle
                  let awaitTwo ← StreamHandle.await handle
                  let _ ← noteFailures failRef
                    (expectAwaitRetained s!"{label} await" 200 hb3Headers
                        expectedBody hb3Trailers awaitOne
                     ++ expectAwaitRetained s!"{label} repeated await" 200 hb3Headers
                        expectedBody hb3Trailers awaitTwo
                     ++ (match awaitOne, awaitTwo with
                         | .ok a, .ok b =>
                             if responsesEqual a b then []
                             else [s!"{label}: repeated await returned a different response"]
                         | _, _ => []))
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/reuse-8m") .streaming (options := {}) with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} openStream /reuse-8m failed: {describeFailure failure}"]
              | .ok reuseHandle => do
                  let headOut ← StreamHandle.next? reuseHandle
                  let dataOut ← StreamHandle.next? reuseHandle
                  let endOut ← StreamHandle.next? reuseHandle
                  let noneOut ← StreamHandle.next? reuseHandle
                  let awaitOut ← StreamHandle.await reuseHandle
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} reuse head" headOut 200 hb3ReuseHeaders
                     ++ expectDataEvent s!"{label} reuse data" dataOut "ok".toUTF8
                     ++ expectEndEvent s!"{label} reuse end" endOut
                     ++ expectNextNone s!"{label} reuse after end" noneOut
                     ++ expectAwaitRetained s!"{label} reuse await" 200
                          hb3ReuseHeaders "ok".toUTF8 [] awaitOut)
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneClose s!"{label} Standalone.close" closeOut)
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let frames ← peer.framesSnapshot
        let paths := requests.toList.map fun request => request.path
        let connIds := requests.toList.map fun request => request.connId
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if paths == ["/retain-8m", "/reuse-8m"] then []
              else [s!"{label}: expected requests [/retain-8m, /reuse-8m], got {reprStr paths}"])
          ++ (if connIds == [0, 0] then []
              else [s!"{label}: expected both requests on connection 0, got {reprStr connIds}"])
          ++ checkNoRequestBodies label frames
          ++ checkNoClientRsts label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ### HB4 — 16 MiB non-retaining success control -/

def hb4ChunkCount : Nat := 1024
def hb4ChunkSize : Nat := 16384
def hb4Seed : Nat := 173

def hb4Headers : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-length", "16777216"),
   ("x-stream-id", "hb4-nonretain-16m")]

def hb4Trailers : List (String × String) :=
  [("x-checksum", "hb4-sum"), ("x-tail", "hb4-done")]

def hb4Behavior (chunks : Array ByteArray) (dataConsumed : Gate)
    (clientPush : Push) (ackWaiter : UpdateWaiter) : H2Behavior := {
  recordPayloads := false
  onStream := fun ctx id req => do
    match req.path with
    | "/nonretain-16m" => do
        let _ ← ctx.sendHeaders id hb4Headers.toArray false "200"
        let mut kept := true
        for index in [:hb4ChunkCount] do
          if kept then do
            match chunks[index]? with
            | some chunk =>
                let ok ← ctx.sendDataCredit id chunk
                if !ok then kept := false
            | none => pure ()
        if kept then do
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await dataConsumed)
          let _ ← ctx.sendTrailers id hb4Trailers.toArray
          pure ()
    | _ => pure ()
  onClientFrame := some fun _ctx _frame record =>
    ackWaiter.onClientFrame clientPush record }

def runHB4 : IO Bool := do
  let label := "HB4"
  let chunks := makeChunks hb4ChunkCount hb4ChunkSize hb4Seed
  let expectedBody := expectedPatternBody hb4ChunkCount hb4ChunkSize hb4Seed
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let dataConsumed ← Gate.new
      let ackWaiter ← UpdateWaiter.new hb4ChunkCount (increment? := some hb4ChunkSize)
      let behavior := hb4Behavior chunks dataConsumed clientPush ackWaiter
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              let _ ← noteFailures failRef
                [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/nonretain-16m") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} openStream /nonretain-16m failed: {describeFailure failure}"]
              | .ok handle => do
                  let id? ← streamIdFromHandle s!"{label} handle" handle failRef
                  match id? with
                  | some id => LeanIn.Task.Async.ofIO (UpdateWaiter.setTarget ackWaiter id)
                  | none => pure ()
                  let headOut ← StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    (expectHeadEvent s!"{label} head" headOut 200 hb4Headers)
                  let mut offset := 0
                  let mut dataFailures : List String := []
                  for index in [:hb4ChunkCount] do
                    let out ← StreamHandle.next? handle
                    dataFailures := dataFailures
                      ++ expectDataSlice s!"{label} data {index}" out expectedBody
                           offset hb4ChunkSize
                    offset := offset + hb4ChunkSize
                  let _ ← noteFailures failRef dataFailures
                  let _ ← noteFailures failRef
                    (if offset == expectedBody.size then []
                     else [s!"{label}: expected {expectedBody.size} delivered octets, got {offset}"])
                  match id? with
                  | some _ => ackWaiter.await
                  | none => pure ()
                  LeanIn.Task.Async.ofIO (peer.release dataConsumed)
                  let trailersOut ← StreamHandle.next? handle
                  let endOut ← StreamHandle.next? handle
                  let noneOut ← StreamHandle.next? handle
                  let _ ← noteFailures failRef
                    (expectTrailersEvent s!"{label} trailers" trailersOut hb4Trailers
                     ++ expectEndEvent s!"{label} end" endOut
                     ++ expectNextNone s!"{label} after end" noneOut)
                  let awaitOne ← StreamHandle.await handle
                  let awaitTwo ← StreamHandle.await handle
                  let _ ← noteFailures failRef
                    (expectAwaitEmptyBody s!"{label} await" 200 hb4Headers
                        hb4Trailers awaitOne
                     ++ expectAwaitEmptyBody s!"{label} repeated await" 200 hb4Headers
                        hb4Trailers awaitTwo
                     ++ (match awaitOne, awaitTwo with
                         | .ok a, .ok b =>
                             if responsesEqual a b then []
                             else [s!"{label}: repeated await returned a different response"]
                         | _, _ => []))
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneClose s!"{label} Standalone.close" closeOut)
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let frames ← peer.framesSnapshot
        let paths := requests.toList.map fun request => request.path
        let connIds := requests.toList.map fun request => request.connId
        let streamFailures :=
          match requestForPath? requests "/nonretain-16m" with
          | none => [s!"{label}: peer did not record request /nonretain-16m"]
          | some request =>
              let sid := request.streamId
              let serverFrames := serverFramesFor frames sid
              let serverData := serverFrames.filter fun frame => frame.kind == "DATA"
              let updates := clientWindowUpdates frames sid
              let expectedUpdates := List.replicate hb4ChunkCount (some hb4ChunkSize)
              (if serverData.length == hb4ChunkCount then []
               else [s!"{label}: expected {hb4ChunkCount} server DATA frames, got {serverData.length}"])
              ++ (if serverDataOctetsFor frames sid == hb4ChunkCount * hb4ChunkSize then []
                  else [s!"{label}: expected {hb4ChunkCount * hb4ChunkSize} server DATA octets, got {serverDataOctetsFor frames sid}"])
              ++ (if updates.map (fun frame => frame.increment?) == expectedUpdates then []
                  else [s!"{label}: expected {hb4ChunkCount} stream WINDOW_UPDATEs with increment {hb4ChunkSize}, got {updates.length} updates {reprStr (updates.map fun frame => frame.increment?)}"])
        let connUpdates := clientConnWindowUpdates frames
        let connSum := connUpdates.foldl (fun acc frame => acc + (frame.increment?).getD 0) 0
        pure (driverFailures
          ++ streamFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if paths == ["/nonretain-16m"] then []
              else [s!"{label}: expected request [/nonretain-16m], got {reprStr paths}"])
          ++ (if connIds == [0] then []
              else [s!"{label}: expected request on connection 0, got {reprStr connIds}"])
          ++ (if connUpdates.length == hb4ChunkCount
                && connUpdates.all (fun frame => frame.increment? == some hb4ChunkSize) then []
              else [s!"{label}: expected {hb4ChunkCount} connection WINDOW_UPDATEs with increment {hb4ChunkSize}, got {connUpdates.length} updates {reprStr (connUpdates.map fun frame => frame.increment?)}"])
          ++ (if connSum == hb4ChunkCount * hb4ChunkSize then []
              else [s!"{label}: expected connection credit increments totalling {hb4ChunkCount * hb4ChunkSize}, got {connSum}"])
          ++ checkNoRequestBodies label frames
          ++ checkNoClientRsts label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

end ClientH2RetainingBudgetContract
def main : IO UInt32 := do
  let mut ok := true
  for run in [
      ClientH2RetainingBudgetContract.runHB1,
      ClientH2RetainingBudgetContract.runHB2,
      ClientH2RetainingBudgetContract.runHB3,
      ClientH2RetainingBudgetContract.runHB4] do
    let passed ← run
    if !passed then ok := false
  if ok then pure 0 else pure 1


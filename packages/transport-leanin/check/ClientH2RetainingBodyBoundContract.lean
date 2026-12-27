/-
  Behavior contract for incremental `maxBodyBytes` enforcement on the default retaining HTTP/2
  `.streaming` path of the public `TransportLeanin.Client` facade.

  Actor: Lean caller tasks on an owner `LeanIn.Runtime.Executor` driving the public
  `TransportLeanin.Client` `Standalone`/`Client` entries (`openStream`, `close`) with
  `kind := .streaming` and `StreamOptions` (`retainBody`, `maxBodyBytes`, `coalesceChunkSize`),
  reading `StreamHandle.next?`/`await`/`cancel`/`deadline`/`streamId?` outcomes; the wire actor
  is the check-owned in-process loopback h2c peer on `127.0.0.1` at an ephemeral port and, for
  RBB8, a compact check-owned in-process loopback HTTP/1.1 peer.

  Boundary: public `Standalone.new/openStream/close`, `Client.new/openStream/close`,
  `StreamHandle` operations, typed `Http.Session.StreamPolicyFailure`/`StreamRefusal`/
  `StreamEvent`/`Response`, public `Http.H2.maxFramesPerStreamResponse` and
  `Http.H2.ProtocolError.reset`, peer-recorded accepted connections, requests, and server/client
  frames (`RST_STREAM` id/code, `WINDOW_UPDATE`, `GOAWAY`, HEADERS/DATA), and connection close.
  No private connection, handle, queue, lane, latch or backend state is read.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):

  ### RBB1 — Incremental crossing refusal before completion
  * Default retaining `.streaming` crossing `maxBodyBytes := some L` before peer trailers: first
    `next?` is `.refusal (.bodyTooLarge L)` (queued head dropped), pre-release `await` is the
    same refusal, repeated `next?`/`await` are sticky, peer records exactly one client
    `RST_STREAM` code `0x8` CANCEL for that stream before release (`sawResetBeforeRelease`),
    crossing payload is never delivered, and a follow-up request reuses the connection.

  ### RBB2 — Exact-bound retaining success
  * Body exactly `L` with trailers: `next?` yields exact head/data/trailers/end/none, `await`
    returns exact assembled body/metadata/trailers and repeats cached, no client reset,
    connection reuse; the same on the `Client` route.

  ### RBB3 — Padding/empty DATA and bounded application octets
  * Zero-length and padding-only DATA queue no event and count nothing; padded application DATA
    totalling exactly `L` application octets succeeds with exact body/trailers and no reset.
  * A padded DATA frame whose application payload crosses `L` returns `.refusal (.bodyTooLarge
    L)` (application limit, not wire size), first `next?` refusal, one CANCEL reset before
    release, sticky, connection reusable.

  ### RBB4 — Coalescing with bound
  * Retaining `.streaming` with `coalesceChunkSize := some n` merges consecutive queued DATA up
    to `n` in exact order, counts the merged application payload once, and succeeds at/below
    `L`; crossing clears queued events, refuses first with `.bodyTooLarge L`, never returns a
    merged crossing payload, resets once before release, stays sticky; non-retaining
    coalescing at the same bound still delivers exact merged pieces with an empty-body await.

  ### RBB5 — Retaining 1,024-frame budget control
  * `Http.H2.maxFramesPerStreamResponse == 1024`; a retaining response within `maxBodyBytes :=
    some 16777216` with 1024 x 16384-byte DATA + trailing HEADERS yields typed
    `h2ResponseFrameBudgetExceeded 1024` (not `bodyTooLarge`), sticky, no client reset, the
    over-budget connection closes and a replacement connection succeeds; a smaller exact-bound
    retaining response succeeds.

  ### RBB6 — Non-retaining control
  * `retainBody := false` crossing `maxBodyBytes` still yields sticky `.refusal (.bodyTooLarge
    L)`, one stream-scoped CANCEL reset, connection/sibling continuation, and an empty-body
    cached `await` with preserved metadata/trailers after normal completion.

  ### RBB7 — Reset/GOAWAY/cancel, deadline and sibling continuation
  * Crossing retaining stream resets only itself while a concurrent sibling completes on the
    same connection and a follow-up request reuses it; caller `cancel` after arrival and before
    completion still reports sticky `.bodyTooLarge L` with only the arrival reset.
  * Controls: caller cancel/deadline before crossing yield `.stream .cancelled`/`.stream
    `.deadline` with one CANCEL reset; peer `RST_STREAM` code 7 yields the typed reset failure;
    GOAWAY fails streams above last-stream-id with `.goAwayUnprocessed` while the below stream
    drains; abrupt connection loss yields `.connectionLost`; siblings complete throughout.

  ### RBB8 — H1 unaffected
  * Compact loopback HTTP/1.1 peer: retaining and non-retaining `.streaming` responses deliver
    exact ordered events, assembled/cached `await` and carrier reuse; over-bound retaining and
    non-retaining streams still return typed `.refusal (.bodyTooLarge L)` and close the carrier.

  Run from `packages/transport-leanin`:
    lake build transport-leanin-client-h2-retaining-body-bound-contract &&
    lake exe transport-leanin-client-h2-retaining-body-bound-contract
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

namespace ClientH2RetainingBodyBoundContract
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

def responseFailures (label : String) (expectedStatus : Nat) (expectedVersion : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String)) (response : Response) : List String :=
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

def expectAwaitRetained (label : String) (expectedStatus expectedVersion : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String))
    (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      responseFailures label expectedStatus expectedVersion expectedHeaders
        expectedBody expectedTrailers response
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus}, got error {describeFailure failure}"]

def expectAwaitEmptyBody (label : String) (expectedStatus expectedVersion : Nat)
    (expectedHeaders : List (String × String)) (expectedTrailers : List (String × String))
    (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      (responseFailures label expectedStatus expectedVersion expectedHeaders
        ByteArray.empty expectedTrailers response)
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
    ++ expectAwaitEmptyBody s!"{label} repeated" expectedStatus expectedVersion
      expectedHeaders expectedTrailers second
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

def frameWireSize (app : ByteArray) (pad? : Option Nat) : Nat :=
  match pad? with
  | some pad => 1 + app.size + pad
  | none => app.size

def framesWireTotal (frames : Array (ByteArray × Option Nat)) : Nat :=
  frames.foldl (fun acc item => acc + frameWireSize item.1 item.2) 0

/-! ## Check-owned in-process loopback h2c peer -/

structure H2FrameRecord where
  connId : Nat
  direction : String
  kind : String
  streamId : UInt32
  endStream : Bool := false
  ack : Bool := false
  padded : Bool := false
  payload : ByteArray := ByteArray.empty
  wirePayloadSize : Nat := 0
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
    padded :=
      (frame.frameType == .data || frame.frameType == .headers)
        && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.padded
    payload := appPayload
    wirePayloadSize := frame.payload.size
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

/-! ### Connection-credit barrier (sum of stream-0 WINDOW_UPDATE increments) -/

structure ConnCreditState where
  sum : Nat := 0
  resolved : Bool := false

structure ConnCreditWaiter where
  target : Nat
  state : Std.Mutex ConnCreditState
  signal : Signal

def ConnCreditWaiter.new (target : Nat) : IO ConnCreditWaiter := do
  pure { target := target
         state := ← Std.Mutex.new ({} : ConnCreditState)
         signal := ← Signal.new }

def ConnCreditWaiter.onClientFrame (waiter : ConnCreditWaiter) (push : Push)
    (record : H2FrameRecord) : LeanIn.Task.EAsync IO.Error Unit := do
  if record.direction == "client" && record.kind == "WINDOW_UPDATE"
      && record.streamId == 0 then do
    let fire ← ioAsync (waiter.state.atomically do
      let st ← get
      if st.resolved then pure false
      else
        let next := st.sum + (record.increment?.getD 0)
        if next >= waiter.target then
          set { st with sum := next, resolved := true }
          pure true
        else
          set { st with sum := next }
          pure false)
    if fire then
      ioAsync (Signal.resolve waiter.signal push)
  pure ()

def ConnCreditWaiter.await (waiter : ConnCreditWaiter) : LeanIn.Task.Async Unit :=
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

def clientConnUpdateSum (frames : Array H2FrameRecord) : Nat :=
  (clientConnWindowUpdates frames).foldl (fun acc frame =>
    acc + (frame.increment?.getD 0)) 0

def clientFrames (frames : Array H2FrameRecord) : List H2FrameRecord :=
  frames.toList.filter fun frame => frame.direction == "client"

def serverFramesFor (frames : Array H2FrameRecord) (streamId : UInt32) :
    List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "server" && frame.streamId == streamId

def serverDataOctetsFor (frames : Array H2FrameRecord) (streamId : UInt32) : Nat :=
  (frames.toList.filter fun frame =>
    frame.direction == "server" && frame.kind == "DATA"
      && frame.streamId == streamId).foldl (fun acc frame => acc + frame.payloadSize) 0

def requestForPath? (requests : Array H2RequestRecord) (path : String) :
    Option H2RequestRecord :=
  requests.find? fun request => request.path == path

def requestPaths (requests : Array H2RequestRecord) : List String :=
  requests.toList.map fun request => request.path

def requestConnIds (requests : Array H2RequestRecord) : List Nat :=
  requests.toList.map fun request => request.connId

def checkNoClientRsts (label : String) (frames : Array H2FrameRecord) : List String :=
  let rsts := clientRsts frames
  if rsts.isEmpty then []
  else [s!"{label}: expected no client RST_STREAM, got {reprStr (rsts.map fun f => (f.streamId, f.errorCode?))}"]

def checkNoRequestBodies (label : String) (frames : Array H2FrameRecord) : List String :=
  let dataFrames := (clientFrames frames).filter fun frame => frame.kind == "DATA"
  if dataFrames.isEmpty then []
  else [s!"{label}: expected no client DATA frames (bodyless request), got {dataFrames.length}"]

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

def expectStandaloneClose (label : String)
    (outcome : Except Error (Option Error)) : List String :=
  match outcome with
  | .ok none => []
  | .ok (some err) => [s!"{label}: expected .ok none, got .ok (some {reprStr err})"]
  | .error err => [s!"{label}: expected .ok none, got .error {reprStr err}"]

def h2CloseEventsOk (events : Array String) (oldConn newConn : Nat) : Bool :=
  let closeTag := s!"close {oldConn}"
  let acceptTag := s!"accept {newConn}"
  let list := events.toList
  match list.findIdx? (fun entry => entry == closeTag),
      list.findIdx? (fun entry => entry == acceptTag) with
  | some closeIdx, some acceptIdx => closeIdx < acceptIdx
  | _, _ => false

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

/-! ### Shared scripted response helpers -/

def sendShortH2 (ctx : H2ConnCtx) (id : UInt32) (tag body : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← ctx.sendHeaders id #[("x-stream-id", tag)] false "200"
  let _ ← ctx.sendDataCredit id body.toUTF8 true
  pure ()

def sendTraileredH2 (ctx : H2ConnCtx) (id : UInt32)
    (headers : List (String × String)) (chunks : Array ByteArray)
    (trailers : List (String × String)) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← ctx.sendHeaders id headers.toArray false "200"
  let mut kept := true
  for chunk in chunks do
    if kept then do
      let ok ← ctx.sendDataCredit id chunk
      if !ok then kept := false
  if kept then
    let _ ← ctx.sendTrailers id trailers.toArray
    pure ()

def respondCrossingHold (ctx : H2ConnCtx) (id : UInt32)
    (headers : List (String × String))
    (frames : Array (ByteArray × Option Nat))
    (trailers : List (String × String))
    (framesSent : Signal) (releaseGate : Gate)
    (sawReset : Std.Mutex Bool)
    (peerDone : Signal) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← ctx.sendHeaders id headers.toArray false "200"
  let mut kept := true
  for item in frames do
    if kept then do
      let ok ← match item.2 with
        | some pad => ctx.sendDataPadded id item.1 pad
        | none => ctx.sendDataCredit id item.1
      if !ok then kept := false
  ioAsync (Signal.resolve framesSent ctx.peerPush)
  let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await releaseGate)
  if kept then do
    ioAsync do
      let recorded ← ctx.shared.frames.atomically do pure (← get)
      let saw := recorded.any fun frame =>
        frame.direction == "client" && frame.kind == "RST_STREAM"
          && frame.streamId == id && frame.errorCode? == some 8
      sawReset.atomically do set saw
    let _ ← ctx.sendTrailers id trailers.toArray
    ioAsync (Signal.resolve peerDone ctx.peerPush)
  else do
    ioAsync (sawReset.atomically do set false)
    ioAsync (Signal.resolve peerDone ctx.peerPush)

def consumeShortRetaining (label : String) (tag body : String)
    (handle : StreamHandle) : LeanIn.Task.Async (List String) := do
  let headers := [("x-stream-id", tag)]
  let headOut ← StreamHandle.next? handle
  let dataOut ← StreamHandle.next? handle
  let endOut ← StreamHandle.next? handle
  let noneOut ← StreamHandle.next? handle
  let awaitOut ← StreamHandle.await handle
  pure (expectHeadEvent s!"{label} head" headOut 200 2 headers
    ++ expectDataEvent s!"{label} data" dataOut body.toUTF8
    ++ expectEndEvent s!"{label} end" endOut
    ++ expectNextNone s!"{label} after end" noneOut
    ++ expectAwaitRetained s!"{label} await" 200 2 headers body.toUTF8 [] awaitOut)

def consumeShortNonRetaining (label : String) (tag body : String)
    (handle : StreamHandle) : LeanIn.Task.Async (List String) := do
  let headers := [("x-stream-id", tag)]
  let headOut ← StreamHandle.next? handle
  let dataOut ← StreamHandle.next? handle
  let endOut ← StreamHandle.next? handle
  let noneOut ← StreamHandle.next? handle
  let awaitOne ← StreamHandle.await handle
  let awaitTwo ← StreamHandle.await handle
  pure (expectHeadEvent s!"{label} head" headOut 200 2 headers
    ++ expectDataEvent s!"{label} data" dataOut body.toUTF8
    ++ expectEndEvent s!"{label} end" endOut
    ++ expectNextNone s!"{label} after end" noneOut
    ++ expectAwaitCached s!"{label} await" 200 2 headers [] awaitOne awaitTwo)

/-- The crossing protocol: wait for the peer's DATA frames and the connection-credit barrier,
then one `next?` (and pre-release `await` only when refused, so the base never blocks), release
the peer gate and join its completion, then assert sticky refusal on repeated calls. -/
def crossingRefusalChecks (label : String) (handle : StreamHandle) (limit : Nat)
    (waiter : ConnCreditWaiter) (framesSent : Signal) (peer : H2Peer)
    (releaseGate : Gate) (peerDone : Signal)
    (cancelBeforeRelease : Bool := false) : LeanIn.Task.Async (List String) := do
  Signal.await framesSent
  waiter.await
  let first ← StreamHandle.next? handle
  let preFailures :=
    expectStreamFailure s!"{label} first next?"
      (isBodyTooLargeRefusal limit) s!".refusal (.bodyTooLarge {limit})" first
  let refused := match first with
    | .error (.refusal (.bodyTooLarge n)) => n == limit
    | _ => false
  let extra ← if refused then do
      let preAwait ← StreamHandle.await handle
      let mut fs := expectStreamFailure s!"{label} pre-release await"
        (isBodyTooLargeRefusal limit) s!".refusal (.bodyTooLarge {limit})" preAwait
      if cancelBeforeRelease then do
        let _ ← StreamHandle.cancel handle
        pure ()
      pure fs
    else pure ([] : List String)
  LeanIn.Task.Async.ofIO (peer.release releaseGate)
  Signal.await peerDone
  let againNext ← StreamHandle.next? handle
  let againAwait ← StreamHandle.await handle
  pure (preFailures ++ extra
    ++ expectStreamFailure s!"{label} sticky next?"
         (isBodyTooLargeRefusal limit) s!".refusal (.bodyTooLarge {limit})" againNext
    ++ expectStreamFailure s!"{label} sticky await"
         (isBodyTooLargeRefusal limit) s!".refusal (.bodyTooLarge {limit})" againAwait)

/-! ## RBB1 — Incremental crossing refusal before completion -/

def rbb1Limit : Nat := 16384
def rbb1Seed : Nat := 11
def rbb1Chunks : Array ByteArray := makeChunks 3 8192 rbb1Seed
def rbb1Headers : List (String × String) :=
  [("content-type", "application/octet-stream"), ("x-stream-id", "rbb1-cross")]
def rbb1Trailers : List (String × String) := [("x-tail", "rbb1")]
def rbb1Frames : Array (ByteArray × Option Nat) :=
  rbb1Chunks.map fun chunk => (chunk, none)

def runRBB1 : IO Bool := do
  let label := "RBB1"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let framesSent ← Signal.new
      let releaseGate ← Gate.new
      let peerDone ← Signal.new
      let sawReset ← Std.Mutex.new (false : Bool)
      let waiter ← ConnCreditWaiter.new (framesWireTotal rbb1Frames)
      let behavior : H2Behavior := {
        recordPayloads := true
        onStream := fun ctx id req => do
          match req.path with
          | "/rbb1-cross" =>
              respondCrossingHold ctx id rbb1Headers rbb1Frames rbb1Trailers
                framesSent releaseGate sawReset peerDone
          | "/rbb1-follow" => sendShortH2 ctx id "rbb1-follow" "ok"
          | _ => pure ()
        onClientFrame := some fun _ctx _frame record =>
          waiter.onClientFrame clientPush record }
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              let _ ← noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/rbb1-cross") .streaming
                  (options := { maxBodyBytes := some rbb1Limit }) with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} openStream /rbb1-cross failed: {describeFailure failure}"]
              | .ok handle => do
                  let rowFailures ← crossingRefusalChecks s!"{label}" handle rbb1Limit
                    waiter framesSent peer releaseGate peerDone
                  let _ ← noteFailures failRef rowFailures
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/rbb1-follow") .streaming (options := {}) with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} openStream /rbb1-follow failed: {describeFailure failure}"]
              | .ok followHandle => do
                  let followFailures ← consumeShortRetaining s!"{label} follow"
                    "rbb1-follow" "ok" followHandle
                  let _ ← noteFailures failRef followFailures
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneClose s!"{label} Standalone.close" closeOut)
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let saw <- sawReset.atomically do pure (← get)
        let crossId? := (requestForPath? requests "/rbb1-cross").map fun r => r.streamId
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if requestPaths requests == ["/rbb1-cross", "/rbb1-follow"] then []
              else [s!"{label}: expected requests [/rbb1-cross, /rbb1-follow], got {reprStr (requestPaths requests)}"])
          ++ (if requestConnIds requests == [0, 0] then []
              else [s!"{label}: expected both requests on connection 0, got {reprStr (requestConnIds requests)}"])
          ++ (match crossId? with
              | some id => checkSingleRstFor s!"{label} RST" frames id 8
              | none => [s!"{label}: peer recorded no /rbb1-cross request"])
          ++ (if saw then []
              else [s!"{label}: expected sawResetBeforeRelease true, got false"])
          ++ checkNoRequestBodies label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## RBB2 — Exact-bound retaining success -/

def rbb2Limit : Nat := 8192
def rbb2Seed : Nat := 21
def rbb2Chunks : Array ByteArray := makeChunks 2 4096 rbb2Seed
def rbb2Body : ByteArray := expectedPatternBody 2 4096 rbb2Seed
def rbb2Headers : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-length", "8192"), ("x-stream-id", "rbb2-exact")]
def rbb2ClientHeaders : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-length", "8192"), ("x-stream-id", "rbb2-client-exact")]
def rbb2Trailers : List (String × String) := [("x-tail", "rbb2")]
def rbb2ClientTrailers : List (String × String) := [("x-tail", "rbb2-client")]

def consumeRBB2Response (label : String) (headers trailers : List (String × String))
    (handle : StreamHandle) : LeanIn.Task.Async (List String) := do
  let headOut ← StreamHandle.next? handle
  let d0 ← StreamHandle.next? handle
  let d1 ← StreamHandle.next? handle
  let trailsOut ← StreamHandle.next? handle
  let endOut ← StreamHandle.next? handle
  let noneOut ← StreamHandle.next? handle
  let awaitOne ← StreamHandle.await handle
  let awaitTwo ← StreamHandle.await handle
  pure (expectHeadEvent s!"{label} head" headOut 200 2 headers
    ++ expectDataSlice s!"{label} data 0" d0 rbb2Body 0 4096
    ++ expectDataSlice s!"{label} data 1" d1 rbb2Body 4096 4096
    ++ expectTrailersEvent s!"{label} trailers" trailsOut trailers
    ++ expectEndEvent s!"{label} end" endOut
    ++ expectNextNone s!"{label} after end" noneOut
    ++ expectAwaitRetained s!"{label} await" 200 2 headers rbb2Body trailers awaitOne
    ++ expectAwaitRetained s!"{label} repeated await" 200 2 headers rbb2Body trailers awaitTwo
    ++ (match awaitOne, awaitTwo with
        | .ok a, .ok b =>
            if responsesEqual a b then []
            else [s!"{label}: repeated await returned a different response"]
        | _, _ => []))

def runRBB2Phase (label : String) (viaClient : Bool)
    (path followPath : String) : IO (List String) := do
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let headers := if viaClient then rbb2ClientHeaders else rbb2Headers
    let trailers := if viaClient then rbb2ClientTrailers else rbb2Trailers
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | p =>
            if p == path then
              sendTraileredH2 ctx id headers rbb2Chunks trailers
            else if p == followPath then
              sendShortH2 ctx id "rbb2-follow" "ok"
            else pure () }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let opened ← IO.mkRef false
      let driver : LeanIn.Task.Async Unit := do
        if viaClient then do
          match ← LeanIn.Task.Async.ofIO
              (TransportLeanin.Client.Client.new e (makeClientConfig (.http2)) controls) with
          | .error err =>
              noteFailures failRef [s!"{label} Client.new failed: {reprStr err}"]
          | .ok client => do
              match ← TransportLeanin.Client.Client.openStream client
                  (getRequest port path) .streaming
                  (options := { maxBodyBytes := some rbb2Limit }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let rowFailures ← consumeRBB2Response label headers trailers handle
                  let _ ← noteFailures failRef rowFailures
              match ← TransportLeanin.Client.Client.openStream client
                  (getRequest port followPath) .streaming (options := {}) with
              | .error failure =>
                  noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
              | .ok followHandle => do
                  let ff ← consumeShortRetaining s!"{label} follow"
                    "rbb2-follow" "ok" followHandle
                  let _ ← noteFailures failRef ff
              let closeOut ← runUnpinnedIO clientPush
                (TransportLeanin.Client.Client.close client)
              let _ ← noteFailures failRef
                (match closeOut with
                 | none => []
                 | some err => [s!"{label} Client.close returned {reprStr err}"])
        else do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port path) .streaming
                  (options := { maxBodyBytes := some rbb2Limit }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  LeanIn.Task.Async.ofIO (opened.set true)
                  let rowFailures ← consumeRBB2Response label headers trailers handle
                  let _ ← noteFailures failRef rowFailures
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port followPath) .streaming (options := {}) with
              | .error failure =>
                  noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
              | .ok followHandle => do
                  let ff ← consumeShortRetaining s!"{label} follow"
                    "rbb2-follow" "ok" followHandle
                  let _ ← noteFailures failRef ff
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if requestPaths requests == [path, followPath] then []
              else [s!"{label}: expected requests {reprStr [path, followPath]}, got {reprStr (requestPaths requests)}"])
          ++ (if requestConnIds requests == [0, 0] then []
              else [s!"{label}: expected both requests on connection 0, got {reprStr (requestConnIds requests)}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB2 : IO Bool := do
  let f0 ← runRBB2Phase "RBB2 standalone" false "/rbb2-exact" "/rbb2-follow"
  let f1 ← runRBB2Phase "RBB2 client" true "/rbb2-client-exact" "/rbb2-client-follow"
  finishRow "RBB2" (f0 ++ f1)

/-! ## RBB3 — Padding/empty DATA and bounded application octets -/

def rbb3Limit : Nat := 8192
def rbb3Seed : Nat := 31
def rbb3Chunks : Array ByteArray := makeChunks 2 4096 rbb3Seed
def rbb3CrossChunk : ByteArray := patternBytes 2048 91
def rbb3Body : ByteArray := expectedPatternBody 2 4096 rbb3Seed
def rbb3ExactHeaders : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("content-length", "8192"), ("x-stream-id", "rbb3-pad-exact")]
def rbb3ExactTrailers : List (String × String) := [("x-tail", "rbb3-exact")]
def rbb3CrossHeaders : List (String × String) :=
  [("content-type", "application/octet-stream"), ("x-stream-id", "rbb3-pad-cross")]
def rbb3CrossTrailers : List (String × String) := [("x-tail", "rbb3-cross")]

def runRBB3Control : IO (List String) := do
  let label := "RBB3 control"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb3-pad-exact" => do
            let _ ← ctx.sendHeaders id rbb3ExactHeaders.toArray false "200"
            let _ ← ctx.sendDataCredit id ByteArray.empty
            let _ ← ctx.sendDataPadded id ByteArray.empty 7
            let _ ← ctx.sendDataPadded id (rbb3Chunks[0]?.getD ByteArray.empty) 7
            let _ ← ctx.sendDataCredit id ByteArray.empty
            let _ ← ctx.sendDataPadded id (rbb3Chunks[1]?.getD ByteArray.empty) 9
            let _ ← ctx.sendTrailers id rbb3ExactTrailers.toArray
            pure ()
        | "/rbb3-pad-follow" => sendShortH2 ctx id "rbb3-pad-follow" "ok"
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
                (getRequest port "/rbb3-pad-exact") .streaming
                (options := { maxBodyBytes := some rbb3Limit }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← StreamHandle.next? handle
                let d0 ← StreamHandle.next? handle
                let d1 ← StreamHandle.next? handle
                let trOut ← StreamHandle.next? handle
                let endOut ← StreamHandle.next? handle
                let noneOut ← StreamHandle.next? handle
                let awaitOne ← StreamHandle.await handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 rbb3ExactHeaders
                   ++ expectDataSlice s!"{label} data 0" d0 rbb3Body 0 4096
                   ++ expectDataSlice s!"{label} data 1" d1 rbb3Body 4096 4096
                   ++ expectTrailersEvent s!"{label} trailers" trOut rbb3ExactTrailers
                   ++ expectEndEvent s!"{label} end" endOut
                   ++ expectNextNone s!"{label} after end" noneOut
                   ++ expectAwaitRetained s!"{label} await" 200 2 rbb3ExactHeaders
                        rbb3Body rbb3ExactTrailers awaitOne)
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb3-pad-follow") .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
            | .ok followHandle => do
                let ff ← consumeShortRetaining s!"{label} follow"
                  "rbb3-pad-follow" "ok" followHandle
                let _ ← noteFailures failRef ff
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let streams := requests.toList.filter fun request => request.path == "/rbb3-pad-exact"
        let streamFailures :=
          match streams with
          | [request] =>
              let dataFrames := (serverFramesFor frames request.streamId).filter
                fun frame => frame.kind == "DATA"
              let appSizes := dataFrames.map fun frame => frame.payloadSize
              let paddedFlags := dataFrames.map fun frame => frame.padded
              (if appSizes == [0, 0, 4096, 0, 4096] then []
               else [s!"{label}: expected server DATA application sizes [0, 0, 4096, 0, 4096], got {reprStr appSizes}"])
              ++ (if paddedFlags == [false, true, true, false, true] then []
                  else [s!"{label}: expected padded flags [false, true, true, false, true], got {reprStr paddedFlags}"])
              ++ (if serverDataOctetsFor frames request.streamId == 8192 then []
                  else [s!"{label}: expected 8192 server DATA application octets, got {serverDataOctetsFor frames request.streamId}"])
          | _ => [s!"{label}: expected exactly one /rbb3-pad-exact request, got {streams.length}"]
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if requestPaths requests == ["/rbb3-pad-exact", "/rbb3-pad-follow"] then []
              else [s!"{label}: expected requests [/rbb3-pad-exact, /rbb3-pad-follow], got {reprStr (requestPaths requests)}"])
          ++ streamFailures
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def rbb3CrossFrames2 : Array (ByteArray × Option Nat) :=
  #[(ByteArray.empty, none), (ByteArray.empty, some 7),
    (rbb3Chunks[0]?.getD ByteArray.empty, some 7),
    (rbb3Chunks[1]?.getD ByteArray.empty, some 9),
    (rbb3CrossChunk, some 13)]

def runRBB3Cross : IO (List String) := do
  let label := "RBB3 crossing"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let framesSent ← Signal.new
    let releaseGate ← Gate.new
    let peerDone ← Signal.new
    let sawReset ← Std.Mutex.new (false : Bool)
    let frames := rbb3CrossFrames2
    let waiter ← ConnCreditWaiter.new (framesWireTotal frames)
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb3-pad-cross" =>
            respondCrossingHold ctx id rbb3CrossHeaders frames rbb3CrossTrailers
              framesSent releaseGate sawReset peerDone
        | "/rbb3-pad-cross-follow" => sendShortH2 ctx id "rbb3-cross-follow" "ok"
        | _ => pure ()
      onClientFrame := some fun _ctx _frame record =>
        waiter.onClientFrame clientPush record }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb3-pad-cross") .streaming
                (options := { maxBodyBytes := some rbb3Limit }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                let rowFailures ← crossingRefusalChecks s!"{label}" handle rbb3Limit
                  waiter framesSent peer releaseGate peerDone
                let _ ← noteFailures failRef rowFailures
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb3-pad-cross-follow") .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
            | .ok followHandle => do
                let ff ← consumeShortRetaining s!"{label} follow"
                  "rbb3-cross-follow" "ok" followHandle
                let _ ← noteFailures failRef ff
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let saw <- sawReset.atomically do pure (← get)
      let crossId? := (requestForPath? requests "/rbb3-pad-cross").map fun r => r.streamId
      pure (driverFailures
        ++ (if accepts == 1 then []
            else [s!"{label}: expected 1 accepted connection, got {accepts}"])
        ++ (match crossId? with
            | some id => checkSingleRstFor s!"{label} RST" frames id 8
            | none => [s!"{label}: peer recorded no /rbb3-pad-cross request"])
        ++ (if saw then []
            else [s!"{label}: expected sawResetBeforeRelease true, got false"])
        ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB3 : IO Bool := do
  let f0 ← runRBB3Control
  let f1 ← runRBB3Cross
  finishRow "RBB3" (f0 ++ f1)

/-! ## RBB4 — Coalescing with bound -/

def rbb4Limit : Nat := 16384
def rbb4Coalesce : Nat := 8192
def rbb4Seed : Nat := 43
def rbb4Chunks : Array ByteArray := makeChunks 4 4096 rbb4Seed
def rbb4Body : ByteArray := expectedPatternBody 4 4096 rbb4Seed
def rbb4CrossChunk : ByteArray := patternBytes 1024 97
def rbb4Headers (tag : String) : List (String × String) :=
  [("content-type", "application/octet-stream"), ("x-stream-id", tag)]
def rbb4Trailers : List (String × String) := [("x-tail", "rbb4")]

def runRBB4ControlPhase (label : String) (retainBody : Bool) : IO (List String) := do
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let framesSent ← Signal.new
    let frames := rbb4Chunks.map fun chunk => (chunk, none)
    let waiter ← ConnCreditWaiter.new (framesWireTotal frames)
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb4-coalesce-exact" => do
            let _ ← ctx.sendHeaders id (rbb4Headers "rbb4-exact").toArray false "200"
            let mut kept := true
            for chunk in rbb4Chunks do
              if kept then do
                let ok ← ctx.sendDataCredit id chunk
                if !ok then kept := false
            ioAsync (Signal.resolve framesSent ctx.peerPush)
            if kept then
              let _ ← ctx.sendTrailers id rbb4Trailers.toArray
              pure ()
            pure ()
        | "/rbb4-coalesce-follow" => sendShortH2 ctx id "rbb4-follow" "ok"
        | _ => pure ()
      onClientFrame := some fun _ctx _frame record =>
        waiter.onClientFrame clientPush record }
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
                (getRequest port "/rbb4-coalesce-exact") .streaming
                (options := { retainBody := retainBody, maxBodyBytes := some rbb4Limit,
                              coalesceChunkSize := some rbb4Coalesce }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← StreamHandle.next? handle
                Signal.await framesSent
                waiter.await
                let d0 ← StreamHandle.next? handle
                let d1 ← StreamHandle.next? handle
                let trOut ← StreamHandle.next? handle
                let endOut ← StreamHandle.next? handle
                let noneOut ← StreamHandle.next? handle
                let awaitOne ← StreamHandle.await handle
                let awaitTwo ← StreamHandle.await handle
                let headers := rbb4Headers "rbb4-exact"
                let awaitFailures ←
                  if retainBody then
                    pure (expectAwaitRetained s!"{label} await" 200 2 headers
                      rbb4Body rbb4Trailers awaitOne
                      ++ expectAwaitRetained s!"{label} repeated await" 200 2 headers
                      rbb4Body rbb4Trailers awaitTwo)
                  else
                    pure (expectAwaitCached s!"{label} await" 200 2 headers
                      rbb4Trailers awaitOne awaitTwo)
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers
                   ++ expectDataSlice s!"{label} merged data 0" d0 rbb4Body 0 8192
                   ++ expectDataSlice s!"{label} merged data 1" d1 rbb4Body 8192 8192
                   ++ expectTrailersEvent s!"{label} trailers" trOut rbb4Trailers
                   ++ expectEndEvent s!"{label} end" endOut
                   ++ expectNextNone s!"{label} after end" noneOut
                   ++ awaitFailures)
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb4-coalesce-follow") .streaming
                (options := { retainBody := retainBody }) with
            | .error failure =>
                noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
            | .ok followHandle => do
                let ff ← if retainBody then
                    consumeShortRetaining s!"{label} follow" "rbb4-follow" "ok" followHandle
                  else
                    consumeShortNonRetaining s!"{label} follow" "rbb4-follow" "ok" followHandle
                let _ ← noteFailures failRef ff
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if requestPaths requests == ["/rbb4-coalesce-exact", "/rbb4-coalesce-follow"] then []
              else [s!"{label}: expected requests [/rbb4-coalesce-exact, /rbb4-coalesce-follow], got {reprStr (requestPaths requests)}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB4CrossPhase : IO (List String) := do
  let label := "RBB4 crossing"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let framesSent ← Signal.new
    let releaseGate ← Gate.new
    let peerDone ← Signal.new
    let sawReset ← Std.Mutex.new (false : Bool)
    let chunks := rbb4Chunks.push rbb4CrossChunk
    let frames := chunks.map fun chunk => (chunk, none)
    let waiter ← ConnCreditWaiter.new (framesWireTotal frames)
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb4-cross" =>
            respondCrossingHold ctx id (rbb4Headers "rbb4-cross") frames rbb4Trailers
              framesSent releaseGate sawReset peerDone
        | "/rbb4-cross-follow" => sendShortH2 ctx id "rbb4-cross-follow" "ok"
        | _ => pure ()
      onClientFrame := some fun _ctx _frame record =>
        waiter.onClientFrame clientPush record }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb4-cross") .streaming
                (options := { maxBodyBytes := some rbb4Limit,
                              coalesceChunkSize := some rbb4Coalesce }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                let rowFailures ← crossingRefusalChecks s!"{label}" handle rbb4Limit
                  waiter framesSent peer releaseGate peerDone
                let _ ← noteFailures failRef rowFailures
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb4-cross-follow") .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
            | .ok followHandle => do
                let ff ← consumeShortRetaining s!"{label} follow"
                  "rbb4-cross-follow" "ok" followHandle
                let _ ← noteFailures failRef ff
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let saw <- sawReset.atomically do pure (← get)
      let crossId? := (requestForPath? requests "/rbb4-cross").map fun r => r.streamId
      pure (driverFailures
        ++ (if accepts == 1 then []
            else [s!"{label}: expected 1 accepted connection, got {accepts}"])
        ++ (match crossId? with
            | some id => checkSingleRstFor s!"{label} RST" frames id 8
            | none => [s!"{label}: peer recorded no /rbb4-cross request"])
        ++ (if saw then []
            else [s!"{label}: expected sawResetBeforeRelease true, got false"])
        ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB4 : IO Bool := do
  let f0 ← runRBB4ControlPhase "RBB4 retaining control" true
  let f1 ← runRBB4CrossPhase
  let f2 ← runRBB4ControlPhase "RBB4 non-retaining control" false
  finishRow "RBB4" (f0 ++ f1 ++ f2)

/-! ## RBB5 — Retaining 1,024-frame budget control -/

def expectedBudgetToString : String :=
  "HTTP/2 response frame budget exceeded: 1024 frames"

def expectedBudgetReprStr : String :=
  "TransportLeanin.Client.Error.h2ResponseFrameBudgetExceeded 1024"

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

def rbb5BudgetChunks : Array ByteArray :=
  makeChunks 1024 16384 131

def runRBB5SmallControl : IO (List String) := do
  let label := "RBB5 small control"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let chunks := makeChunks 4 1024 121
    let body := expectedPatternBody 4 1024 121
    let headers : List (String × String) :=
      [("content-type", "application/octet-stream"),
       ("content-length", "4096"), ("x-stream-id", "rbb5-small")]
    let trailers : List (String × String) := [("x-tail", "rbb5-small")]
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb5-small" => sendTraileredH2 ctx id headers chunks trailers
        | "/rbb5-small-follow" => sendShortH2 ctx id "rbb5-small-follow" "ok"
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
                (getRequest port "/rbb5-small") .streaming
                (options := { maxBodyBytes := some 4096 }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← StreamHandle.next? handle
                let mut dataFailures : List String := []
                for index in [:4] do
                  let out ← StreamHandle.next? handle
                  dataFailures := dataFailures
                    ++ expectDataSlice s!"{label} data {index}" out body
                         (index * 1024) 1024
                let trOut ← StreamHandle.next? handle
                let endOut ← StreamHandle.next? handle
                let noneOut ← StreamHandle.next? handle
                let awaitOne ← StreamHandle.await handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers
                   ++ dataFailures
                   ++ expectTrailersEvent s!"{label} trailers" trOut trailers
                   ++ expectEndEvent s!"{label} end" endOut
                   ++ expectNextNone s!"{label} after end" noneOut
                   ++ expectAwaitRetained s!"{label} await" 200 2 headers body trailers awaitOne)
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb5-small-follow") .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
            | .ok followHandle => do
                let ff ← consumeShortRetaining s!"{label} follow"
                  "rbb5-small-follow" "ok" followHandle
                let _ ← noteFailures failRef ff
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if requestPaths requests == ["/rbb5-small", "/rbb5-small-follow"] then []
              else [s!"{label}: expected requests [/rbb5-small, /rbb5-small-follow], got {reprStr (requestPaths requests)}"])
          ++ checkNoClientRsts label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB5Budget : IO (List String) := do
  let label := "RBB5 budget"
  let constantFailures :=
    if Http.H2.maxFramesPerStreamResponse == 1024 then []
    else [s!"{label}: expected Http.H2.maxFramesPerStreamResponse == 1024, got {Http.H2.maxFramesPerStreamResponse}"]
  let body ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let behavior : H2Behavior := {
        recordPayloads := false
        onStream := fun ctx id req => do
          match req.path with
          | "/rbb5-budget" => do
              ioAsync (ctx.shared.setExpectClose)
              let _ ← ctx.sendHeaders id
                #[("content-type", "application/octet-stream"),
                  ("content-length", "16777216"), ("x-stream-id", "rbb5-budget")]
                false "200"
              let mut kept := true
              for chunk in rbb5BudgetChunks do
                if kept then do
                  let ok ← ctx.sendDataCredit id chunk
                  if !ok then kept := false
              if kept then
                let _ ← ctx.sendTrailers id #[("x-tail", "rbb5-budget")]
                pure ()
          | "/rbb5-fresh" => sendShortH2 ctx id "rbb5-fresh" "fresh"
          | _ => pure () }
      withH2PeerFailures clientPush behavior label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err =>
              noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/rbb5-budget") .streaming
                  (options := { maxBodyBytes := some 16777216 }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let rowFailures ← drainUntilBudgetFailure label handle
                  let _ ← noteFailures failRef rowFailures
              let _ ← peer.awaitCloses 1
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/rbb5-fresh") .streaming (options := {}) with
              | .error failure =>
                  noteFailures failRef [s!"{label} fresh openStream failed: {describeFailure failure}"]
              | .ok freshHandle => do
                  let ff ← consumeShortRetaining s!"{label} fresh"
                    "rbb5-fresh" "fresh" freshHandle
                  let _ ← noteFailures failRef ff
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneClose s!"{label} Standalone.close" closeOut)
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        let events ← peer.eventsSnapshot
        pure (driverFailures
          ++ (if accepts == 2 then []
              else [s!"{label}: expected 2 accepted connections, got {accepts}"])
          ++ (if requestPaths requests == ["/rbb5-budget", "/rbb5-fresh"] then []
              else [s!"{label}: expected requests [/rbb5-budget, /rbb5-fresh], got {reprStr (requestPaths requests)}"])
          ++ (if requestConnIds requests == [0, 1] then []
              else [s!"{label}: expected connection ids [0, 1], got {reprStr (requestConnIds requests)}"])
          ++ (if h2CloseEventsOk events 0 1 then []
              else [s!"{label}: expected connection 0 close before replacement accept 1, events {reprStr events.toList}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  pure (constantFailures ++ body)

def runRBB5 : IO Bool := do
  let f0 ← runRBB5SmallControl
  let f1 ← runRBB5Budget
  finishRow "RBB5" (f0 ++ f1)

/-! ## RBB6 — Non-retaining control -/

def rbb6ExactLimit : Nat := 8192
def rbb6CrossLimit : Nat := 65536
def rbb6ExactChunks : Array ByteArray := makeChunks 2 4096 61
def rbb6CrossChunks : Array ByteArray := makeChunks 16 8192 67

def runRBB6ExactPhase : IO (List String) := do
  let label := "RBB6 exact"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let body := expectedPatternBody 2 4096 61
    let headers : List (String × String) :=
      [("content-type", "application/octet-stream"),
       ("content-length", "8192"), ("x-stream-id", "rbb6-exact")]
    let trailers : List (String × String) := [("x-tail", "rbb6-exact")]
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb6-exact" => sendTraileredH2 ctx id headers rbb6ExactChunks trailers
        | "/rbb6-exact-follow" => sendShortH2 ctx id "rbb6-follow" "ok"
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
                (getRequest port "/rbb6-exact") .streaming
                (options := { retainBody := false, maxBodyBytes := some rbb6ExactLimit }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← StreamHandle.next? handle
                let d0 ← StreamHandle.next? handle
                let d1 ← StreamHandle.next? handle
                let trOut ← StreamHandle.next? handle
                let endOut ← StreamHandle.next? handle
                let noneOut ← StreamHandle.next? handle
                let awaitOne ← StreamHandle.await handle
                let awaitTwo ← StreamHandle.await handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers
                   ++ expectDataSlice s!"{label} data 0" d0 body 0 4096
                   ++ expectDataSlice s!"{label} data 1" d1 body 4096 4096
                   ++ expectTrailersEvent s!"{label} trailers" trOut trailers
                   ++ expectEndEvent s!"{label} end" endOut
                   ++ expectNextNone s!"{label} after end" noneOut
                   ++ expectAwaitCached s!"{label} await" 200 2 headers trailers
                        awaitOne awaitTwo)
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb6-exact-follow") .streaming
                (options := { retainBody := false }) with
            | .error failure =>
                noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
            | .ok followHandle => do
                let ff ← consumeShortNonRetaining s!"{label} follow"
                  "rbb6-follow" "ok" followHandle
                let _ ← noteFailures failRef ff
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let frames ← peer.framesSnapshot
        let requests ← peer.requestsSnapshot
        let accepts ← peer.acceptsCount
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if requestPaths requests == ["/rbb6-exact", "/rbb6-exact-follow"] then []
              else [s!"{label}: expected requests [/rbb6-exact, /rbb6-exact-follow], got {reprStr (requestPaths requests)}"])
          ++ (if requestConnIds requests == [0, 0] then []
              else [s!"{label}: expected both requests on connection 0, got {reprStr (requestConnIds requests)}"])
          ++ checkNoClientRsts label frames
          ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB6CrossPhase : IO (List String) := do
  let label := "RBB6 crossing"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let rstTracker ← RstTracker.new
    let headers : List (String × String) :=
      [("content-type", "application/octet-stream"),
       ("content-length", "131072"), ("x-stream-id", "rbb6-cross")]
    let trailers : List (String × String) := [("x-tail", "rbb6-cross")]
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb6-cross" => sendTraileredH2 ctx id headers rbb6CrossChunks trailers
        | "/rbb6-cross-follow" => sendShortH2 ctx id "rbb6-cross-follow" "ok"
        | _ => pure ()
      onClientFrame := some fun _ctx _frame record => do
        if record.direction == "client" && record.kind == "RST_STREAM" then
          ioAsync (RstTracker.record rstTracker record.streamId clientPush)
        pure () }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb6-cross") .streaming
                (options := { retainBody := false, maxBodyBytes := some rbb6CrossLimit }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                let headOut ← StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers)
                let expectedBody := expectedPatternBody 16 8192 67
                let mut dataFailures : List String := []
                for index in [:8] do
                  let out ← StreamHandle.next? handle
                  dataFailures := dataFailures
                    ++ expectDataSlice s!"{label} data {index}" out expectedBody
                         (index * 8192) 8192
                let _ ← noteFailures failRef dataFailures
                let crossOne ← StreamHandle.next? handle
                let crossTwo ← StreamHandle.next? handle
                let awaitOne ← StreamHandle.await handle
                let _ ← noteFailures failRef
                  (expectStreamFailure s!"{label} crossing next?"
                      (isBodyTooLargeRefusal rbb6CrossLimit)
                      s!".refusal (.bodyTooLarge {rbb6CrossLimit})" crossOne
                   ++ expectStreamFailure s!"{label} sticky next?"
                      (isBodyTooLargeRefusal rbb6CrossLimit)
                      s!".refusal (.bodyTooLarge {rbb6CrossLimit})" crossTwo
                   ++ expectStreamFailure s!"{label} sticky await"
                      (isBodyTooLargeRefusal rbb6CrossLimit)
                      s!".refusal (.bodyTooLarge {rbb6CrossLimit})" awaitOne)
                let requests ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                match requestForPath? requests "/rbb6-cross" with
                | some request =>
                    let _ ← RstTracker.await rstTracker request.streamId
                    pure ()
                | none => noteFailures failRef [s!"{label}: peer recorded no /rbb6-cross request"]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb6-cross-follow") .streaming
                (options := { retainBody := false }) with
            | .error failure =>
                noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
            | .ok followHandle => do
                let ff ← consumeShortNonRetaining s!"{label} follow"
                  "rbb6-cross-follow" "ok" followHandle
                let _ ← noteFailures failRef ff
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let crossId? := (requestForPath? requests "/rbb6-cross").map fun r => r.streamId
      pure (driverFailures
        ++ (if accepts == 1 then []
            else [s!"{label}: expected 1 accepted connection, got {accepts}"])
        ++ (if requestPaths requests == ["/rbb6-cross", "/rbb6-cross-follow"] then []
            else [s!"{label}: expected requests [/rbb6-cross, /rbb6-cross-follow], got {reprStr (requestPaths requests)}"])
        ++ (match crossId? with
            | some id => checkSingleRstFor s!"{label} RST" frames id 8
            | none => [s!"{label}: peer recorded no /rbb6-cross request"])
        ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB6 : IO Bool := do
  let f0 ← runRBB6ExactPhase
  let f1 ← runRBB6CrossPhase
  finishRow "RBB6" (f0 ++ f1)

/-! ## RBB7 — Reset/GOAWAY/cancel, deadline and sibling continuation -/

def rbb7Limit : Nat := 8192
def rbb7CrossHeaders : List (String × String) :=
  [("content-type", "application/octet-stream"), ("x-stream-id", "rbb7-cross")]
def rbb7CrossFrames : Array (ByteArray × Option Nat) :=
  #[ (patternBytes 4096 71, none), (patternBytes 4096 73, none),
     (patternBytes 4096 79, none) ]
def rbb7CrossTrailers : List (String × String) := [("x-tail", "rbb7")]
def rbb7SiblingHeaders : List (String × String) := [("x-stream-id", "rbb7-sib")]

def runRBB7CrossPhase : IO (List String) := do
  let label := "RBB7 crossing"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let framesSent ← Signal.new
    let releaseGate ← Gate.new
    let peerDone ← Signal.new
    let sawReset ← Std.Mutex.new (false : Bool)
    let waiter ← ConnCreditWaiter.new (framesWireTotal rbb7CrossFrames)
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb7-cross" =>
            respondCrossingHold ctx id rbb7CrossHeaders rbb7CrossFrames
              rbb7CrossTrailers framesSent releaseGate sawReset peerDone
        | "/rbb7-sib" => do
            let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await releaseGate)
            let _ ← ctx.sendHeaders id rbb7SiblingHeaders.toArray false "200"
            let _ ← ctx.sendDataCredit id "sib-ok".toUTF8 true
            pure ()
        | "/rbb7-follow" => sendShortH2 ctx id "rbb7-follow" "ok"
        | _ => pure ()
      onClientFrame := some fun _ctx _frame record =>
        waiter.onClientFrame clientPush record }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            let openCross ← TransportLeanin.Client.Standalone.openStream standalone
              (getRequest port "/rbb7-cross") .streaming
              (options := { maxBodyBytes := some rbb7Limit })
            match openCross with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream cross failed: {describeFailure failure}"]
            | .ok crossHandle => do
                match ← TransportLeanin.Client.Standalone.openStream standalone
                    (getRequest port "/rbb7-sib") .streaming (options := {}) with
                | .error failure =>
                    noteFailures failRef [s!"{label} openStream sibling failed: {describeFailure failure}"]
                | .ok sibHandle => do
                    let rowFailures ← crossingRefusalChecks s!"{label}" crossHandle rbb7Limit
                      waiter framesSent peer releaseGate peerDone
                    let _ ← noteFailures failRef rowFailures
                    let sibFailures ← consumeShortRetaining s!"{label} sibling"
                      "rbb7-sib" "sib-ok" sibHandle
                    let _ ← noteFailures failRef sibFailures
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb7-follow") .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
            | .ok followHandle => do
                let ff ← consumeShortRetaining s!"{label} follow"
                  "rbb7-follow" "ok" followHandle
                let _ ← noteFailures failRef ff
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let saw <- sawReset.atomically do pure (← get)
      let crossId? := (requestForPath? requests "/rbb7-cross").map fun r => r.streamId
      let sibId? := (requestForPath? requests "/rbb7-sib").map fun r => r.streamId
      let resetFailures :=
        match crossId? with
        | some id => checkSingleRstFor s!"{label} RST" frames id 8
        | none => [s!"{label}: peer recorded no /rbb7-cross request"]
      pure (driverFailures
        ++ (if accepts == 1 then []
            else [s!"{label}: expected 1 accepted connection, got {accepts}"])
        ++ (if requestPaths requests == ["/rbb7-cross", "/rbb7-sib", "/rbb7-follow"] then []
            else [s!"{label}: expected requests [/rbb7-cross, /rbb7-sib, /rbb7-follow], got {reprStr (requestPaths requests)}"])
        ++ (if requestConnIds requests == [0, 0, 0] then []
            else [s!"{label}: expected all requests on connection 0, got {reprStr (requestConnIds requests)}"])
        ++ resetFailures
        ++ (match sibId? with
            | some id =>
                if (clientRsts frames).any (fun frame => frame.streamId == id) then
                  [s!"{label}: unexpected client RST_STREAM for sibling stream {id}"]
                else []
            | none => [s!"{label}: peer recorded no /rbb7-sib request"])
        ++ (if saw then []
            else [s!"{label}: expected sawResetBeforeRelease true, got false"])
        ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB7CancelOutranksPhase : IO (List String) := do
  let label := "RBB7 cancel-outranks"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let framesSent ← Signal.new
    let releaseGate ← Gate.new
    let peerDone ← Signal.new
    let sawReset ← Std.Mutex.new (false : Bool)
    let waiter ← ConnCreditWaiter.new (framesWireTotal rbb7CrossFrames)
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb7-cancel-cross" =>
            respondCrossingHold ctx id
              [("content-type", "application/octet-stream"),
               ("x-stream-id", "rbb7-cancel-cross")]
              rbb7CrossFrames rbb7CrossTrailers framesSent releaseGate sawReset peerDone
        | "/rbb7-cancel-follow" => sendShortH2 ctx id "rbb7-cancel-follow" "ok"
        | _ => pure ()
      onClientFrame := some fun _ctx _frame record =>
        waiter.onClientFrame clientPush record }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb7-cancel-cross") .streaming
                (options := { maxBodyBytes := some rbb7Limit }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                let rowFailures ← crossingRefusalChecks s!"{label}" handle rbb7Limit
                  waiter framesSent peer releaseGate peerDone (cancelBeforeRelease := true)
                let _ ← noteFailures failRef rowFailures
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb7-cancel-follow") .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} follow openStream failed: {describeFailure failure}"]
            | .ok followHandle => do
                let ff ← consumeShortRetaining s!"{label} follow"
                  "rbb7-cancel-follow" "ok" followHandle
                let _ ← noteFailures failRef ff
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let saw <- sawReset.atomically do pure (← get)
      let crossId? := (requestForPath? requests "/rbb7-cancel-cross").map fun r => r.streamId
      pure (driverFailures
        ++ (if accepts == 1 then []
            else [s!"{label}: expected 1 accepted connection, got {accepts}"])
        ++ (match crossId? with
            | some id => checkSingleRstFor s!"{label} RST" frames id 8
            | none => [s!"{label}: peer recorded no /rbb7-cancel-cross request"])
        ++ (if saw then []
            else [s!"{label}: expected sawResetBeforeRelease true, got false"])
        ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB7SignalControl (label : String) (path sibPath : String)
    (useDeadline : Bool) : IO (List String) := do
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let rstTracker ← RstTracker.new
    let tag := if useDeadline then "rbb7-deadline" else "rbb7-cancel"
    let headers : List (String × String) :=
      [("content-type", "application/octet-stream"), ("x-stream-id", tag)]
    let sibHeaders : List (String × String) :=
      [("x-stream-id", sibPath.drop 1 |>.toString)]
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | p =>
            if p == path then do
              let _ ← ctx.sendHeaders id headers.toArray false "200"
              let _ ← ctx.sendDataCredit id (tag ++ "-one").toUTF8
              ctx.awaitStreamReset id
              pure ()
            else if p == sibPath then do
              let _ ← ctx.sendHeaders id sibHeaders.toArray false "200"
              let _ ← ctx.sendDataCredit id "sib-ok".toUTF8 true
              pure ()
            else pure ()
      onClientFrame := some fun _ctx _frame record => do
        if record.direction == "client" && record.kind == "RST_STREAM" then
          ioAsync (RstTracker.record rstTracker record.streamId clientPush)
        pure () }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port path) .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                let headOut ← StreamHandle.next? handle
                let dataOut ← StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers
                   ++ expectDataEvent s!"{label} data" dataOut (tag ++ "-one").toUTF8)
                let signalOut ← if useDeadline then
                    StreamHandle.deadline handle
                  else StreamHandle.cancel handle
                let _ ← noteFailures failRef
                  (expectStreamOkUnit s!"{label} signal" signalOut)
                let next1 ← StreamHandle.next? handle
                let next2 ← StreamHandle.next? handle
                let await1 ← StreamHandle.await handle
                let predicate := if useDeadline then isDeadlineFailure else isCancelledFailure
                let expected := if useDeadline then ".stream .deadline" else ".stream .cancelled"
                let _ ← noteFailures failRef
                  (expectStreamFailure s!"{label} next?" predicate expected next1
                   ++ expectStreamFailure s!"{label} sticky next?" predicate expected next2
                   ++ expectStreamFailure s!"{label} await" predicate expected await1)
                let requests ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                match requestForPath? requests path with
                | some request =>
                    let _ ← RstTracker.await rstTracker request.streamId
                    pure ()
                | none => noteFailures failRef [s!"{label}: peer recorded no {path} request"]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port sibPath) .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} sibling openStream failed: {describeFailure failure}"]
            | .ok sibHandle => do
                let sibFailures ← consumeShortRetaining s!"{label} sibling"
                  (sibPath.drop 1 |>.toString) "sib-ok" sibHandle
                let _ ← noteFailures failRef sibFailures
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let signalId? := (requestForPath? requests path).map fun r => r.streamId
      let sibId? := (requestForPath? requests sibPath).map fun r => r.streamId
      pure (driverFailures
        ++ (if accepts == 1 then []
            else [s!"{label}: expected 1 accepted connection, got {accepts}"])
        ++ (match signalId? with
            | some id => checkSingleRstFor s!"{label} RST" frames id 8
            | none => [s!"{label}: peer recorded no {path} request"])
        ++ (match sibId? with
            | some id =>
                if (clientRsts frames).any (fun frame => frame.streamId == id) then
                  [s!"{label}: unexpected client RST_STREAM for sibling stream {id}"]
                else []
            | none => [s!"{label}: peer recorded no {sibPath} request"])
        ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB7PeerResetControl : IO (List String) := do
  let label := "RBB7 peer reset"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let resetGate ← Gate.new
    let resetSent ← Signal.new
    let headers : List (String × String) :=
      [("content-type", "application/octet-stream"), ("x-stream-id", "rbb7-reset")]
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb7-reset" => do
            let _ ← ctx.sendHeaders id headers.toArray false "200"
            let _ ← ctx.sendDataCredit id "reset-one".toUTF8
            let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await resetGate)
            let _ ← ctx.sendRstStream id 7
            ioAsync (Signal.resolve resetSent ctx.peerPush)
            pure ()
        | "/rbb7-reset-sib" => do
            let _ ← ctx.sendHeaders id #[("x-stream-id", "rbb7-reset-sib")] false "200"
            let _ ← ctx.sendDataCredit id "sib-ok".toUTF8 true
            pure ()
        | _ => pure () }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http2)
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb7-reset") .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                let headOut ← StreamHandle.next? handle
                let dataOut ← StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" headOut 200 2 headers
                   ++ expectDataEvent s!"{label} data" dataOut "reset-one".toUTF8)
                LeanIn.Task.Async.ofIO (peer.release resetGate)
                let next1 ← StreamHandle.next? handle
                let next2 ← StreamHandle.next? handle
                let await1 ← StreamHandle.await handle
                let _ ← noteFailures failRef
                  (expectStreamFailure s!"{label} next?" (isResetStream 7)
                      "typed peer RST_STREAM code 7 failure" next1
                   ++ expectStreamFailure s!"{label} sticky next?" (isResetStream 7)
                      "typed peer RST_STREAM code 7 failure" next2
                   ++ expectStreamFailure s!"{label} await" (isResetStream 7)
                      "typed peer RST_STREAM code 7 failure" await1)
                Signal.await resetSent
                let frames ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                let requests ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                match requestForPath? requests "/rbb7-reset" with
                | some request =>
                    let serverRsts := frames.toList.filter fun frame =>
                      frame.direction == "server" && frame.kind == "RST_STREAM"
                        && frame.streamId == request.streamId
                    let _ ← noteFailures failRef
                      (if serverRsts.length == 1
                          && serverRsts.all (fun frame => frame.errorCode? == some 7) then []
                       else [s!"{label}: expected one server RST_STREAM code 7 for stream {request.streamId}, got {reprStr (serverRsts.map fun frame => frame.errorCode?)}"])
                | none => noteFailures failRef [s!"{label}: peer recorded no /rbb7-reset request"]
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb7-reset-sib") .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} sibling openStream failed: {describeFailure failure}"]
            | .ok sibHandle => do
                let sibFailures ← consumeShortRetaining s!"{label} sibling"
                  "rbb7-reset-sib" "sib-ok" sibHandle
                let _ ← noteFailures failRef sibFailures
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let resetId? := (requestForPath? requests "/rbb7-reset").map fun r => r.streamId
      pure (driverFailures
        ++ (if accepts == 1 then []
            else [s!"{label}: expected 1 accepted connection, got {accepts}"])
        ++ (match resetId? with
            | some id =>
                if (clientRsts frames).any (fun frame => frame.streamId == id) then
                  [s!"{label}: unexpected client RST_STREAM for the peer-reset stream {id}"]
                else []
            | none => [s!"{label}: peer recorded no /rbb7-reset request"])
        ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB7GoAwayControl : IO (List String) := do
  let label := "RBB7 goaway"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let aboveSeen ← Gate.new
    let belowHeaders : List (String × String) :=
      [("content-type", "text/plain"), ("x-stream-id", "rbb7-below")]
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match ctx.connId, req.path with
        | 0, "/rbb7-below" => do
            let _ ← ctx.sendHeaders id belowHeaders.toArray false "200"
            let _ ← ctx.sendDataCredit id "part1".toUTF8
            ioAsync (Gate.resolve aboveSeen ctx.peerPush)
            let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await aboveSeen)
            let _ ← ctx.sendGoAway 1 11
            let _ ← ctx.sendDataCredit id "part2".toUTF8
            let _ ← ctx.sendTrailers id #[("x-tail", "below")]
            pure ()
        | 0, "/rbb7-above" => do
            ioAsync (Gate.resolve aboveSeen ctx.peerPush)
            let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await aboveSeen)
            pure ()
        | 1, "/rbb7-fresh" => sendShortH2 ctx id "rbb7-fresh" "fresh"
        | _, _ => pure () }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO
          (makeStandaloneConfig port .http2 (retryMaxAttempts := 1))
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            let openBelow ← TransportLeanin.Client.Standalone.openStream standalone
              (getRequest port "/rbb7-below") .streaming (options := {})
            let openAbove ← TransportLeanin.Client.Standalone.openStream standalone
              (getRequest port "/rbb7-above") .streaming
              (options := { maxBodyBytes := some 16777216 })
            match openBelow, openAbove with
            | .ok below, .ok above => do
                let head ← StreamHandle.next? below
                let d1 ← StreamHandle.next? below
                let d2 ← StreamHandle.next? below
                let trails ← StreamHandle.next? below
                let endOut ← StreamHandle.next? below
                let noneOut ← StreamHandle.next? below
                let awaitOut ← StreamHandle.await below
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} below head" head 200 2 belowHeaders
                   ++ expectDataEvent s!"{label} below part1" d1 "part1".toUTF8
                   ++ expectDataEvent s!"{label} below part2" d2 "part2".toUTF8
                   ++ expectTrailersEvent s!"{label} below trailers" trails [("x-tail", "below")]
                   ++ expectEndEvent s!"{label} below end" endOut
                   ++ expectNextNone s!"{label} below after end" noneOut
                   ++ expectAwaitRetained s!"{label} below await" 200 2 belowHeaders
                        "part1part2".toUTF8 [("x-tail", "below")] awaitOut)
                let aboveNext ← StreamHandle.next? above
                let aboveNext2 ← StreamHandle.next? above
                let aboveAwait ← StreamHandle.await above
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
                    (getRequest port "/rbb7-fresh") .streaming (options := {}) with
                | .error failure =>
                    noteFailures failRef [s!"{label} fresh openStream failed: {describeFailure failure}"]
                | .ok freshHandle => do
                    let ff ← consumeShortRetaining s!"{label} fresh"
                      "rbb7-fresh" "fresh" freshHandle
                    let _ ← noteFailures failRef ff
            | _, _ => noteFailures failRef [s!"{label}: opening below/above failed"]
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
            let _ ← peer.awaitCloses 2
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      let events ← peer.eventsSnapshot
      pure (driverFailures
        ++ (if accepts == 2 then []
            else [s!"{label}: expected 2 accepted connections, got {accepts}"])
        ++ (if requestPaths requests == ["/rbb7-below", "/rbb7-above", "/rbb7-fresh"] then []
            else [s!"{label}: expected requests [/rbb7-below, /rbb7-above, /rbb7-fresh], got {reprStr (requestPaths requests)}"])
        ++ (if requestConnIds requests == [0, 0, 1] then []
            else [s!"{label}: expected connection ids [0, 0, 1], got {reprStr (requestConnIds requests)}"])
        ++ (if h2CloseEventsOk events 0 1 then []
            else [s!"{label}: expected connection 0 close before replacement accept 1, events {reprStr events.toList}"])
        ++ checkNoClientRsts label frames
        ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB7LossControl : IO (List String) := do
  let label := "RBB7 loss"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let headers : List (String × String) :=
      [("content-type", "text/plain"), ("x-stream-id", "rbb7-loss")]
    let behavior : H2Behavior := {
      recordPayloads := true
      onStream := fun ctx id req => do
        match req.path with
        | "/rbb7-loss" => do
            let _ ← ctx.sendHeaders id headers.toArray false "200"
            let _ ← ctx.sendDataCredit id "part".toUTF8
            ioAsync (ctx.closeAbrupt)
            pure ()
        | _ => pure () }
    withH2PeerFailures clientPush behavior label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO
          (makeStandaloneConfig port .http2 (retryMaxAttempts := 1))
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb7-loss") .streaming (options := {}) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                let head ← StreamHandle.next? handle
                let dataOut ← StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectHeadEvent s!"{label} head" head 200 2 headers
                   ++ expectDataEvent s!"{label} data" dataOut "part".toUTF8)
                let next1 ← StreamHandle.next? handle
                let next2 ← StreamHandle.next? handle
                let await1 ← StreamHandle.await handle
                let _ ← noteFailures failRef
                  (expectStreamFailure s!"{label} next?" isConnectionLostStream
                      ".stream (.transport (.connectionLost detail))" next1
                   ++ expectStreamFailure s!"{label} sticky next?"
                      isConnectionLostStream
                      ".stream (.transport (.connectionLost detail))" next2
                   ++ expectStreamFailure s!"{label} await" isConnectionLostStream
                      ".stream (.transport (.connectionLost detail))" await1)
                let _ ← peer.awaitCloses 1
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let frames ← peer.framesSnapshot
      let requests ← peer.requestsSnapshot
      let accepts ← peer.acceptsCount
      pure (driverFailures
        ++ (if accepts == 1 then []
            else [s!"{label}: expected 1 accepted connection, got {accepts}"])
        ++ (if requestPaths requests == ["/rbb7-loss"] then []
            else [s!"{label}: expected requests [/rbb7-loss], got {reprStr (requestPaths requests)}"])
        ++ checkNoClientRsts label frames
        ++ checkNoRequestBodies label frames)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB7 : IO Bool := do
  let f0 ← runRBB7CrossPhase
  let f1 ← runRBB7CancelOutranksPhase
  let f2 ← runRBB7SignalControl "RBB7 cancel control" "/rbb7-cancel" "/rbb7-cancel-sib" false
  let f3 ← runRBB7SignalControl "RBB7 deadline control" "/rbb7-deadline" "/rbb7-deadline-sib" true
  let f4 ← runRBB7PeerResetControl
  let f5 ← runRBB7GoAwayControl
  let f6 ← runRBB7LossControl
  finishRow "RBB7" (f0 ++ f1 ++ f2 ++ f3 ++ f4 ++ f5 ++ f6)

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
  closeState : Std.Mutex CloseState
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
  let ready ← shared.closeState.atomically do
    let state ← get
    if state.closed.contains connId then
      pure ([] : List (Nat × LeanIn.Task.Join Unit))
    else
      let closed := state.closed.push connId
      let pairs := state.waiters.toList.partition
        (fun (target, _) => closed.size >= target)
      set { state with closed := closed, waiters := pairs.2.toArray }
      pure pairs.1
  for (_, cell) in ready do
    LeanIn.Task.Join.resolveFirst cell shared.clientPush ()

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
  let closeState ← Std.Mutex.new ({} : CloseState)
  let sentBytes ← Std.Mutex.new (0 : Nat)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option Push)
  let shared : H1PeerShared := {
    onRequest := onRequest
    clientPush := clientPush
    accepts := accepts
    requests := requests
    closeState := closeState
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
  peer.shared.closeState.atomically do pure (← get).closed

def H1Peer.wantCloses (peer : H1Peer) (count : Nat) :
    IO (Option (LeanIn.Task.Join Unit)) := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let needed ← peer.shared.closeState.atomically do
    let state ← get
    if state.closed.size >= count then pure false
    else do
      set { state with waiters := state.waiters.push (count, cell) }
      pure true
  if needed then pure (some cell) else pure none

def H1Peer.awaitCloses (peer : H1Peer) (count : Nat) : LeanIn.Task.Async Unit := do
  match ← LeanIn.Task.Async.ofIO (peer.wantCloses count) with
  | none => pure ()
  | some cell => awaitJoinCell cell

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

def h1SendChunkedResponse (ctx : H1ConnCtx) (tag : String)
    (chunks : List ByteArray) (trailers : List (String × String)) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let headers := h1ChunkedHeaders tag
  let ok ← ctx.sendBytesSafe (h1ResponseHead "200 OK" headers)
  if !ok then pure false else do
    let mut kept := true
    for chunk in chunks do
      if kept then do
        let ok2 ← ctx.sendBytesSafe (chunkedPieceBytes chunk)
        if !ok2 then kept := false
    if !kept then pure false
    else ctx.sendBytesSafe (chunkedTerminator trailers)

/-! ## RBB8 — H1 unaffected -/

def rbb8Limit : Nat := 4096
def rbb8Seed : Nat := 51
def rbb8NormalChunks : Array ByteArray := makeChunks 2 2048 rbb8Seed
def rbb8NormalBody : ByteArray := expectedPatternBody 2 2048 rbb8Seed
def rbb8OverChunks : Array ByteArray := makeChunks 3 2048 rbb8Seed
def rbb8Trailers : List (String × String) := [("x-tail", "rbb8")]

partial def h1ConsumeBody (label : String) (handle : StreamHandle)
    (expectedBody : ByteArray) (offset : Nat) (fuel : Nat) :
    LeanIn.Task.Async
      (List String × Nat × Option (Except PolicyFailure (Option Http.Session.StreamEvent))) := do
  if fuel == 0 then
    pure ([s!"{label}: data events did not end within the step limit"], offset, none)
  else do
    let out ← StreamHandle.next? handle
    match out with
    | .ok (some (.data bytes)) =>
        let pieceFailures :=
          if offset + bytes.size > expectedBody.size then
            [s!"{label}: data piece of {bytes.size} octets at offset {offset} exceeds expected body {expectedBody.size}"]
          else
            let expected := expectedBody.extract offset (offset + bytes.size)
            if bytesEqual expected bytes then []
            else [s!"{label}: data piece at offset {offset} differs from expected body"]
        let (restFailures, finalOffset, next?) ←
          h1ConsumeBody label handle expectedBody (offset + bytes.size) (fuel - 1)
        pure (pieceFailures ++ restFailures, finalOffset, next?)
    | other => pure ([], offset, some other)

partial def h1ConsumeUntilRefusal (label : String) (handle : StreamHandle)
    (expectedBody : ByteArray) (limit : Nat) (offset : Nat) (fuel : Nat) :
    LeanIn.Task.Async (List String × Nat) := do
  if fuel == 0 then
    pure ([s!"{label}: no typed refusal within the step limit"], offset)
  else do
    let out ← StreamHandle.next? handle
    match out with
    | .ok (some (.data bytes)) =>
        let pieceFailures :=
          if offset + bytes.size > limit then
            [s!"{label}: delivered a data piece past the bound at offset {offset} ({bytes.size} octets)"]
          else if offset + bytes.size > expectedBody.size then
            [s!"{label}: data piece at offset {offset} exceeds the scripted body"]
          else
            let expected := expectedBody.extract offset (offset + bytes.size)
            if bytesEqual expected bytes then []
            else [s!"{label}: data piece at offset {offset} differs from expected body"]
        let (restFailures, finalOffset) ←
          h1ConsumeUntilRefusal label handle expectedBody limit
            (offset + bytes.size) (fuel - 1)
        pure (pieceFailures ++ restFailures, finalOffset)
    | .error _ =>
        let refusalFailures :=
          expectStreamFailure s!"{label} refusal" (isBodyTooLargeRefusal limit)
            s!".refusal (.bodyTooLarge {limit})" out
        pure (refusalFailures
          ++ (if offset <= limit then []
              else [s!"{label}: delivered {offset} octets before refusal, above limit {limit}"]), offset)
    | .ok other =>
        pure ([s!"{label}: expected a typed refusal, got event {describeStreamEvent? other}"], offset)

partial def h1ConsumeExact (label : String) (headers trailers : List (String × String))
    (expectedBody : ByteArray) (retainBody : Bool)
    (handle : StreamHandle) : LeanIn.Task.Async (List String) := do
  let headOut ← StreamHandle.next? handle
  let headFailures := expectHeadEvent s!"{label} head" headOut 200 1 headers
  let (dataFailures, offset, next?) ←
    h1ConsumeBody label handle expectedBody 0 16
  let bodyFailures :=
    dataFailures
    ++ (if offset == expectedBody.size then []
        else [s!"{label}: expected {expectedBody.size} delivered octets, got {offset}"])
  match next? with
  | some (.ok (some (.trailers fields))) =>
      let trFailures :=
        if headersEqual trailers fields then []
        else [s!"{label}: expected trailers {reprStr trailers}, got {reprStr (headerPairs fields)}"]
      let endOut ← StreamHandle.next? handle
      let noneOut ← StreamHandle.next? handle
      let tailFailures :=
        trFailures
        ++ expectEndEvent s!"{label} end" endOut
        ++ expectNextNone s!"{label} after end" noneOut
      if retainBody then do
        let awaitOne ← StreamHandle.await handle
        let awaitTwo ← StreamHandle.await handle
        pure (headFailures ++ bodyFailures ++ tailFailures
          ++ expectAwaitRetained s!"{label} await" 200 1 headers expectedBody trailers awaitOne
          ++ (match awaitOne, awaitTwo with
              | .ok a, .ok b =>
                  if responsesEqual a b then []
                  else [s!"{label}: repeated await returned a different response"]
              | _, _ => []))
      else do
        let awaitOne ← StreamHandle.await handle
        let awaitTwo ← StreamHandle.await handle
        pure (headFailures ++ bodyFailures ++ tailFailures
          ++ expectAwaitCached s!"{label} await" 200 1 headers trailers awaitOne awaitTwo)
  | some other =>
      pure (headFailures ++ bodyFailures
        ++ [s!"{label}: expected trailers event, got {match other with | Except.ok o => describeStreamEvent? o | Except.error f => describeFailure f}"])
  | none =>
      pure (headFailures ++ bodyFailures
        ++ [s!"{label}: expected trailers event, got no event"])

def runRBB8NormalPhase : IO (List String) := do
  let label := "RBB8 normal"
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool :=
      fun ctx req => do
        match req.path with
        | "/rbb8-retain" =>
            h1SendChunkedResponse ctx "rbb8-retain" rbb8NormalChunks.toList rbb8Trailers
        | "/rbb8-nr" =>
            h1SendChunkedResponse ctx "rbb8-nr" rbb8NormalChunks.toList rbb8Trailers
        | _ => pure true
    withH1PeerFailures clientPush onRequest label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let opened ← IO.mkRef false
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb8-retain") .streaming
                (options := { maxBodyBytes := some rbb8Limit }) with
            | .error failure =>
                noteFailures failRef [s!"{label} retain openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let ff ← h1ConsumeExact s!"{label} retain"
                  (h1ChunkedHeaders "rbb8-retain") rbb8Trailers rbb8NormalBody
                  true handle
                let _ ← noteFailures failRef ff
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/rbb8-nr") .streaming
                (options := { retainBody := false, maxBodyBytes := some rbb8Limit }) with
            | .error failure =>
                noteFailures failRef [s!"{label} nr openStream failed: {describeFailure failure}"]
            | .ok handle => do
                let ff ← h1ConsumeExact s!"{label} nr"
                  (h1ChunkedHeaders "rbb8-nr") rbb8Trailers rbb8NormalBody
                  false handle
                let _ ← noteFailures failRef ff
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let accepts ← peer.acceptsCount
        let requests ← peer.requestsSnapshot
        let paths := requests.toList.map fun request => request.path
        let connIds := requests.toList.map fun request => request.connId
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if paths == ["/rbb8-retain", "/rbb8-nr"] then []
              else [s!"{label}: expected requests [/rbb8-retain, /rbb8-nr], got {reprStr paths}"])
          ++ (if connIds == [0, 0] then []
              else [s!"{label}: expected both requests on connection 0, got {reprStr connIds}"]))
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB8OverPhase (label : String) (retainBody : Bool) (path : String) :
    IO (List String) := do
  try
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let clientPush := LeanIn.Runtime.sharedPush e
    let tag := path.drop 1 |>.toString
    let headers := h1ChunkedHeaders tag
    let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool :=
      fun ctx req => do
        if req.path == path then
          h1SendChunkedResponse ctx tag rbb8OverChunks.toList rbb8Trailers
        else pure true
    withH1PeerFailures clientPush onRequest label fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let opened ← IO.mkRef false
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
        | .ok standalone => do
            match ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port path) .streaming
                (options := { retainBody := retainBody, maxBodyBytes := some rbb8Limit }) with
            | .error failure =>
                noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
            | .ok handle => do
                LeanIn.Task.Async.ofIO (opened.set true)
                let headOut ← StreamHandle.next? handle
                let headFailures :=
                  expectHeadEvent s!"{label} head" headOut 200 1 headers
                let (refusalFailures, _offset) ← h1ConsumeUntilRefusal label handle
                  (expectedPatternBody 3 2048 rbb8Seed) rbb8Limit 0 16
                let refusal2 ← StreamHandle.next? handle
                let awaitOut ← StreamHandle.await handle
                let _ ← noteFailures failRef
                  (headFailures ++ refusalFailures
                   ++ expectStreamFailure s!"{label} sticky refusal"
                        (isBodyTooLargeRefusal rbb8Limit)
                        s!".refusal (.bodyTooLarge {rbb8Limit})" refusal2
                   ++ expectStreamFailure s!"{label} await refusal"
                        (isBodyTooLargeRefusal rbb8Limit)
                        s!".refusal (.bodyTooLarge {rbb8Limit})" awaitOut)
            let closeOut ← TransportLeanin.Client.Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneClose s!"{label} Standalone.close" closeOut)
            peer.awaitCloses 1
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let wasOpened ← opened.get
      if !wasOpened then pure driverFailures
      else do
        let accepts ← peer.acceptsCount
        let requests ← peer.requestsSnapshot
        let closes ← peer.closesSnapshot
        let payloadFailures :=
          if closes.contains 0 then []
          else [s!"{label}: expected the over-bound carrier to close, closes {reprStr closes.toList}"]
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if requests.size == 1 && requests.all (fun request => request.path == path) then []
              else [s!"{label}: expected one request for {path}, got {requests.size}"])
          ++ payloadFailures)
  catch error => pure [s!"{label}: the scenario threw: {error}"]

def runRBB8 : IO Bool := do
  let f0 ← runRBB8NormalPhase
  let f1 ← runRBB8OverPhase "RBB8 over-bound retaining" true "/rbb8-over-retain"
  let f2 ← runRBB8OverPhase "RBB8 over-bound non-retaining" false "/rbb8-over-nr"
  finishRow "RBB8" (f0 ++ f1 ++ f2)

end ClientH2RetainingBodyBoundContract

def main : IO UInt32 := do
  let mut ok := true
  for run in [
      ClientH2RetainingBodyBoundContract.runRBB1,
      ClientH2RetainingBodyBoundContract.runRBB2,
      ClientH2RetainingBodyBoundContract.runRBB3,
      ClientH2RetainingBodyBoundContract.runRBB4,
      ClientH2RetainingBodyBoundContract.runRBB5,
      ClientH2RetainingBodyBoundContract.runRBB6,
      ClientH2RetainingBodyBoundContract.runRBB7,
      ClientH2RetainingBodyBoundContract.runRBB8] do
    let passed ← run
    if !passed then ok := false
  if ok then pure 0 else pure 1

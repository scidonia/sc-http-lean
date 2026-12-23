/-
  Loopback behavior contract for HTTP/2 response streaming through the public
  `TransportLeanin.Client` facade.

  Actor: a Lean caller driving public `TransportLeanin.Client.Standalone.openStream` and
  `TransportLeanin.Client.Client.openStream` with `kind := .streaming` (and pooled `Client`
  configured with `Config.pool := some pool`), reading `StreamHandle.next?`/`await`/`cancel`/
  `deadline` outcomes against a check-owned in-process loopback h2c peer on `127.0.0.1` at an
  ephemeral port.

  Boundary: public client facade entry points and owner-bound stream-handle operations,
  peer-accepted loopback connections, peer-recorded wire frames (SETTINGS, HEADERS, DATA,
  trailing HEADERS, RST_STREAM, GOAWAY, WINDOW_UPDATE) and accept/close records. No private
  `H2Connection` state, handle table field, event queue field, command mailbox or lane internals
  are named.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * CS1 H2 early-head/no-lookahead DATA/trailers/end/terminal response: the peer completes the
    h2c handshake and sends the final 200 HEADERS with exact scripted headers and no END_STREAM,
    then withholds DATA behind a release gate. The caller's first `next?` returns exactly
    `some (.head response)` matching the sent status, header name/value/order and version major 2
    while the peer has sent no DATA; releasing the gate per token delivers each exact
    `some (.data bytes)` in order before the next gate; trailing HEADERS fields deliver exactly
    one `some (.trailers fields)` in order, then one `some .end`, then `.ok none`; `await`
    returns the exact concatenated body and trailers. A same-run `.duplex` control yields only
    `.piece` data events with no `.head`/`.end` and a terminal `Response` whose default trailers
    are empty.
  * CS2 H2 cancel/deadline/reset/reuse and pooled facade: in-flight `.streaming` handles with
    queued head/DATA events are cancelled and separately deadline-signalled; the queued events
    drain and then `next?` and `await` return the typed `.cancelled`/`.deadline` mapping, the
    peer observes RST_STREAM with no late DATA or trailing HEADERS, no synthetic `.end` is
    delivered, and a sibling `.streaming` stream on the same accepted connection completes with
    its exact response and trailers. A pooled `Client` (`Config.pool := some pool`) sends two
    `.streaming` requests over one accepted H2 connection with exact per-stream head/body/trailers
    and closes the pooled connection on `Client.close`. An `.awaitOnly` stream on the same
    connection is checked as a same-run control; the repository's pinned HTTP/2 GOAWAY, drain,
    close, retry and subscription contracts are re-run as controls.

  Run from `packages/transport-leanin`:
    lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/ClientStreamingContract.lean
-/
import TransportLeanin
import TransportLeanin.Client
import Http.H2
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Session.Pool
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

namespace ClientStreamingContract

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
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def headerPairs (headers : Array Header) : List (String × String) :=
  headers.toList.map fun header => (header.name, header.value)

def headersEqual (expected : List (String × String))
    (actual : Array Header) : Bool :=
  headerPairs actual == expected

def bytesEqual (expected actual : ByteArray) : Bool :=
  expected.toList == actual.toList

def headerOf? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def optText {α : Type} (render : α → String) : Option α → String
  | some value => render value
  | none => "none"

def describeStreamEvent? : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.head response) =>
      s!"head(status={response.status.code}, version={response.version.major}, headers={reprStr (headerPairs response.headers)})"
  | some (.data bytes) => s!"data({describeBytes bytes})"
  | some (.trailers fields) => s!"trailers({reprStr (headerPairs fields)})"
  | some .end => "end"
  | some (.piece (.data bytes)) => s!"piece.data({describeBytes bytes})"
  | some (.piece (.trailers fields)) => s!"piece.trailers({reprStr (headerPairs fields)})"
  | some (.message bytes) => s!"message({describeBytes bytes})"

def describeStreamOutcome {α : Type} (render : α → String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α) :
    String :=
  match outcome with
  | .ok value => s!"ok {render value}"
  | .error failure => s!"error {reprStr failure}"

def describeResponse (response : Response) : String :=
  s!"status {response.status.code}, headers {reprStr (headerPairs response.headers)}, body {describeBytes response.body}, trailers {reprStr (headerPairs response.trailers)}"

def describeStreamFailure
    (failure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) : String :=
  reprStr failure

def isCancelledStreamFailure :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream .cancelled => true
  | _ => false

def isDeadlineStreamFailure :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream .deadline => true
  | _ => false

def expectStreamFailure {α : Type} (label : String)
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α) :
    List String :=
  match outcome with
  | .error failure =>
      if pred failure then []
      else [s!"{label}: expected {detail}, got error {describeStreamFailure failure}"]
  | .ok _ => [s!"{label}: expected {detail}, got ok"]

def expectStreamOkUnit (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :
    List String :=
  match outcome with
  | .ok () => []
  | .error failure => [s!"{label}: expected .ok (), got error {describeStreamFailure failure}"]

def responseMatches (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String)) (response : Response) : List String :=
  (if response.status.code != expectedStatus then
    [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
   else [])
  ++ (if !headersEqual expectedHeaders response.headers then
        [s!"{label}: expected response headers {reprStr expectedHeaders}, got {reprStr (headerPairs response.headers)}"]
      else [])
  ++ (if !bytesEqual expectedBody response.body then
        [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
      else [])
  ++ (if !headersEqual expectedTrailers response.trailers then
        [s!"{label}: expected trailers {reprStr expectedTrailers}, got {reprStr (headerPairs response.trailers)}"]
      else [])

def expectStreamOkResponse (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String) := [])
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response =>
      responseMatches label expectedStatus expectedHeaders expectedBody expectedTrailers response
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus}, got error {describeStreamFailure failure}"]

def expectHeadEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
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
  | .error failure => [s!"{label}: expected head event, got error {describeStreamFailure failure}"]

def expectDataEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expected : ByteArray) : List String :=
  match outcome with
  | .ok (some (.data bytes)) =>
      if bytesEqual expected bytes then []
      else [s!"{label}: expected data {describeBytes expected}, got {describeBytes bytes}"]
  | .ok event => [s!"{label}: expected data event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected data event, got error {describeStreamFailure failure}"]

def expectTrailersEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expected : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.trailers fields)) =>
      if headersEqual expected fields then []
      else [s!"{label}: expected trailers {reprStr expected}, got {reprStr (headerPairs fields)}"]
  | .ok event => [s!"{label}: expected trailers event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected trailers event, got error {describeStreamFailure failure}"]

def expectEndEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok (some .end) => []
  | .ok event => [s!"{label}: expected end event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected end event, got error {describeStreamFailure failure}"]

def expectNextNone (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok none => []
  | .ok event => [s!"{label}: expected .ok none, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected .ok none, got error {describeStreamFailure failure}"]

/-! ## Join cells, gates, readiness and fail accumulators -/

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

structure Signal where
  cell : LeanIn.Task.Join Unit

def Signal.new : IO Signal := do
  pure ⟨← LeanIn.Task.Join.new (α := Unit)⟩

def Signal.resolve (signal : Signal) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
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

def Gate.resolve (gate : Gate) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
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

structure H2PeerShared where
  clientPush : LeanIn.Task.Item → BaseIO Unit
  accepts : Std.Mutex Nat
  frames : Std.Mutex (List H2FrameRecord)
  closeState : Std.Mutex CloseState
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option (LeanIn.Task.Item → BaseIO Unit))

structure H2ConnCtx where
  connId : Nat
  conn : LeanIn.Runtime.Conn
  hooks : LeanIn.Runtime.Hooks
  shared : H2PeerShared
  buf : IO.Ref ByteArray

structure H2Behavior where
  settings : Array Http.H2.Codec.Settings.Setting := #[]
  onFrame :
    H2ConnCtx → Http.H2.Codec.Frame → H2FrameRecord →
      LeanIn.Task.EAsync IO.Error Bool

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

def h2HpackPath? (frame : Http.H2.Codec.Frame) : Option String :=
  match Http.H2.Codec.applicationPayload? frame with
  | .error _ => none
  | .ok block =>
      match Http.H2.Codec.Hpack.decodeHeaders
          (Http.H2.Codec.Bytes.Slice.ofByteArray block) 65536 with
      | .error _ => none
      | .ok (headers, _) =>
          match headers.find? (fun field => field.name == ":path".toUTF8) with
          | some field => String.fromUTF8? field.value
          | none => none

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
    errorCode? := errorCode? }

def H2ConnCtx.recordFrame (ctx : H2ConnCtx) (direction : String)
    (frame : Http.H2.Codec.Frame) : IO Unit := do
  ctx.shared.frames.atomically do
    set (h2FrameRecordOf ctx.connId direction frame :: (← get))

def H2ConnCtx.recordRaw (ctx : H2ConnCtx) (record : H2FrameRecord) : IO Unit := do
  ctx.shared.frames.atomically do
    set (record :: (← get))

def H2PeerShared.recordFailure (shared : H2PeerShared) (detail : String) : IO Unit := do
  shared.failure.atomically do
    let current ← get
    if current.isNone then
      set (some detail)

def H2PeerShared.nextConnId (shared : H2PeerShared) : IO Nat :=
  shared.accepts.atomically do
    let id ← get
    set (id + 1)
    pure id

def H2PeerShared.recordClose (shared : H2PeerShared) (connId : Nat) : IO Unit := do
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

def H2PeerShared.push (shared : H2PeerShared) :
    IO (LeanIn.Task.Item → BaseIO Unit) := do
  shared.pushRef.atomically do
    match ← get with
    | some push => pure push
    | none => pure (fun _ => pure ())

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
        ioAsync (do
          let buffer ← ctx.buf.get
          ctx.buf.set (buffer ++ bytes))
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

def H2ConnCtx.sendFrame (ctx : H2ConnCtx) (frame : Http.H2.Codec.Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
  | .error error => throw (IO.userError s!"h2 peer encode failed: {reprStr error}")
  | .ok bytes => do
      let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
      ioAsync (ctx.recordFrame "server" frame)

def H2ConnCtx.sendHeaders (ctx : H2ConnCtx) (streamId : UInt32)
    (extra : Array (String × String) := #[]) (endStream : Bool := false)
    (status : String := "200") :
    LeanIn.Task.EAsync IO.Error Unit := do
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
  ctx.sendFrame {
    frameType := .headers
    flags := flags
    streamId := streamId
    payload := block }

def H2ConnCtx.sendTrailers (ctx : H2ConnCtx) (streamId : UInt32)
    (fields : Array (String × String)) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let hpackFields := fields.map fun (name, value) =>
    ({ name := name.toUTF8, value := value.toUTF8 } : Http.H2.Codec.Hpack.HeaderField)
  let block := (Http.H2.Codec.Hpack.encodeHeaderList hpackFields
      Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
  ctx.sendFrame {
    frameType := .headers
    flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
      Http.H2.Codec.Flags.endStream
    streamId := streamId
    payload := block }

def H2ConnCtx.sendData (ctx : H2ConnCtx) (streamId : UInt32) (bytes : ByteArray)
    (endStream : Bool := false) : LeanIn.Task.EAsync IO.Error Unit :=
  ctx.sendFrame {
    frameType := .data
    flags := if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none
    streamId := streamId
    payload := bytes }

partial def h2FrameLoop (ctx : H2ConnCtx) (behavior : H2Behavior) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← h2ReadFrame? ctx with
  | none => ioAsync (ctx.shared.recordClose ctx.connId)
  | some frame => do
      ioAsync (ctx.recordFrame "client" frame)
      let record := h2FrameRecordOf ctx.connId "client" frame
      if frame.frameType == .settings
          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        let _ ← ctx.sendFrame Http.H2.Codec.Settings.ackFrame
        pure ()
      else if frame.frameType == .ping
          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        let _ ← ctx.sendFrame {
          frameType := .ping
          flags := Http.H2.Codec.Flags.ack
          streamId := 0
          payload := frame.payload }
        pure ()
      else
        pure ()
      let keepGoing ←
        try
          behavior.onFrame ctx frame record
        catch error => do
          ioAsync (ctx.shared.recordFailure
            s!"h2 peer connection {ctx.connId}: frame handler failed: {error}")
          pure false
      if keepGoing then
        h2FrameLoop ctx behavior
      else do
        ioAsync (do
          try LeanIn.Runtime.Io.close ctx.conn catch _ => pure ())
        ioAsync (ctx.shared.recordClose ctx.connId)

partial def h2ConnectionMain (shared : H2PeerShared) (behavior : H2Behavior)
    (connId : Nat) (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
    let ctx : H2ConnCtx := {
      connId := connId, conn := conn, hooks := hooks, shared := shared, buf := buf }
    let enough ← h2ReadAtLeast ctx 4
    if !enough then
      ioAsync (shared.recordClose connId)
    else do
      let buffer ← ioAsync (ctx.buf.get)
      if buffer.extract 0 4 == "PRI ".toUTF8 then do
        let prefaceOk ← h2ReadPreface ctx
        if !prefaceOk then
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
              ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
              ioAsync (shared.recordClose connId)
          | some settingsFrame =>
              ioAsync (ctx.recordFrame "client" settingsFrame)
              if settingsFrame.frameType != .settings
                  || Http.H2.Codec.Flags.has settingsFrame.flags Http.H2.Codec.Flags.ack then
                ioAsync (shared.recordFailure
                  s!"h2 peer connection {connId}: first client frame was not SETTINGS")
                ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                ioAsync (shared.recordClose connId)
              else do
                match Http.H2.Codec.Settings.frame behavior.settings with
                | .error error =>
                    ioAsync (shared.recordFailure
                      s!"h2 peer connection {connId}: invalid server settings: {reprStr error}")
                    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                    ioAsync (shared.recordClose connId)
                | .ok serverSettingsFrame => do
                    let _ ← ctx.sendFrame serverSettingsFrame
                    let _ ← ctx.sendFrame Http.H2.Codec.Settings.ackFrame
                    h2FrameLoop ctx behavior
      else
        ioAsync (shared.recordFailure
          s!"h2 peer connection {connId}: client did not send the h2c preface")
        ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
        ioAsync (shared.recordClose connId)
  catch error => do
    ioAsync (shared.recordFailure
      s!"h2 peer connection {connId} failed: {error}")
    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
    ioAsync (shared.recordClose connId)

partial def h2AcceptLoop (shared : H2PeerShared) (behavior : H2Behavior)
    (listener : LeanIn.Runtime.Listener) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ←
    try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn => do
      let connId ← ioAsync (shared.nextConnId)
      let _ ← LeanIn.Task.MonadAsync.spawn
        (h2ConnectionMain shared behavior connId conn hooks)
      h2AcceptLoop shared behavior listener hooks

def h2PeerProgram (shared : H2PeerShared) (behavior : H2Behavior)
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
    (h2AcceptLoop shared behavior listener hooks)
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
      shared.pushRef.atomically do
        set (some (LeanIn.Runtime.sharedPush peerExecutor))
      let outcome ← LeanIn.Runtime.runOn lp peerExecutor
        (h2PeerProgram shared behavior stopCell)
      match outcome with
      | .ok () => pure ()
      | .error error =>
          shared.recordFailure s!"h2 peer program failed: {error}"
  catch error => do
    ready.publish (.error (toString error))
    shared.recordFailure s!"h2 peer thread failed: {error}"

def startH2Peer (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (behavior : H2Behavior) : IO H2Peer := do
  let ready ← Ready.new
  let accepts ← Std.Mutex.new (0 : Nat)
  let frames ← Std.Mutex.new ([] : List H2FrameRecord)
  let closeState ← Std.Mutex.new ({} : CloseState)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit))
  let shared : H2PeerShared := {
    clientPush := clientPush
    accepts := accepts
    frames := frames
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
      pure { port := port, shared := shared, stopCell := stopCell, thread := thread, stopped := stopped }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the check-owned h2c peer failed to start: {detail}")

def H2Peer.acceptsCount (peer : H2Peer) : IO Nat :=
  peer.shared.accepts.atomically do pure (← get)

def H2Peer.framesSnapshot (peer : H2Peer) : IO (Array H2FrameRecord) :=
  peer.shared.frames.atomically do pure (← get).reverse.toArray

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
  IO.wait peer.thread

def withH2PeerFailures (clientPush : LeanIn.Task.Item → BaseIO Unit)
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

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def makeStandaloneConfig (port : Nat)
    (protocol : Http.Protocol.Preference := .negotiate)
    (maxBodyBytes : Nat := 4096) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError "the loopback URL has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := protocol
          maxBodyBytes := maxBodyBytes }
        maxConnections := 1
        pendingLimit := 64 }

def makeClientConfig
    (protocol : Http.Protocol.Preference := .negotiate)
    (maxBodyBytes : Nat := 4096)
    (pendingLimit : Nat := 64)
    (pool : Option TransportLeanin.Client.OriginPool := none) :
    TransportLeanin.Client.Config :=
  { connection := { protocol := protocol }
    maxBodyBytes := maxBodyBytes
    maxConnections := 1
    pendingLimit := pendingLimit
    pool := pool }

def getRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def runUnpinnedIO {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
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

/-! ## Row CS1 — H2 early head, gated DATA, trailers, end and terminal response -/

def cs1Behavior (gateFirst gateSecond : Gate) : H2Behavior := {
  onFrame := fun ctx frame record => do
    match record.kind, record.path? with
    | "HEADERS", some "/stream" => do
        let id := frame.streamId
        let _ ← ctx.sendHeaders id
          #[("content-type", "text/plain"), ("x-stream-id", "cs1")] false "200"
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateFirst)
        let _ ← ctx.sendData id "token-one".toUTF8 false
        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateSecond)
        let _ ← ctx.sendData id "token-two".toUTF8 false
        let _ ← ctx.sendTrailers id
          #[("x-checksum", "cs1-sum"), ("x-tail", "done")]
        pure true
    | "HEADERS", some "/duplex" => do
        let id := frame.streamId
        let _ ← ctx.sendHeaders id #[("x-kind", "duplex")] false "200"
        let _ ← ctx.sendData id "dup-one".toUTF8 false
        let _ ← ctx.sendData id "dup-two".toUTF8 true
        pure true
    | _, _ => pure true }

def runCS1 : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let gateFirst ← Gate.new
  let gateSecond ← Gate.new
  let failures ← withH2PeerFailures clientPush (cs1Behavior gateFirst gateSecond) "CS1"
    fun peer => do
      let port := peer.port
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port)
        match ← TransportLeanin.Client.Standalone.new e cfg controls with
        | .error err =>
            noteFailures failRef [s!"CS1 Standalone.new failed: {reprStr err}"]
        | .ok s => do
            let openOut ← TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/stream") .streaming
            match openOut with
            | .error failure =>
                noteFailures failRef
                  [s!"CS1 openStream .streaming failed: {describeStreamFailure failure}"]
            | .ok handle => do
                let idOut ← TransportLeanin.Client.StreamHandle.streamId? handle
                let id? :=
                  match idOut with
                  | .ok id? => id?
                  | .error _ => none
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let framesHead ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                let _ ← noteFailures failRef
                  (match id? with
                   | some id =>
                       let serverFrames := serverFramesFor framesHead id
                       (if serverFrames.map (fun frame => frame.kind) == ["HEADERS"] then []
                         else [s!"CS1 head: expected only the response HEADERS on the wire before DATA, got {reprStr (serverFrames.map (fun frame => frame.kind))}"])
                       ++ (if serverFrames.any (fun frame => frame.kind == "DATA") then
                            ["CS1 head: peer DATA was sent before the head was delivered"]
                          else [])
                   | none => ["CS1 head: streamId? returned no stream identifier"])
                let _ ← noteFailures failRef
                  (expectHeadEvent "CS1 head" headOut 200
                    [("content-type", "text/plain"), ("x-stream-id", "cs1")])
                LeanIn.Task.Async.ofIO (peer.release gateFirst)
                let dataOneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let _ ← noteFailures failRef
                  (expectDataEvent "CS1 data one" dataOneOut "token-one".toUTF8)
                let framesMid ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
                let _ ← noteFailures failRef
                  (match id? with
                   | some id =>
                       let dataFrames := (serverFramesFor framesMid id).filter
                         (fun frame => frame.kind == "DATA")
                       if dataFrames.length == 1 then []
                       else [s!"CS1 gate: expected exactly one DATA frame before releasing the second gate, got {dataFrames.length}"]
                   | none => [])
                LeanIn.Task.Async.ofIO (peer.release gateSecond)
                let dataTwoOut ← TransportLeanin.Client.StreamHandle.next? handle
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
                let _ ← noteFailures failRef
                  ((expectDataEvent "CS1 data two" dataTwoOut "token-two".toUTF8)
                   ++ (expectTrailersEvent "CS1 trailers" trailersOut
                        [("x-checksum", "cs1-sum"), ("x-tail", "done")])
                   ++ (expectEndEvent "CS1 end" endOut)
                   ++ (expectNextNone "CS1 after end" noneOut)
                   ++ (expectStreamOkResponse "CS1 await" 200
                        [("content-type", "text/plain"), ("x-stream-id", "cs1")]
                        "token-onetoken-two".toUTF8
                        [("x-checksum", "cs1-sum"), ("x-tail", "done")] awaitOut))
            let duplexOut ← TransportLeanin.Client.Standalone.openStream s
              (getRequest port "/duplex") .duplex
            match duplexOut with
            | .error failure =>
                noteFailures failRef
                  [s!"CS1 control openStream .duplex failed: {describeStreamFailure failure}"]
            | .ok duplex => do
                let n1 ← TransportLeanin.Client.StreamHandle.next? duplex
                let n2 ← TransportLeanin.Client.StreamHandle.next? duplex
                let n3 ← TransportLeanin.Client.StreamHandle.next? duplex
                let awaitControl ← TransportLeanin.Client.StreamHandle.await duplex
                let _ ← noteFailures failRef
                  ((match n1 with
                    | .ok (some (.piece (.data bytes))) =>
                        if bytesEqual "dup-one".toUTF8 bytes then []
                        else [s!"CS1 duplex control first piece: got {describeBytes bytes}"]
                    | .ok event => [s!"CS1 duplex control first piece: expected .piece data, got {describeStreamEvent? event}"]
                    | .error failure => [s!"CS1 duplex control first piece: error {describeStreamFailure failure}"])
                   ++ (match n2 with
                       | .ok (some (.piece (.data bytes))) =>
                           if bytesEqual "dup-two".toUTF8 bytes then []
                           else [s!"CS1 duplex control second piece: got {describeBytes bytes}"]
                       | .ok event => [s!"CS1 duplex control second piece: expected .piece data, got {describeStreamEvent? event}"]
                       | .error failure => [s!"CS1 duplex control second piece: error {describeStreamFailure failure}"])
                   ++ (match n3 with
                       | .ok none => []
                       | .ok event => [s!"CS1 duplex control after pieces: expected .ok none, got {describeStreamEvent? event}"]
                       | .error failure => [s!"CS1 duplex control after pieces: error {describeStreamFailure failure}"])
                   ++ (expectStreamOkResponse "CS1 duplex control await" 200
                        [("x-kind", "duplex")] "dup-onedup-two".toUTF8 [] awaitControl))
            let closeOut ← TransportLeanin.Client.Standalone.close s
            let _ ← noteFailures failRef
              (match closeOut with
               | .ok none => []
               | .ok (some err) => [s!"CS1 Standalone.close returned some error {reprStr err}"]
               | .error err => [s!"CS1 Standalone.close returned error {reprStr err}"])
      let _ ← LeanIn.Runtime.runCarriers e 1 driver
      let driverFailures ← failRef.atomically do pure (← get)
      let accepts ← peer.acceptsCount
      let serverFramesAfter ← peer.framesSnapshot
      let streamFrames := serverFramesAfter.toList.filter fun frame =>
        frame.direction == "server" && (frame.kind == "DATA" || frame.kind == "HEADERS")
      let mut failures := driverFailures
      if accepts != 1 then
        failures := failures ++ [s!"CS1 expected exactly 1 accepted connection, got {accepts}"]
      if streamFrames.isEmpty then
        failures := failures ++ ["CS1 peer recorded no server response frames"]
      pure failures
  finishRow "CS1" failures

/-! ## Row CS2 — H2 cancel, deadline, sibling, controls and pooled reuse -/

def cs2Behavior (cancelStreamRef deadlineStreamRef : IO.Ref (Option UInt32))
    (cancelStageRef deadlineStageRef : IO.Ref Nat)
    (cancelQueued deadlineQueued cancelReset deadlineReset : Signal)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : H2Behavior := {
  onFrame := fun ctx frame record => do
    match record.kind, record.path? with
    | "HEADERS", some "/cancel" => do
        let id := frame.streamId
        ioAsync (cancelStreamRef.set (some id))
        let _ ← ctx.sendHeaders id #[("x-stream-id", "cancel")] false "200"
        let _ ← ctx.sendData id "cancel-one".toUTF8 false
        ioAsync (cancelStageRef.set 1)
        pure true
    | "HEADERS", some "/deadline" => do
        let id := frame.streamId
        ioAsync (deadlineStreamRef.set (some id))
        let _ ← ctx.sendHeaders id #[("x-stream-id", "deadline")] false "200"
        let _ ← ctx.sendData id "deadline-one".toUTF8 false
        ioAsync (deadlineStageRef.set 1)
        pure true
    | "WINDOW_UPDATE", _ => do
        let cancelId? ← ioAsync cancelStreamRef.get
        let cancelStage ← ioAsync cancelStageRef.get
        match cancelId?, cancelStage with
        | some id, 1 =>
            if frame.streamId == id then do
              let _ ← ctx.sendData id "cancel-two".toUTF8 false
              ioAsync (cancelStageRef.set 2)
              pure true
            else pure true
        | some id, 2 =>
            if frame.streamId == id then do
              ioAsync (cancelStageRef.set 3)
              ioAsync (Signal.resolve cancelQueued clientPush)
              pure true
            else pure true
        | _, _ => do
            let deadlineId? ← ioAsync deadlineStreamRef.get
            let deadlineStage ← ioAsync deadlineStageRef.get
            match deadlineId?, deadlineStage with
            | some id, 1 =>
                if frame.streamId == id then do
                  let _ ← ctx.sendData id "deadline-two".toUTF8 false
                  ioAsync (deadlineStageRef.set 2)
                  pure true
                else pure true
            | some id, 2 =>
                if frame.streamId == id then do
                  ioAsync (deadlineStageRef.set 3)
                  ioAsync (Signal.resolve deadlineQueued clientPush)
                  pure true
                else pure true
            | _, _ => pure true
    | "RST_STREAM", _ => do
        let cancelId? ← ioAsync cancelStreamRef.get
        let deadlineId? ← ioAsync deadlineStreamRef.get
        match cancelId? with
        | some cid =>
            if frame.streamId == cid then
              ioAsync (Signal.resolve cancelReset clientPush)
            else pure ()
        | none => pure ()
        match deadlineId? with
        | some did =>
            if frame.streamId == did then
              ioAsync (Signal.resolve deadlineReset clientPush)
            else pure ()
        | none => pure ()
        pure true
    | "HEADERS", some "/sibling" => do
        let id := frame.streamId
        let _ ← ctx.sendHeaders id #[("x-stream-id", "sibling")] false "200"
        let _ ← ctx.sendData id "sib-one".toUTF8 false
        let _ ← ctx.sendData id "sib-two".toUTF8 false
        let _ ← ctx.sendTrailers id #[("x-checksum", "sib-sum")]
        pure true
    | "HEADERS", some "/await" => do
        let id := frame.streamId
        let _ ← ctx.sendHeaders id #[("x-stream-id", "await")] false "200"
        let _ ← ctx.sendData id "await-body".toUTF8 true
        pure true
    | _, _ => pure true }

def streamDrainMatches (label : String)
    (events : List (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)))
    (expectedHeadHeaders : List (String × String))
    (expectedData : List ByteArray) : List String :=
  match events with
  | [] => [s!"{label}: expected queued head and DATA events before the terminal failure"]
  | headOutcome :: rest =>
      let headFailures := expectHeadEvent s!"{label} head" headOutcome 200 expectedHeadHeaders
      let rec checkData : List ByteArray →
          List (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
            (Option Http.Session.StreamEvent)) → List String
        | [], outcomes =>
            (match outcomes with
             | [] => []
             | _ :: _ => [s!"{label}: expected no extra queued events beyond the sent DATA"]
        )
        | expected :: _, [] =>
            [s!"{label}: missing data event {describeBytes expected}"]
        | expected :: expectedRest, outcome :: outcomeRest =>
            expectDataEvent s!"{label} data {describeBytes expected}" outcome expected
              ++ checkData expectedRest outcomeRest
      headFailures ++ checkData expectedData rest

def checkNoEndInDrain (label : String)
    (events : List (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))) : List String :=
  events.flatMap fun outcome =>
    match outcome with
    | .ok (some .end) => [s!"{label}: a synthetic .end event was delivered"]
    | _ => []

def cs2NonPooledFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let cancelStreamRef ← IO.mkRef (none : Option UInt32)
  let deadlineStreamRef ← IO.mkRef (none : Option UInt32)
  let cancelStageRef ← IO.mkRef (0 : Nat)
  let deadlineStageRef ← IO.mkRef (0 : Nat)
  let cancelQueued ← Signal.new
  let deadlineQueued ← Signal.new
  let cancelReset ← Signal.new
  let deadlineReset ← Signal.new
  let behavior := cs2Behavior cancelStreamRef deadlineStreamRef cancelStageRef deadlineStageRef
    cancelQueued deadlineQueued cancelReset deadlineReset clientPush
  withH2PeerFailures clientPush behavior "CS2" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg := makeClientConfig (.negotiate)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfg controls) with
      | .error err => noteFailures failRef [s!"CS2 Client.new failed: {reprStr err}"]
      | .ok client => do
          -- Cancel an in-flight streaming handle after queued head and DATA events.
          let cancelOut ← TransportLeanin.Client.Client.openStream client
            (getRequest port "/cancel") .streaming
          match cancelOut with
          | .error failure =>
              noteFailures failRef
                [s!"CS2 cancel openStream failed: {describeStreamFailure failure}"]
          | .ok cancelHandle => do
              let _ ← Signal.await cancelQueued
              let cancelCall ← TransportLeanin.Client.StreamHandle.cancel cancelHandle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CS2 cancel call" cancelCall)
              let _ ← Signal.await cancelReset
              let drainHead ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let drainOne ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let drainTwo ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let drainTerminal ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let cancelAwait ← TransportLeanin.Client.StreamHandle.await cancelHandle
              let _ ← noteFailures failRef
                ((streamDrainMatches "CS2 cancel drain"
                    [drainHead, drainOne, drainTwo] [("x-stream-id", "cancel")]
                    ["cancel-one".toUTF8, "cancel-two".toUTF8])
                 ++ (expectStreamFailure "CS2 cancel next? terminal" isCancelledStreamFailure
                      ".stream .cancelled" drainTerminal)
                 ++ (expectStreamFailure "CS2 cancel await" isCancelledStreamFailure
                      ".stream .cancelled" cancelAwait))
              let cancelEvents ← peer.framesSnapshot
              match ← cancelStreamRef.get with
              | some cid =>
                  let rstIndex? := clientFrameIndex? cancelEvents fun frame =>
                    frame.direction == "client" && frame.kind == "RST_STREAM"
                      && frame.streamId == cid
                  let _ ← noteFailures failRef
                    (match rstIndex? with
                     | none => ["CS2 cancel: peer observed no client RST_STREAM for the cancelled stream"]
                     | some index =>
                         match cancelEvents[index]? with
                         | none => ["CS2 cancel: peer frame index was out of range"]
                         | some rstFrame =>
                             (if rstFrame.errorCode? != some 8 then
                                [s!"CS2 cancel: expected RST_STREAM error code 8, got {reprStr rstFrame.errorCode?}"]
                              else [])
                             ++ (let late := (framesAfterIndex cancelEvents index).filter fun frame =>
                                   frame.direction == "server"
                                     && (frame.kind == "DATA" || frame.kind == "HEADERS")
                                 if late.isEmpty then []
                                 else [s!"CS2 cancel: peer observed late server frames after RST_STREAM: {reprStr (late.map (fun frame => frame.kind))}"]))
              | none => noteFailures failRef ["CS2 cancel: peer recorded no cancel stream identifier"]
          -- Deadline-signal a second in-flight streaming handle on the same connection.
          let deadlineOut ← TransportLeanin.Client.Client.openStream client
            (getRequest port "/deadline") .streaming
          match deadlineOut with
          | .error failure =>
              noteFailures failRef
                [s!"CS2 deadline openStream failed: {describeStreamFailure failure}"]
          | .ok deadlineHandle => do
              let _ ← Signal.await deadlineQueued
              let deadlineCall ← TransportLeanin.Client.StreamHandle.deadline deadlineHandle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CS2 deadline call" deadlineCall)
              let _ ← Signal.await deadlineReset
              let drainHead ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
              let drainOne ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
              let drainTwo ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
              let drainTerminal ← TransportLeanin.Client.StreamHandle.next? deadlineHandle
              let deadlineAwait ← TransportLeanin.Client.StreamHandle.await deadlineHandle
              let _ ← noteFailures failRef
                ((streamDrainMatches "CS2 deadline drain"
                    [drainHead, drainOne, drainTwo] [("x-stream-id", "deadline")]
                    ["deadline-one".toUTF8, "deadline-two".toUTF8])
                 ++ (expectStreamFailure "CS2 deadline next? terminal" isDeadlineStreamFailure
                      ".stream .deadline" drainTerminal)
                 ++ (expectStreamFailure "CS2 deadline await" isDeadlineStreamFailure
                      ".stream .deadline" deadlineAwait))
              let deadlineEvents ← peer.framesSnapshot
              match ← deadlineStreamRef.get with
              | some did =>
                  let rstIndex? := clientFrameIndex? deadlineEvents fun frame =>
                    frame.direction == "client" && frame.kind == "RST_STREAM"
                      && frame.streamId == did
                  let _ ← noteFailures failRef
                    (match rstIndex? with
                     | none => ["CS2 deadline: peer observed no client RST_STREAM for the deadline stream"]
                     | some index =>
                         match deadlineEvents[index]? with
                         | none => ["CS2 deadline: peer frame index was out of range"]
                         | some rstFrame =>
                             (if rstFrame.errorCode? != some 8 then
                                [s!"CS2 deadline: expected RST_STREAM error code 8, got {reprStr rstFrame.errorCode?}"]
                              else [])
                             ++ (let late := (framesAfterIndex deadlineEvents index).filter fun frame =>
                                   frame.direction == "server"
                                     && (frame.kind == "DATA" || frame.kind == "HEADERS")
                                 if late.isEmpty then []
                                 else [s!"CS2 deadline: peer observed late server frames after RST_STREAM: {reprStr (late.map (fun frame => frame.kind))}"]))
              | none => noteFailures failRef ["CS2 deadline: peer recorded no deadline stream identifier"]
          -- Sibling streaming stream completes with its exact response and trailers.
          let siblingOut ← TransportLeanin.Client.Client.openStream client
            (getRequest port "/sibling") .streaming
          match siblingOut with
          | .error failure =>
              noteFailures failRef
                [s!"CS2 sibling openStream failed: {describeStreamFailure failure}"]
          | .ok sibling => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? sibling
              let dataOneOut ← TransportLeanin.Client.StreamHandle.next? sibling
              let dataTwoOut ← TransportLeanin.Client.StreamHandle.next? sibling
              let trailersOut ← TransportLeanin.Client.StreamHandle.next? sibling
              let endOut ← TransportLeanin.Client.StreamHandle.next? sibling
              let noneOut ← TransportLeanin.Client.StreamHandle.next? sibling
              let awaitOut ← TransportLeanin.Client.StreamHandle.await sibling
              let _ ← noteFailures failRef
                ((expectHeadEvent "CS2 sibling head" headOut 200 [("x-stream-id", "sibling")])
                 ++ (expectDataEvent "CS2 sibling data one" dataOneOut "sib-one".toUTF8)
                 ++ (expectDataEvent "CS2 sibling data two" dataTwoOut "sib-two".toUTF8)
                 ++ (expectTrailersEvent "CS2 sibling trailers" trailersOut
                      [("x-checksum", "sib-sum")])
                 ++ (expectEndEvent "CS2 sibling end" endOut)
                 ++ (expectNextNone "CS2 sibling after end" noneOut)
                 ++ (expectStreamOkResponse "CS2 sibling await" 200
                      [("x-stream-id", "sibling")] "sib-onesib-two".toUTF8
                      [("x-checksum", "sib-sum")] awaitOut))
          -- Same-run await-only control on the same connection.
          let awaitOpen ← TransportLeanin.Client.Client.openStream client
            (getRequest port "/await") .awaitOnly
          match awaitOpen with
          | .error failure =>
              noteFailures failRef
                [s!"CS2 awaitOnly openStream failed: {describeStreamFailure failure}"]
          | .ok awaitHandle => do
              let awaitRes ← TransportLeanin.Client.StreamHandle.await awaitHandle
              let _ ← noteFailures failRef
                (expectStreamOkResponse "CS2 awaitOnly control await" 200
                  [("x-stream-id", "await")] "await-body".toUTF8 [] awaitRes)
          let accepts ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if accepts == 1 then []
             else [s!"CS2 non-pooled expected 1 accepted connection, got {accepts}"])
          let closeOut ← runUnpinnedIO clientPush (TransportLeanin.Client.Client.close client)
          let _ ← noteFailures failRef
            (match closeOut with
             | none => []
             | some err => [s!"CS2 Client.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    pure driverFailures

def cs2PooledBehavior : H2Behavior := {
  onFrame := fun ctx frame record => do
    match record.kind, record.path? with
    | "HEADERS", some "/pool-a" => do
        let id := frame.streamId
        let _ ← ctx.sendHeaders id #[("x-stream-id", "pool-a")] false "200"
        let _ ← ctx.sendData id "a-one".toUTF8 false
        let _ ← ctx.sendData id "a-two".toUTF8 false
        let _ ← ctx.sendTrailers id #[("x-checksum", "a-sum")]
        pure true
    | "HEADERS", some "/pool-b" => do
        let id := frame.streamId
        let _ ← ctx.sendHeaders id #[("x-stream-id", "pool-b")] false "200"
        let _ ← ctx.sendData id "b-one".toUTF8 false
        let _ ← ctx.sendData id "b-two".toUTF8 false
        let _ ← ctx.sendTrailers id #[("x-checksum", "b-sum")]
        pure true
    | _, _ => pure true }

def cs2PooledFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let pool ← TransportLeanin.Client.OriginPool.new e controls
  let cfg := makeClientConfig (.negotiate) (pool := some pool)
  withH2PeerFailures clientPush cs2PooledBehavior "CS2-pooled" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfg controls) with
      | .error err => noteFailures failRef [s!"CS2 pooled Client.new failed: {reprStr err}"]
      | .ok client => do
          let consume (path : String) (headHeader : String) (tokenOne tokenTwo : String)
              (trailerValue : String) : LeanIn.Task.Async Unit := do
            let openOut ← TransportLeanin.Client.Client.openStream client
              (getRequest port path) .streaming
            match openOut with
            | .error failure =>
                noteFailures failRef
                  [s!"CS2 pooled {path} openStream failed: {describeStreamFailure failure}"]
            | .ok handle => do
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let dataOneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let dataTwoOut ← TransportLeanin.Client.StreamHandle.next? handle
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
                let expectedHeaders := [("x-stream-id", headHeader)]
                let expectedTrailers := [("x-checksum", trailerValue)]
                let _ ← noteFailures failRef
                  ((expectHeadEvent s!"CS2 pooled {path} head" headOut 200 expectedHeaders)
                   ++ (expectDataEvent s!"CS2 pooled {path} data one" dataOneOut tokenOne.toUTF8)
                   ++ (expectDataEvent s!"CS2 pooled {path} data two" dataTwoOut tokenTwo.toUTF8)
                   ++ (expectTrailersEvent s!"CS2 pooled {path} trailers" trailersOut expectedTrailers)
                   ++ (expectEndEvent s!"CS2 pooled {path} end" endOut)
                   ++ (expectNextNone s!"CS2 pooled {path} after end" noneOut)
                   ++ (expectStreamOkResponse s!"CS2 pooled {path} await" 200 expectedHeaders
                        (tokenOne ++ tokenTwo).toUTF8 expectedTrailers awaitOut))
          consume "/pool-a" "pool-a" "a-one" "a-two" "a-sum"
          consume "/pool-b" "pool-b" "b-one" "b-two" "b-sum"
          let frames ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let accepts ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let clientHeaders := frames.toList.filter fun frame =>
            frame.direction == "client" && frame.kind == "HEADERS"
              && (frame.path? == some "/pool-a" || frame.path? == some "/pool-b")
          let _ ← noteFailures failRef
            ((if accepts == 1 then []
              else [s!"CS2 pooled expected 1 accepted H2 connection, got {accepts}"])
             ++ (if clientHeaders.length == 2 then []
                 else [s!"CS2 pooled expected two request HEADERS frames, got {clientHeaders.length}"])
             ++ (if clientHeaders.all (fun frame => frame.connId == 0) then []
                 else [s!"CS2 pooled expected both streams on connection 0, got {reprStr (clientHeaders.map (fun frame => (frame.path?.getD "", frame.connId)))}"])
             ++ (if clientHeaders.map (fun frame => frame.streamId) == [1, 3] then []
                 else [s!"CS2 pooled expected stream ids [1, 3], got {reprStr (clientHeaders.map (fun frame => frame.streamId))}"]))
          let closeOut ← runUnpinnedIO clientPush (TransportLeanin.Client.Client.close client)
          let _ ← noteFailures failRef
            (match closeOut with
             | none => []
             | some err => [s!"CS2 pooled Client.close returned error {reprStr err}"])
          let _ ← peer.awaitCloses 1
          let closes ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            (if closes.contains 0 then []
             else [s!"CS2 pooled expected the pooled connection 0 to close on Client.close, got {closes.toList}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    pure driverFailures

def runCS2 : IO Bool := do
  let e1 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls1 ← freshControlsIO e1
  let nonPooled ← cs2NonPooledFailures e1 controls1 (LeanIn.Runtime.sharedPush e1)
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls2 ← freshControlsIO e2
  let pooled ← cs2PooledFailures e2 controls2 (LeanIn.Runtime.sharedPush e2)
  finishRow "CS2" (nonPooled ++ pooled)

/-! ## Check-owned in-process loopback HTTP/1.1 peer -/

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
  events : Std.Mutex (Array String)
  failure : Std.Mutex (Option String)

def H1ConnCtx.recordEvent (ctx : H1ConnCtx) (event : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  ioAsync (ctx.events.atomically do set ((← get).push event))

def H1ConnCtx.recordFailure (ctx : H1ConnCtx) (detail : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  ioAsync (ctx.failure.atomically do
    let current ← get
    if current.isNone then set (some detail))

def H1ConnCtx.sendBytes (ctx : H1ConnCtx) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
  pure ()

structure H1PeerShared where
  onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit
  clientPush : LeanIn.Task.Item → BaseIO Unit
  accepts : Std.Mutex Nat
  requests : Std.Mutex (Array H1Request)
  events : Std.Mutex (Array String)
  closeState : Std.Mutex CloseState
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option (LeanIn.Task.Item → BaseIO Unit))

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

def H1PeerShared.push (shared : H1PeerShared) :
    IO (LeanIn.Task.Item → BaseIO Unit) := do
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
              some ({ method := method, path := path, contentLength := contentLength, chunked := chunked } : H1ParsedHead)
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
      | none =>
          throw (IO.userError "h1 peer: connection closed before chunked request body ended")
      | some none =>
          throw (IO.userError "h1 peer: connection closed before chunked request body ended")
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
              events := shared.events, failure := shared.failure }
          let keepGoing ←
            try
              shared.onRequest ctx request
              pure true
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

def startH1Peer (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit) :
    IO H1Peer := do
  let ready ← Ready.new
  let accepts ← Std.Mutex.new (0 : Nat)
  let requests ← Std.Mutex.new (#[] : Array H1Request)
  let events ← Std.Mutex.new (#[] : Array String)
  let closeState ← Std.Mutex.new ({} : CloseState)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit))
  let shared : H1PeerShared := {
    onRequest := onRequest
    clientPush := clientPush
    accepts := accepts
    requests := requests
    events := events
    closeState := closeState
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

def H1Peer.eventsSnapshot (peer : H1Peer) : IO (Array String) :=
  peer.shared.events.atomically do pure (← get)

def H1Peer.closesSnapshot (peer : H1Peer) : IO (Array Nat) :=
  peer.shared.closeState.atomically do pure (← get).closed

def H1Peer.failureText? (peer : H1Peer) : IO (Option String) :=
  peer.shared.failure.atomically do pure (← get)

def H1Peer.release (peer : H1Peer) (gate : Gate) : IO Unit := do
  let push ← peer.shared.push
  Gate.resolve gate push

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
  IO.wait peer.thread

def withH1PeerFailures (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit)
    (label : String)
    (body : H1Peer → IO (List String)) : IO (List String) := do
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

/-! ## CS3 helpers and rows -/

def expectH1HeadEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expectedStatus : Nat) (expectedHeaders : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.head response)) =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected head status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if response.version.major != 1 then
          [s!"{label}: expected head version major 1, got {response.version.major}"]
         else [])
      ++ (if !headersEqual expectedHeaders response.headers then
          [s!"{label}: expected head headers {reprStr expectedHeaders}, got {reprStr (headerPairs response.headers)}"]
         else [])
  | .ok event => [s!"{label}: expected head event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected head event, got error {describeStreamFailure failure}"]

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

def chunkedPiece (text : String) : ByteArray :=
  let bytes := text.toUTF8
  (s!"{hexString bytes.size}\r\n{text}\r\n").toUTF8

def chunkedTerminator (trailers : List (String × String)) : ByteArray :=
  let headerText := trailers.foldl (fun acc (name, value) =>
    acc ++ s!"{name}: {value}\r\n") ""
  (s!"0\r\n{headerText}\r\n").toUTF8

def h1ResponseHead (statusLine : String) (headers : List (String × String)) : ByteArray :=
  let headerText := headers.foldl (fun acc (name, value) =>
    acc ++ s!"{name}: {value}\r\n") ""
  (s!"HTTP/1.1 {statusLine}\r\n{headerText}\r\n").toUTF8

def cs3StreamHeadHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
   ("x-stream-id", "cs3"), ("connection", "keep-alive")]

def cs3SecondHeadHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
   ("x-stream-id", "second"), ("connection", "keep-alive")]

def cs3NormalFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let gateFirst ← Gate.new
  let gateSecond ← Gate.new
  let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit :=
    fun ctx req => do
      match req.path with
      | "/stream" => do
          ctx.recordEvent "send-head:/stream"
          ctx.sendBytes (h1ResponseHead "200 OK" cs3StreamHeadHeaders)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateFirst)
          ctx.recordEvent "send-chunk:token-one"
          ctx.sendBytes (chunkedPiece "token-one")
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateSecond)
          ctx.recordEvent "send-chunk:token-two"
          ctx.sendBytes (chunkedPiece "token-two")
          ctx.recordEvent "send-trailers:/stream"
          ctx.sendBytes (chunkedTerminator
            [("x-checksum", "cs3-sum"), ("x-tail", "done")])
      | "/second" => do
          ctx.sendBytes (h1ResponseHead "200 OK" cs3SecondHeadHeaders)
          ctx.sendBytes (chunkedPiece "second-body")
          ctx.sendBytes (chunkedTerminator [("x-checksum", "second-sum")])
      | _ => pure ()
  withH1PeerFailures clientPush onRequest "CS3" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"CS3 Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let openOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/stream") .streaming
          match openOut with
          | .error failure =>
              noteFailures failRef
                [s!"CS3 openStream .streaming failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let eventsAtHead ← LeanIn.Task.Async.ofIO (peer.eventsSnapshot)
              let _ ← noteFailures failRef
                (expectH1HeadEvent "CS3 head" headOut 200 cs3StreamHeadHeaders
                 ++ (if eventsAtHead.toList == ["send-head:/stream"] then []
                     else [s!"CS3 head: expected only the response head sent before any chunk, got {reprStr eventsAtHead.toList}"]))
              LeanIn.Task.Async.ofIO (peer.release gateFirst)
              let dataOneOut ← TransportLeanin.Client.StreamHandle.next? handle
              let eventsAfterOne ← LeanIn.Task.Async.ofIO (peer.eventsSnapshot)
              let _ ← noteFailures failRef
                (expectDataEvent "CS3 data one" dataOneOut "token-one".toUTF8
                 ++ (if eventsAfterOne.toList ==
                      ["send-head:/stream", "send-chunk:token-one"] then []
                     else [s!"CS3 gate: expected one released chunk before the second gate, got {reprStr eventsAfterOne.toList}"]))
              LeanIn.Task.Async.ofIO (peer.release gateSecond)
              let dataTwoOut ← TransportLeanin.Client.StreamHandle.next? handle
              let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
              let endOut ← TransportLeanin.Client.StreamHandle.next? handle
              let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
              let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                ((expectDataEvent "CS3 data two" dataTwoOut "token-two".toUTF8)
                 ++ (expectTrailersEvent "CS3 trailers" trailersOut
                      [("x-checksum", "cs3-sum"), ("x-tail", "done")])
                 ++ (expectEndEvent "CS3 end" endOut)
                 ++ (expectNextNone "CS3 after end" noneOut)
                 ++ (expectStreamOkResponse "CS3 await" 200 cs3StreamHeadHeaders
                      "token-onetoken-two".toUTF8
                      [("x-checksum", "cs3-sum"), ("x-tail", "done")] awaitOut))
          let openSecond ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/second") .streaming
          match openSecond with
          | .error failure =>
              noteFailures failRef
                [s!"CS3 second openStream failed: {describeStreamFailure failure}"]
          | .ok secondHandle => do
              let secondHead ← TransportLeanin.Client.StreamHandle.next? secondHandle
              let secondAwait ← TransportLeanin.Client.StreamHandle.await secondHandle
              let _ ← noteFailures failRef
                ((expectH1HeadEvent "CS3 second head" secondHead 200 cs3SecondHeadHeaders)
                 ++ (expectStreamOkResponse "CS3 second await" 200 cs3SecondHeadHeaders
                      "second-body".toUTF8 [("x-checksum", "second-sum")] secondAwait))
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"CS3 Standalone.close returned some error {reprStr err}"]
             | .error err => [s!"CS3 Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let events ← peer.eventsSnapshot
    let mut failures := driverFailures
    if accepts != 1 then
      failures := failures ++ [s!"CS3 expected exactly 1 accepted connection, got {accepts}"]
    if requests.toList.map (fun request => request.path) != ["/stream", "/second"] then
      failures := failures ++
        [s!"CS3 expected request paths [/stream, /second], got {reprStr (requests.toList.map (fun request => request.path))}"]
    if !(requests.all (fun request => request.connId == 0)) then
      failures := failures ++
        [s!"CS3 expected both requests on connection 0, got {reprStr (requests.toList.map (fun request => request.connId))}"]
    if events.toList != ["send-head:/stream", "send-chunk:token-one",
        "send-chunk:token-two", "send-trailers:/stream"] then
      failures := failures ++
        [s!"CS3 unexpected peer send events {reprStr events.toList}"]
    pure failures

def cs3SignalFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) (isCancel : Bool) : IO (List String) := do
  let label := if isCancel then "CS3 cancel" else "CS3 deadline"
  let firstPath := if isCancel then "/cancel" else "/deadline"
  let afterPath := if isCancel then "/after-cancel" else "/after-deadline"
  let streamHeader := if isCancel then "cancel" else "deadline"
  let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit :=
    fun ctx req => do
      match req.path with
      | path =>
          if path == firstPath then do
            ctx.recordEvent s!"send-head:{path}"
            ctx.sendBytes (h1ResponseHead "200 OK"
              [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
               ("x-stream-id", streamHeader), ("connection", "keep-alive")])
            ctx.recordEvent s!"send-chunk:{path}"
            ctx.sendBytes (chunkedPiece (streamHeader ++ "-one"))
          else if path == afterPath then do
            ctx.sendBytes (h1ResponseHead "200 OK"
              [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
               ("x-stream-id", "after"), ("connection", "keep-alive")])
            ctx.sendBytes (chunkedPiece "after-body")
            ctx.sendBytes (chunkedTerminator [])
          else pure ()
  withH1PeerFailures clientPush onRequest label fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let openOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port firstPath) .streaming
          match openOut with
          | .error failure =>
              noteFailures failRef
                [s!"{label} openStream failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectH1HeadEvent s!"{label} head" headOut 200
                  [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
                   ("x-stream-id", streamHeader), ("connection", "keep-alive")])
              let signalOut ←
                if isCancel then TransportLeanin.Client.StreamHandle.cancel handle
                else TransportLeanin.Client.StreamHandle.deadline handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} signal" signalOut)
              let nextAfter ← TransportLeanin.Client.StreamHandle.next? handle
              let awaitAfter ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                ((expectStreamFailure s!"{label} next? terminal"
                    (if isCancel then isCancelledStreamFailure else isDeadlineStreamFailure)
                    (if isCancel then ".stream .cancelled" else ".stream .deadline")
                    nextAfter)
                 ++ (expectStreamFailure s!"{label} await"
                      (if isCancel then isCancelledStreamFailure else isDeadlineStreamFailure)
                      (if isCancel then ".stream .cancelled" else ".stream .deadline")
                      awaitAfter))
              let _ ← peer.awaitCloses 1
          let openAfter ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port afterPath) .streaming
          match openAfter with
          | .error failure =>
              noteFailures failRef
                [s!"{label} after openStream failed: {describeStreamFailure failure}"]
          | .ok afterHandle => do
              let afterHead ← TransportLeanin.Client.StreamHandle.next? afterHandle
              let afterData ← TransportLeanin.Client.StreamHandle.next? afterHandle
              let afterEnd ← TransportLeanin.Client.StreamHandle.next? afterHandle
              let afterAwait ← TransportLeanin.Client.StreamHandle.await afterHandle
              let _ ← noteFailures failRef
                ((expectH1HeadEvent s!"{label} after head" afterHead 200
                    [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
                     ("x-stream-id", "after"), ("connection", "keep-alive")])
                 ++ (expectDataEvent s!"{label} after data" afterData "after-body".toUTF8)
                 ++ (expectEndEvent s!"{label} after end" afterEnd)
                 ++ (expectStreamOkResponse s!"{label} after await" 200
                      [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
                       ("x-stream-id", "after"), ("connection", "keep-alive")]
                      "after-body".toUTF8 [] afterAwait))
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"{label} Standalone.close returned some error {reprStr err}"]
             | .error err => [s!"{label} Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    let mut failures := driverFailures
    if accepts != 2 then
      failures := failures ++
        [s!"{label} expected a new accepted connection after abandonment, got {accepts} accepted"]
    if requests.toList.map (fun request => request.path) != [firstPath, afterPath] then
      failures := failures ++
        [s!"{label} expected requests [{firstPath}, {afterPath}], got {reprStr (requests.toList.map (fun request => request.path))}"]
    if requests.toList.map (fun request => request.connId) != [0, 1] then
      failures := failures ++
        [s!"{label} expected the second request on a new connection, got {reprStr (requests.toList.map (fun request => request.connId))}"]
    if closes.isEmpty then
      failures := failures ++ [s!"{label} peer observed no close of the abandoned connection"]
    pure failures

def cs3WriteFirstFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit :=
    fun ctx _req => do
      ctx.recordEvent "body-complete:/write-first"
      ctx.recordEvent "send-head:/write-first"
      ctx.sendBytes (h1ResponseHead "200 OK"
        [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
         ("x-stream-id", "write-first"), ("connection", "keep-alive")])
      ctx.sendBytes (chunkedPiece "wf-ok")
      ctx.sendBytes (chunkedTerminator [])
  withH1PeerFailures clientPush onRequest "CS3 write-first" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"CS3 write-first Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let pieces : Array ByteArray := #["req".toUTF8, "body".toUTF8]
          let source : Http.BodySource :=
            { length := none
              openReader := do
                let index ← IO.mkRef (0 : Nat)
                pure { next := do
                  let current ← index.get
                  index.set (current + 1)
                  match pieces[current]? with
                  | some bytes => pure (.piece bytes)
                  | none => pure .end } }
          let url : Http.Url :=
            { scheme := "http", host := "127.0.0.1", port := some port, path := "/write-first" }
          let request : Http.Request :=
            { method := .post, url := url, bodySource := some source }
          let openOut ← TransportLeanin.Client.Standalone.openStream standalone
            request .streaming
          match openOut with
          | .error failure =>
              noteFailures failRef
                [s!"CS3 write-first openStream failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let endOut ← TransportLeanin.Client.StreamHandle.next? handle
              let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
              let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                ((expectH1HeadEvent "CS3 write-first head" headOut 200
                    [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
                     ("x-stream-id", "write-first"), ("connection", "keep-alive")])
                 ++ (expectDataEvent "CS3 write-first data" dataOut "wf-ok".toUTF8)
                 ++ (expectEndEvent "CS3 write-first end" endOut)
                 ++ (expectNextNone "CS3 write-first after end" noneOut)
                 ++ (expectStreamOkResponse "CS3 write-first await" 200
                      [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
                       ("x-stream-id", "write-first"), ("connection", "keep-alive")]
                      "wf-ok".toUTF8 [] awaitOut))
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) =>
                 [s!"CS3 write-first Standalone.close returned some error {reprStr err}"]
             | .error err =>
                 [s!"CS3 write-first Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let requests ← peer.requestsSnapshot
    let events ← peer.eventsSnapshot
    let expectedBody := "3\r\nreq\r\n4\r\nbody\r\n0\r\n\r\n".toUTF8
    let mut failures := driverFailures
    match requests.toList with
    | [request] =>
        if request.method != "POST" || request.path != "/write-first" then
          failures := failures ++
            [s!"CS3 write-first unexpected request {request.method} {request.path}"]
        if !bytesEqual expectedBody request.body then
          failures := failures ++
            [s!"CS3 write-first expected full chunked request body and terminator {describeBytes expectedBody}, got {describeBytes request.body}"]
    | other =>
        failures := failures ++
          [s!"CS3 write-first expected one request, got {other.length}"]
    if events.toList != ["body-complete:/write-first", "send-head:/write-first"] then
      failures := failures ++
        [s!"CS3 write-first expected body completion before response head, got {reprStr events.toList}"]
    pure failures

def cs3RefusalFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit :=
    fun _ _ => pure ()
  withH1PeerFailures clientPush onRequest "CS3 duplex refusal" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"CS3 duplex refusal Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let duplexOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/duplex") .duplex
          let _ ← noteFailures failRef
            (match duplexOut with
             | .error failure =>
                 if failure == .refusal (.unsupportedKind .duplex) then []
                 else [s!"CS3 duplex refusal: expected .refusal (.unsupportedKind .duplex), got {describeStreamFailure failure}"]
             | .ok _ => ["CS3 duplex refusal: expected typed refusal, got a handle"])
          let subOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/subscription") .subscription
          let _ ← noteFailures failRef
            (match subOut with
             | .error failure =>
                 if failure == .refusal (.unsupportedKind .subscription) then []
                 else [s!"CS3 subscription refusal: expected .refusal (.unsupportedKind .subscription), got {describeStreamFailure failure}"]
             | .ok _ => ["CS3 subscription refusal: expected typed refusal, got a handle"])
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) =>
                 [s!"CS3 refusal Standalone.close returned some error {reprStr err}"]
             | .error err =>
                 [s!"CS3 refusal Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    pure (driverFailures
      ++ (if accepts == 0 then []
          else [s!"CS3 refusal expected no accepted connection before pool work, got {accepts}"])
      ++ (if requests.isEmpty then []
          else [s!"CS3 refusal expected no peer request, got {requests.size}"]))

def cs3AwaitControlFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit :=
    fun ctx _req => do
      ctx.sendBytes (h1ResponseHead "200 OK"
        [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
         ("x-stream-id", "await"), ("connection", "keep-alive")])
      ctx.sendBytes (chunkedPiece "await-body")
      ctx.sendBytes (chunkedTerminator [("x-ignored", "yes")])
  withH1PeerFailures clientPush onRequest "CS3 await-only control" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"CS3 await-only Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let awaitOpen ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/await") .awaitOnly
          match awaitOpen with
          | .error failure =>
              noteFailures failRef
                [s!"CS3 await-only openStream failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let nextOut ← TransportLeanin.Client.StreamHandle.next? handle
              let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                ((expectNextNone "CS3 await-only next? default none" nextOut)
                 ++ (expectStreamOkResponse "CS3 await-only default empty trailers" 200
                      [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
                       ("x-stream-id", "await"), ("connection", "keep-alive")]
                      "await-body".toUTF8 [] awaitOut))
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) =>
                 [s!"CS3 await-only Standalone.close returned some error {reprStr err}"]
             | .error err =>
                 [s!"CS3 await-only Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let accepts ← peer.acceptsCount
    pure (driverFailures
      ++ (if accepts == 1 then []
          else [s!"CS3 await-only control expected 1 accepted connection, got {accepts}"]))

def runCS3 : IO Bool := do
  let e1 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls1 ← freshControlsIO e1
  let normal ← cs3NormalFailures e1 controls1 (LeanIn.Runtime.sharedPush e1)
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls2 ← freshControlsIO e2
  let cancel ← cs3SignalFailures e2 controls2 (LeanIn.Runtime.sharedPush e2) true
  let e3 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls3 ← freshControlsIO e3
  let deadline ← cs3SignalFailures e3 controls3 (LeanIn.Runtime.sharedPush e3) false
  let e4 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls4 ← freshControlsIO e4
  let writeFirst ← cs3WriteFirstFailures e4 controls4 (LeanIn.Runtime.sharedPush e4)
  let e5 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls5 ← freshControlsIO e5
  let refusal ← cs3RefusalFailures e5 controls5 (LeanIn.Runtime.sharedPush e5)
  let e6 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls6 ← freshControlsIO e6
  let awaitControl ← cs3AwaitControlFailures e6 controls6 (LeanIn.Runtime.sharedPush e6)
  finishRow "CS3" (normal ++ cancel ++ deadline ++ writeFirst ++ refusal ++ awaitControl)

/-! ## CS4 helpers and rows -/

structure CS4Events where
  acquires : IO.Ref Nat
  acquiredIds : IO.Ref (Array Nat)
  closeCalls : IO.Ref (Array Nat)
  streamCloseCalls : IO.Ref (Array Nat)
  exchangeCalls : IO.Ref (Array (Nat × String))
  reusableCalls : IO.Ref Nat

def CS4Events.new : IO CS4Events := do
  let acquires ← IO.mkRef (0 : Nat)
  let acquiredIds ← IO.mkRef (#[] : Array Nat)
  let closeCalls ← IO.mkRef (#[] : Array Nat)
  let streamCloseCalls ← IO.mkRef (#[] : Array Nat)
  let exchangeCalls ← IO.mkRef (#[] : Array (Nat × String))
  let reusableCalls ← IO.mkRef (0 : Nat)
  pure { acquires, acquiredIds, closeCalls, streamCloseCalls, exchangeCalls, reusableCalls }

def cs4PoolConfig : Http.Session.Pool.Config String :=
  { maxIdlePerOrigin := 1
    idleTtlMs := 1_000
    now := pure 0
    ownership := .shared }

def cs4SessionConfig : Http.Session.Config String :=
  { classify := fun _ => .permanent }

def cs4HeadResponse : Http.StreamResponse :=
  { status := { code := 200 }
    headers := #[Http.Header.ofValid "content-type" "text/plain" (by decide),
      Http.Header.ofValid "transfer-encoding" "chunked" (by decide),
      Http.Header.ofValid "x-stream-id" "cs4" (by decide)] }

def cs4HeadPairs : List (String × String) :=
  [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
   ("x-stream-id", "cs4")]

def headerArrayEq (a b : Array Http.Header) : Bool :=
  headerPairs a == headerPairs b

def cs4EventMatches (expected actual : Http.Session.StreamEvent) : Bool :=
  match expected, actual with
  | .head x, .head y => x == y
  | .data x, .data y => bytesEqual x y
  | .trailers x, .trailers y => headerArrayEq x y
  | .end, .end => true
  | .message x, .message y => bytesEqual x y
  | .piece (.data x), .piece (.data y) => bytesEqual x y
  | .piece (.trailers x), .piece (.trailers y) => headerArrayEq x y
  | _, _ => false

def expectCS4Next (label : String) (expected : Http.Session.StreamEvent)
    (actual : Except (Http.Session.StreamPolicyFailure String)
      (Option Http.Session.StreamEvent)) : List String :=
  match actual with
  | .ok (some event) =>
      if cs4EventMatches expected event then []
      else [s!"{label}: expected {describeStreamEvent? (some expected)}, got {describeStreamEvent? (some event)}"]
  | .ok none =>
      [s!"{label}: expected {describeStreamEvent? (some expected)}, got .ok none"]
  | .error failure =>
      [s!"{label}: expected {describeStreamEvent? (some expected)}, got error {reprStr failure}"]

def expectCS4NextNone (label : String)
    (actual : Except (Http.Session.StreamPolicyFailure String)
      (Option Http.Session.StreamEvent)) : List String :=
  match actual with
  | .ok none => []
  | .ok event =>
      [s!"{label}: expected .ok none, got {describeStreamEvent? event}"]
  | .error failure =>
      [s!"{label}: expected .ok none, got error {reprStr failure}"]

def cs4RawNext (raw : Http.Session.RawStream String) :
    IO (Except (Http.Session.StreamPolicyFailure String)
      (Option Http.Session.StreamEvent)) := do
  match raw.next? with
  | some action => action
  | none => pure (.error (.refusal (.unsupportedKind .streaming)))

def describeSendRead : Except String (Option Http.StreamPiece) → String
  | .error err => s!"error {reprStr err}"
  | .ok none => "none"
  | .ok (some (.data bytes)) => s!"data {describeBytes bytes}"
  | .ok (some (.trailers fields)) => s!"trailers {reprStr (headerPairs fields)}"

def expectCS4Response (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure String) Http.Response)
    (expectedStatus : Nat) (expectedHeaders : List (String × String))
    (expectedBody : ByteArray) (expectedTrailers : List (String × String)) : List String :=
  match outcome with
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus}, got error {reprStr failure}"]
  | .ok response =>
      (if response.status.code != expectedStatus then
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

def makeCS4Carrier (events : CS4Events) (nextId : IO.Ref Nat)
    (piecesFor : Nat → Http.Request → Array Http.StreamPiece)
    (provideExchangeStream : Bool := true)
    (multiplex? : Option (Http.Session.Pool.Multiplex Nat String) := none) :
    Http.Session.Pool.Carrier Nat String :=
  { acquire := fun _ => do
      let id ← nextId.modifyGet fun current => (current + 1, current + 1)
      events.acquires.modify (· + 1)
      events.acquiredIds.modify (·.push id)
      pure (.ok id)
    exchange := fun _ _ => pure (.error "exchange route not scripted")
    reusable? := fun _ => do
      events.reusableCalls.modify (· + 1)
      pure (.ok true)
    close := fun id => do
      events.closeCalls.modify (·.push id)
      pure none
    exchangeStream :=
      if provideExchangeStream then
        some (fun connection request => do
          events.exchangeCalls.modify (·.push (connection, request.url.path))
          let pieces := piecesFor connection request
          let index ← IO.mkRef (0 : Nat)
          pure (.ok
            { head := cs4HeadResponse
              read? := do
                let current ← index.get
                index.set (current + 1)
                match pieces[current]? with
                | some piece => pure (.ok (some piece))
                | none => pure (.ok none)
              close := do
                events.streamCloseCalls.modify (·.push connection)
                pure () }))
      else none
    multiplex? := multiplex? }

def cs4GenericPoolFailures : IO (List String) := do
  let mut failures : List String := []
  let trailerFields : Array Http.Header :=
    #[Http.Header.ofValid "x-tail" "done" (by decide)]
  let dupFields : Array Http.Header :=
    #[Http.Header.ofValid "x-dup" "yes" (by decide)]
  let piecesFor : Nat → Http.Request → Array Http.StreamPiece := fun _ request =>
    if request.url.path == "/duplex" then
      #[.data "du".toUTF8, .data "plex".toUTF8, .trailers dupFields]
    else if request.url.path == "/send" then
      #[.data "send-body".toUTF8, .trailers trailerFields]
    else
      #[.data "ab".toUTF8, .data ByteArray.empty, .data "cd".toUTF8,
        .trailers #[], .trailers trailerFields]
  let reqOf : String → Http.Request := fun path =>
    { method := .get, url := { scheme := "http", host := "pool.example", path := path } }

  -- Ordered head/data/trailers/end and terminal trailers over Session.openStreamWith .streaming,
  -- then reuse of the same idle carrier through Pool.openStreamRaw .streaming.
  let events ← CS4Events.new
  let nextId ← IO.mkRef (0 : Nat)
  let pool ← Http.Session.Pool.new cs4PoolConfig
    (makeCS4Carrier events nextId piecesFor)
  let session : Http.Session.Session String :=
    { config := cs4SessionConfig, transport := Http.Session.Pool.toTransport pool }
  match ← Http.Session.Session.openStreamWith session (reqOf "/stream")
      (kind := .streaming) (options := {}) with
  | .error failure =>
      failures := failures ++
        [s!"CS4 pool session streaming: open refused: {reprStr failure}"]
  | .ok stream => do
      failures := failures ++ expectCS4Next "CS4 pool stream head" (.head cs4HeadResponse)
        (← stream.next?)
      failures := failures ++ expectCS4Next "CS4 pool stream data ab"
        (.data "ab".toUTF8) (← stream.next?)
      failures := failures ++ expectCS4Next "CS4 pool stream data cd"
        (.data "cd".toUTF8) (← stream.next?)
      failures := failures ++ expectCS4Next "CS4 pool stream trailers"
        (.trailers trailerFields) (← stream.next?)
      failures := failures ++ expectCS4Next "CS4 pool stream end" .end (← stream.next?)
      failures := failures ++ expectCS4NextNone "CS4 pool stream after end"
        (← stream.next?)
      failures := failures ++ expectCS4Response "CS4 pool stream await" (← stream.await)
        200 cs4HeadPairs "abcd".toUTF8 [("x-tail", "done")]
      let completeOut ← stream.complete
      match completeOut with
      | .ok () => pure ()
      | .error failure =>
          failures := failures ++
            [s!"CS4 pool stream complete: got error {reprStr failure}"]
      let acquires ← events.acquires.get
      let closes ← events.closeCalls.get
      failures := failures ++
        (if acquires == 1 then []
         else [s!"CS4 pool stream expected one acquire, got {acquires}"])
      failures := failures ++
        (if closes.isEmpty then []
         else [s!"CS4 pool stream expected carrier retained, closed {reprStr closes.toList}"])
  match ← Http.Session.Pool.openStreamRaw pool (reqOf "/second") .streaming with
  | .error failure =>
      failures := failures ++
        [s!"CS4 pool raw streaming: open refused: {reprStr failure}"]
  | .ok raw => do
      failures := failures ++ expectCS4Next "CS4 pool raw head" (.head cs4HeadResponse)
        (← cs4RawNext raw)
      failures := failures ++ expectCS4Next "CS4 pool raw data ab"
        (.data "ab".toUTF8) (← cs4RawNext raw)
      failures := failures ++ expectCS4Next "CS4 pool raw data cd"
        (.data "cd".toUTF8) (← cs4RawNext raw)
      failures := failures ++ expectCS4Next "CS4 pool raw trailers"
        (.trailers trailerFields) (← cs4RawNext raw)
      failures := failures ++ expectCS4Next "CS4 pool raw end" .end
        (← cs4RawNext raw)
      failures := failures ++ expectCS4NextNone "CS4 pool raw after end"
        (← cs4RawNext raw)
      failures := failures ++ expectCS4Response "CS4 pool raw await" (← raw.await)
        200 cs4HeadPairs "abcd".toUTF8 [("x-tail", "done")]
      let acquires ← events.acquires.get
      let exchangeCalls ← events.exchangeCalls.get
      let closes ← events.closeCalls.get
      failures := failures ++
        (if acquires == 1 then []
         else [s!"CS4 pool raw reuse expected one acquire, got {acquires}"])
      failures := failures ++
        (if exchangeCalls.toList == [(1, "/stream"), (1, "/second")] then []
         else [s!"CS4 pool reuse expected both exchanges on carrier 1, got {reprStr exchangeCalls.toList}"])
      failures := failures ++
        (if closes.isEmpty then []
         else [s!"CS4 pool reuse expected no closes, got {reprStr closes.toList}"])

  -- Cancel close-on-abandon closes the carrier once, emits no synthetic end, and the next
  -- request opens a new carrier.
  let cancelEvents ← CS4Events.new
  let cancelNext ← IO.mkRef (0 : Nat)
  let cancelPool ← Http.Session.Pool.new cs4PoolConfig
    (makeCS4Carrier cancelEvents cancelNext
      (fun _ _ => #[.data "one".toUTF8, .data "two".toUTF8]))
  match ← Http.Session.Pool.openStreamRaw cancelPool (reqOf "/cancel") .streaming with
  | .error failure =>
      failures := failures ++
        [s!"CS4 cancel: open refused: {reprStr failure}"]
  | .ok raw => do
      failures := failures ++ expectCS4Next "CS4 cancel head" (.head cs4HeadResponse)
        (← cs4RawNext raw)
      failures := failures ++ expectCS4Next "CS4 cancel data one"
        (.data "one".toUTF8) (← cs4RawNext raw)
      match ← raw.cancel with
      | .ok () => pure ()
      | .error failure =>
          failures := failures ++
            [s!"CS4 cancel: cancel returned error {reprStr failure}"]
      let cancelCloses ← cancelEvents.closeCalls.get
      failures := failures ++
        (if cancelCloses.toList == [1] then []
         else [s!"CS4 cancel expected carrier 1 closed once, got {reprStr cancelCloses.toList}"])
      failures := failures ++ expectCS4NextNone "CS4 cancel later next? none"
        (← cs4RawNext raw)
      match ← Http.Session.Pool.openStreamRaw cancelPool (reqOf "/after-cancel") .streaming with
      | .error failure =>
          failures := failures ++
            [s!"CS4 cancel: second open refused: {reprStr failure}"]
      | .ok raw2 => do
          failures := failures ++ expectCS4Response "CS4 cancel second await" (← raw2.await)
            200 cs4HeadPairs "onetwo".toUTF8 []
      let acquiredIds ← cancelEvents.acquiredIds.get
      let cancelClosesAfter ← cancelEvents.closeCalls.get
      failures := failures ++
        (if acquiredIds.toList == [1, 2] then []
         else [s!"CS4 cancel expected carriers [1, 2], got {reprStr acquiredIds.toList}"])
      failures := failures ++
        (if cancelClosesAfter.toList == [1] then []
         else [s!"CS4 cancel expected only carrier 1 closed, got {reprStr cancelClosesAfter.toList}"])

  -- Deadline close-on-abandon behaves the same way.
  let deadlineEvents ← CS4Events.new
  let deadlineNext ← IO.mkRef (0 : Nat)
  let deadlinePool ← Http.Session.Pool.new cs4PoolConfig
    (makeCS4Carrier deadlineEvents deadlineNext
      (fun _ _ => #[.data "one".toUTF8, .data "two".toUTF8]))
  match ← Http.Session.Pool.openStreamRaw deadlinePool (reqOf "/deadline") .streaming with
  | .error failure =>
      failures := failures ++
        [s!"CS4 deadline: open refused: {reprStr failure}"]
  | .ok raw => do
      failures := failures ++ expectCS4Next "CS4 deadline head" (.head cs4HeadResponse)
        (← cs4RawNext raw)
      match ← raw.deadline with
      | .ok () => pure ()
      | .error failure =>
          failures := failures ++
            [s!"CS4 deadline: deadline returned error {reprStr failure}"]
      let deadlineCloses ← deadlineEvents.closeCalls.get
      failures := failures ++
        (if deadlineCloses.toList == [1] then []
         else [s!"CS4 deadline expected carrier 1 closed once, got {reprStr deadlineCloses.toList}"])
      failures := failures ++ expectCS4NextNone "CS4 deadline later next? none"
        (← cs4RawNext raw)
      match ← Http.Session.Pool.openStreamRaw deadlinePool (reqOf "/after-deadline") .streaming with
      | .error failure =>
          failures := failures ++
            [s!"CS4 deadline: second open refused: {reprStr failure}"]
      | .ok raw2 => do
          failures := failures ++ expectCS4Response "CS4 deadline second await" (← raw2.await)
            200 cs4HeadPairs "onetwo".toUTF8 []
      let acquiredIds ← deadlineEvents.acquiredIds.get
      failures := failures ++
        (if acquiredIds.toList == [1, 2] then []
         else [s!"CS4 deadline expected carriers [1, 2], got {reprStr acquiredIds.toList}"])

  -- A carrier with no exchangeStream refuses streaming typed unsupportedKind before acquire.
  let unsupportedEvents ← CS4Events.new
  let unsupportedNext ← IO.mkRef (0 : Nat)
  let unsupportedPool ← Http.Session.Pool.new cs4PoolConfig
    (makeCS4Carrier unsupportedEvents unsupportedNext (fun _ _ => #[])
      (provideExchangeStream := false))
  match ← Http.Session.Pool.openStreamRaw unsupportedPool (reqOf "/unsupported") .streaming with
  | .error failure =>
      if failure != .refusal (.unsupportedKind .streaming) then
        failures := failures ++
          [s!"CS4 unsupported: expected .refusal (.unsupportedKind .streaming), got {reprStr failure}"]
  | .ok _ =>
      failures := failures ++ ["CS4 unsupported: expected typed refusal, got a handle"]
  let unsupportedAcquires ← unsupportedEvents.acquires.get
  failures := failures ++
    (if unsupportedAcquires == 0 then []
     else [s!"CS4 unsupported expected no acquire before refusal, got {unsupportedAcquires}"])

  -- Existing sendStream control keeps its StreamPiece shape.
  let sendEvents ← CS4Events.new
  let sendNext ← IO.mkRef (0 : Nat)
  let sendPool ← Http.Session.Pool.new cs4PoolConfig
    (makeCS4Carrier sendEvents sendNext piecesFor)
  match ← Http.Session.Pool.sendStream sendPool (reqOf "/send") with
  | .error err =>
      failures := failures ++ [s!"CS4 sendStream control failed: {reprStr err}"]
  | .ok stream => do
      failures := failures ++
        (if stream.head.status.code == 200 && headersEqual cs4HeadPairs stream.head.headers then []
         else [s!"CS4 sendStream control unexpected head status {stream.head.status.code} headers {reprStr (headerPairs stream.head.headers)}"])
      match ← stream.read? with
      | .ok (some (.data bytes)) =>
          if !bytesEqual "send-body".toUTF8 bytes then
            failures := failures ++
              [s!"CS4 sendStream control first piece got {describeBytes bytes}"]
      | .ok (some (.trailers fields)) =>
          failures := failures ++
            [s!"CS4 sendStream control expected data piece, got trailers {reprStr (headerPairs fields)}"]
      | other =>
          failures := failures ++
            [s!"CS4 sendStream control expected data piece, got {describeSendRead other}"]
      match ← stream.read? with
      | .ok (some (.trailers fields)) =>
          if !headerArrayEq trailerFields fields then
            failures := failures ++
              [s!"CS4 sendStream control trailers got {reprStr (headerPairs fields)}"]
      | other =>
          failures := failures ++
            [s!"CS4 sendStream control expected trailers piece, got {describeSendRead other}"]
      match ← stream.read? with
      | .ok none => pure ()
      | other =>
          failures := failures ++
            [s!"CS4 sendStream control expected none, got {describeSendRead other}"]
      stream.close
      let sendCloses ← sendEvents.closeCalls.get
      failures := failures ++
        (if sendCloses.isEmpty then []
         else [s!"CS4 sendStream control completed carrier closed {reprStr sendCloses.toList}"])

  -- Existing duplex carrier control keeps .piece events and empty terminal trailers (D2a).
  let duplexEvents ← CS4Events.new
  let duplexNext ← IO.mkRef (0 : Nat)
  let duplexPool ← Http.Session.Pool.new cs4PoolConfig
    (makeCS4Carrier duplexEvents duplexNext piecesFor)
  match ← Http.Session.Pool.openStreamRaw duplexPool (reqOf "/duplex") .duplex with
  | .error failure =>
      failures := failures ++ [s!"CS4 duplex control open refused: {reprStr failure}"]
  | .ok raw => do
      failures := failures ++ expectCS4Next "CS4 duplex control piece one"
        (.piece (.data "du".toUTF8))
        (← cs4RawNext raw)
      failures := failures ++ expectCS4Next "CS4 duplex control piece two"
        (.piece (.data "plex".toUTF8))
        (← cs4RawNext raw)
      failures := failures ++ expectCS4Next "CS4 duplex control trailers piece"
        (.piece (.trailers dupFields))
        (← cs4RawNext raw)
      failures := failures ++ expectCS4NextNone "CS4 duplex control next? ends"
        (← cs4RawNext raw)
      failures := failures ++ expectCS4Response "CS4 duplex control await" (← raw.await)
        200 cs4HeadPairs "duplex".toUTF8 []

  -- Existing await-only and subscription multiplex controls keep their shapes.
  let muxEvents ← CS4Events.new
  let muxNext ← IO.mkRef (0 : Nat)
  let mux : Http.Session.Pool.Multiplex Nat String :=
    { maxConcurrentStreams? := fun _ => pure (some 4)
      openStream := fun _ _ => pure (.ok
        { streamId? := pure (some 7)
          await := pure (.ok
            { status := { code := 200 }, body := "await-body".toUTF8 })
          cancel := pure ()
          deadline := pure ()
          unprocessed? := fun _ => false })
      openPolicyStream? := some fun _ _ kind =>
        match kind with
        | .subscription => pure (.ok
            { streamId? := pure (.ok (some 8))
              await := pure (.ok
                { status := { code := 200 }, body := "sub-body".toUTF8 })
              next? := some (pure (.ok (some (.message "sub-msg".toUTF8))))
              cancel := pure (.ok ())
              deadline := pure (.ok ())
              unprocessed? := fun _ => false })
        | _ => pure (.error (.refusal (.unsupportedKind kind))) }
  let muxPool ← Http.Session.Pool.new cs4PoolConfig
    (makeCS4Carrier muxEvents muxNext (fun _ _ => #[])
      (provideExchangeStream := false) (multiplex? := some mux))
  match ← Http.Session.Pool.openStreamRaw muxPool (reqOf "/await-control") .awaitOnly with
  | .error failure =>
      failures := failures ++
        [s!"CS4 await-only control open refused: {reprStr failure}"]
  | .ok raw => do
      match ← raw.streamId? with
      | .ok (some 7) => pure ()
      | .ok other =>
          failures := failures ++
            [s!"CS4 await-only control expected stream id 7, got {reprStr other}"]
      | .error failure =>
          failures := failures ++
            [s!"CS4 await-only control stream id error {reprStr failure}"]
      failures := failures ++ expectCS4Response "CS4 await-only control await" (← raw.await)
        200 [] "await-body".toUTF8 []
  match ← Http.Session.Pool.openStreamRaw muxPool (reqOf "/sub-control") .subscription with
  | .error failure =>
      failures := failures ++
        [s!"CS4 subscription control open refused: {reprStr failure}"]
  | .ok raw => do
      failures := failures ++ expectCS4Next "CS4 subscription control message"
        (.message "sub-msg".toUTF8)
        (← cs4RawNext raw)
      failures := failures ++ expectCS4Response "CS4 subscription control await" (← raw.await)
        200 [] "sub-body".toUTF8 []

  pure failures

def cs4PooledH1Failures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit :=
    fun ctx req => do
      match req.path with
      | "/pool-cancel" => do
          ctx.recordEvent "send-head:/pool-cancel"
          ctx.sendBytes (h1ResponseHead "200 OK"
            [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
             ("x-stream-id", "pool-cancel"), ("connection", "keep-alive")])
          ctx.sendBytes (chunkedPiece "cancel-one")
      | path =>
          let tag :=
            if path == "/pool-a" then "a"
            else if path == "/pool-b" then "b"
            else "after"
          ctx.recordEvent s!"send-head:{path}"
          ctx.sendBytes (h1ResponseHead "200 OK"
            [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
             ("x-stream-id", tag), ("connection", "keep-alive")])
          ctx.sendBytes (chunkedPiece ("p-" ++ tag))
          ctx.sendBytes (chunkedTerminator [("x-checksum", tag ++ "-sum")])
  withH1PeerFailures clientPush onRequest "CS4 pooled H1" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let pool ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.new e controls)
      let cfg := makeClientConfig (.http1) 4096 64 (pool := some pool)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfg controls) with
      | .error err =>
          noteFailures failRef [s!"CS4 pooled H1 Client.new failed: {reprStr err}"]
      | .ok client => do
          let consume (path tag : String) : LeanIn.Task.Async Unit := do
            let openOut ← TransportLeanin.Client.Client.openStream client
              (getRequest port path) .streaming
            match openOut with
            | .error failure =>
                noteFailures failRef
                  [s!"CS4 pooled H1 {path} openStream failed: {describeStreamFailure failure}"]
            | .ok handle => do
                let headOut ← TransportLeanin.Client.StreamHandle.next? handle
                let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
                let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
                let endOut ← TransportLeanin.Client.StreamHandle.next? handle
                let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
                let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
                let headHeaders :=
                  [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
                   ("x-stream-id", tag), ("connection", "keep-alive")]
                let _ ← noteFailures failRef
                  ((expectH1HeadEvent s!"CS4 pooled H1 {path} head" headOut 200 headHeaders)
                   ++ (expectDataEvent s!"CS4 pooled H1 {path} data" dataOut
                        ("p-" ++ tag).toUTF8)
                   ++ (expectTrailersEvent s!"CS4 pooled H1 {path} trailers" trailersOut
                        [("x-checksum", tag ++ "-sum")])
                   ++ (expectEndEvent s!"CS4 pooled H1 {path} end" endOut)
                   ++ (expectNextNone s!"CS4 pooled H1 {path} after end" noneOut)
                   ++ (expectStreamOkResponse s!"CS4 pooled H1 {path} await" 200
                        headHeaders ("p-" ++ tag).toUTF8
                        [("x-checksum", tag ++ "-sum")] awaitOut))
          consume "/pool-a" "a"
          consume "/pool-b" "b"
          let acceptsAfterTwo ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if acceptsAfterTwo == 1 then []
             else [s!"CS4 pooled H1 expected one reused accepted connection for two requests, got {acceptsAfterTwo}"])
          let cancelOpen ← TransportLeanin.Client.Client.openStream client
            (getRequest port "/pool-cancel") .streaming
          match cancelOpen with
          | .error failure =>
              noteFailures failRef
                [s!"CS4 pooled H1 /pool-cancel openStream failed: {describeStreamFailure failure}"]
          | .ok cancelHandle => do
              let cancelHead ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let _ ← noteFailures failRef
                (expectH1HeadEvent "CS4 pooled H1 cancel head" cancelHead 200
                  [("content-type", "text/plain"), ("transfer-encoding", "chunked"),
                   ("x-stream-id", "pool-cancel"), ("connection", "keep-alive")])
              let cancelCall ← TransportLeanin.Client.StreamHandle.cancel cancelHandle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CS4 pooled H1 cancel" cancelCall)
              let nextAfter ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let awaitAfter ← TransportLeanin.Client.StreamHandle.await cancelHandle
              let _ ← noteFailures failRef
                ((expectStreamFailure "CS4 pooled H1 cancel next?"
                    isCancelledStreamFailure ".stream .cancelled" nextAfter)
                 ++ (expectStreamFailure "CS4 pooled H1 cancel await"
                      isCancelledStreamFailure ".stream .cancelled" awaitAfter))
              let _ ← peer.awaitCloses 1
          consume "/pool-after" "after"
          let acceptsAfterNew ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if acceptsAfterNew == 2 then []
             else [s!"CS4 pooled H1 expected a new accepted connection after cancel, got {acceptsAfterNew}"])
          let requests ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let _ ← noteFailures failRef
            (if requests.toList.map (fun request => request.path) ==
                ["/pool-a", "/pool-b", "/pool-cancel", "/pool-after"] then []
             else [s!"CS4 pooled H1 unexpected request paths {reprStr (requests.toList.map (fun request => request.path))}"])
          let _ ← noteFailures failRef
            (if requests.toList.map (fun request => request.connId) == [0, 0, 0, 1] then []
             else [s!"CS4 pooled H1 expected connection ids [0, 0, 0, 1], got {reprStr (requests.toList.map (fun request => request.connId))}"])
          let closeOut ← runUnpinnedIO clientPush
            (TransportLeanin.Client.Client.close client)
          let _ ← noteFailures failRef
            (match closeOut with
             | none => []
             | some err => [s!"CS4 pooled H1 Client.close returned error {reprStr err}"])
          let _ ← peer.awaitCloses 2
          let closes ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            (if closes.contains 0 && closes.contains 1 then []
             else [s!"CS4 pooled H1 expected both connections closed, got {reprStr closes.toList}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    failRef.atomically do pure (← get)

def runCS4 : IO Bool := do
  let generic ← cs4GenericPoolFailures
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls ← freshControlsIO e
  let pooledH1 ← cs4PooledH1Failures e controls (LeanIn.Runtime.sharedPush e)
  finishRow "CS4" (generic ++ pooledH1)

/-! ## CS5 helpers — delayed-token SSE responses -/

def cs5H1SseHeaders (tag : String) : List (String × String) :=
  [("content-type", "text/event-stream"), ("cache-control", "no-cache"),
   ("transfer-encoding", "chunked"), ("x-sse-id", tag), ("connection", "keep-alive")]

def cs5H2SseHeaders (tag : String) : List (String × String) :=
  [("content-type", "text/event-stream"), ("cache-control", "no-cache"),
   ("x-sse-id", tag)]

def cs5TokenOne : String := "data: alpha\n\n"
def cs5TokenTwo : String := "data: beta\n\n"
def cs5TokenAfter : String := "data: gamma\n\n"

def cs5ConsumeH1 (label : String) (handle : TransportLeanin.Client.StreamHandle)
    (headers : List (String × String)) (token : String)
    (trailers : List (String × String)) : LeanIn.Task.Async (List String) := do
  let headOut ← TransportLeanin.Client.StreamHandle.next? handle
  let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
  let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
  let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
  pure ((expectH1HeadEvent s!"{label} head" headOut 200 headers)
    ++ (expectDataEvent s!"{label} data" dataOut token.toUTF8)
    ++ (expectTrailersEvent s!"{label} trailers" trailersOut trailers)
    ++ (expectEndEvent s!"{label} end" endOut)
    ++ (expectNextNone s!"{label} after end" noneOut)
    ++ (expectStreamOkResponse s!"{label} await" 200 headers token.toUTF8 trailers awaitOut))

def cs5ConsumeH2 (label : String) (handle : TransportLeanin.Client.StreamHandle)
    (headers : List (String × String)) (token : String)
    (trailers : List (String × String)) : LeanIn.Task.Async (List String) := do
  let headOut ← TransportLeanin.Client.StreamHandle.next? handle
  let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
  let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
  let endOut ← TransportLeanin.Client.StreamHandle.next? handle
  let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
  let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
  pure ((expectHeadEvent s!"{label} head" headOut 200 headers)
    ++ (expectDataEvent s!"{label} data" dataOut token.toUTF8)
    ++ (expectTrailersEvent s!"{label} trailers" trailersOut trailers)
    ++ (expectEndEvent s!"{label} end" endOut)
    ++ (expectNextNone s!"{label} after end" noneOut)
    ++ (expectStreamOkResponse s!"{label} await" 200 headers token.toUTF8 trailers awaitOut))

/-! ## Row CS5 — delayed-token SSE across H1, H2 and pooled facades -/

def cs5H1CompleteFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let gateOne ← Gate.new
  let gateTwo ← Gate.new
  let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit :=
    fun ctx req => do
      match req.path with
      | "/sse" => do
          ctx.recordEvent "send-head:/sse"
          ctx.sendBytes (h1ResponseHead "200 OK" (cs5H1SseHeaders "sse"))
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateOne)
          ctx.recordEvent "send-token1:/sse"
          ctx.sendBytes (chunkedPiece cs5TokenOne)
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateTwo)
          ctx.recordEvent "send-token2:/sse"
          ctx.sendBytes (chunkedPiece cs5TokenTwo)
          ctx.recordEvent "send-trailers:/sse"
          ctx.sendBytes (chunkedTerminator [("x-sse-end", "done")])
      | "/second" => do
          ctx.recordEvent "send-head:/second"
          ctx.sendBytes (h1ResponseHead "200 OK" (cs5H1SseHeaders "second"))
          ctx.sendBytes (chunkedPiece cs5TokenAfter)
          ctx.sendBytes (chunkedTerminator [("x-sse-end", "second")])
      | _ => pure ()
  withH1PeerFailures clientPush onRequest "CS5 H1 complete" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"CS5 H1 complete Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let openOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/sse") .streaming
          match openOut with
          | .error failure =>
              noteFailures failRef
                [s!"CS5 H1 complete openStream failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let eventsAtHead ← LeanIn.Task.Async.ofIO (peer.eventsSnapshot)
              let _ ← noteFailures failRef
                (expectH1HeadEvent "CS5 H1 head" headOut 200 (cs5H1SseHeaders "sse")
                 ++ (if eventsAtHead.toList == ["send-head:/sse"] then []
                     else [s!"CS5 H1 head: expected only the response head before tokens, got {reprStr eventsAtHead.toList}"]))
              LeanIn.Task.Async.ofIO (peer.release gateOne)
              let dataOneOut ← TransportLeanin.Client.StreamHandle.next? handle
              let eventsAfterOne ← LeanIn.Task.Async.ofIO (peer.eventsSnapshot)
              let _ ← noteFailures failRef
                (expectDataEvent "CS5 H1 token one" dataOneOut cs5TokenOne.toUTF8
                 ++ (if eventsAfterOne.toList == ["send-head:/sse", "send-token1:/sse"] then []
                     else [s!"CS5 H1 gate: expected one released token before the second gate, got {reprStr eventsAfterOne.toList}"]))
              LeanIn.Task.Async.ofIO (peer.release gateTwo)
              let dataTwoOut ← TransportLeanin.Client.StreamHandle.next? handle
              let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
              let endOut ← TransportLeanin.Client.StreamHandle.next? handle
              let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
              let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                ((expectDataEvent "CS5 H1 token two" dataTwoOut cs5TokenTwo.toUTF8)
                 ++ (expectTrailersEvent "CS5 H1 trailers" trailersOut
                      [("x-sse-end", "done")])
                 ++ (expectEndEvent "CS5 H1 end" endOut)
                 ++ (expectNextNone "CS5 H1 after end" noneOut)
                 ++ (expectStreamOkResponse "CS5 H1 await" 200 (cs5H1SseHeaders "sse")
                      (cs5TokenOne ++ cs5TokenTwo).toUTF8
                      [("x-sse-end", "done")] awaitOut))
          let openSecond ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/second") .streaming
          match openSecond with
          | .error failure =>
              noteFailures failRef
                [s!"CS5 H1 second openStream failed: {describeStreamFailure failure}"]
          | .ok secondHandle => do
              let secondFailures ← cs5ConsumeH1 "CS5 H1 second" secondHandle
                (cs5H1SseHeaders "second") cs5TokenAfter [("x-sse-end", "second")]
              let _ ← noteFailures failRef secondFailures
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"CS5 H1 Standalone.close returned some error {reprStr err}"]
             | .error err => [s!"CS5 H1 Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let mut failures := driverFailures
    if accepts != 1 then
      failures := failures ++
        [s!"CS5 H1 complete expected one reused accepted connection, got {accepts}"]
    if requests.toList.map (fun request => request.path) != ["/sse", "/second"] then
      failures := failures ++
        [s!"CS5 H1 complete unexpected request paths {reprStr (requests.toList.map (fun request => request.path))}"]
    if !(requests.all (fun request => request.connId == 0)) then
      failures := failures ++
        [s!"CS5 H1 complete expected both requests on connection 0, got {reprStr (requests.toList.map (fun request => request.connId))}"]
    pure failures

def cs5H2CompleteFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let gateOne ← Gate.new
  let gateTwo ← Gate.new
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/sse" => do
          let id := frame.streamId
          let _ ← ctx.sendHeaders id
            #[("content-type", "text/event-stream"), ("cache-control", "no-cache"),
              ("x-sse-id", "sse")] false "200"
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateOne)
          let _ ← ctx.sendData id cs5TokenOne.toUTF8 false
          let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gateTwo)
          let _ ← ctx.sendData id cs5TokenTwo.toUTF8 false
          let _ ← ctx.sendTrailers id #[("x-sse-end", "done")]
          pure true
      | "HEADERS", some "/second" => do
          let id := frame.streamId
          let _ ← ctx.sendHeaders id
            #[("content-type", "text/event-stream"), ("cache-control", "no-cache"),
              ("x-sse-id", "second")] false "200"
          let _ ← ctx.sendData id cs5TokenAfter.toUTF8 false
          let _ ← ctx.sendTrailers id #[("x-sse-end", "second")]
          pure true
      | _, _ => pure true }
  withH2PeerFailures clientPush behavior "CS5 H2 complete" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .negotiate)
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"CS5 H2 complete Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let openOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/sse") .streaming
          match openOut with
          | .error failure =>
              noteFailures failRef
                [s!"CS5 H2 complete openStream failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let idOut ← TransportLeanin.Client.StreamHandle.streamId? handle
              let id? :=
                match idOut with
                | .ok id? => id?
                | .error _ => none
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let framesHead ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                (match id? with
                 | some id =>
                     let serverFrames := serverFramesFor framesHead id
                     (if serverFrames.map (fun frame => frame.kind) == ["HEADERS"] then []
                       else [s!"CS5 H2 head: expected only the response HEADERS on the wire before DATA, got {reprStr (serverFrames.map (fun frame => frame.kind))}"])
                     ++ (if serverFrames.any (fun frame => frame.kind == "DATA") then
                          ["CS5 H2 head: peer DATA was sent before the head was delivered"]
                        else [])
                 | none => ["CS5 H2 head: streamId? returned no stream identifier"])
              let _ ← noteFailures failRef
                (expectHeadEvent "CS5 H2 head" headOut 200 (cs5H2SseHeaders "sse"))
              LeanIn.Task.Async.ofIO (peer.release gateOne)
              let dataOneOut ← TransportLeanin.Client.StreamHandle.next? handle
              let framesMid ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
              let _ ← noteFailures failRef
                ((expectDataEvent "CS5 H2 token one" dataOneOut cs5TokenOne.toUTF8)
                 ++ (match id? with
                     | some id =>
                         let dataFrames := (serverFramesFor framesMid id).filter
                           (fun frame => frame.kind == "DATA")
                         if dataFrames.length == 1 then []
                         else [s!"CS5 H2 gate: expected exactly one DATA frame before releasing the second gate, got {dataFrames.length}"]
                     | none => []))
              LeanIn.Task.Async.ofIO (peer.release gateTwo)
              let dataTwoOut ← TransportLeanin.Client.StreamHandle.next? handle
              let trailersOut ← TransportLeanin.Client.StreamHandle.next? handle
              let endOut ← TransportLeanin.Client.StreamHandle.next? handle
              let noneOut ← TransportLeanin.Client.StreamHandle.next? handle
              let awaitOut ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                ((expectDataEvent "CS5 H2 token two" dataTwoOut cs5TokenTwo.toUTF8)
                 ++ (expectTrailersEvent "CS5 H2 trailers" trailersOut
                      [("x-sse-end", "done")])
                 ++ (expectEndEvent "CS5 H2 end" endOut)
                 ++ (expectNextNone "CS5 H2 after end" noneOut)
                 ++ (expectStreamOkResponse "CS5 H2 await" 200 (cs5H2SseHeaders "sse")
                      (cs5TokenOne ++ cs5TokenTwo).toUTF8
                      [("x-sse-end", "done")] awaitOut))
          let openSecond ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port "/second") .streaming
          match openSecond with
          | .error failure =>
              noteFailures failRef
                [s!"CS5 H2 second openStream failed: {describeStreamFailure failure}"]
          | .ok secondHandle => do
              let secondFailures ← cs5ConsumeH2 "CS5 H2 second" secondHandle
                (cs5H2SseHeaders "second") cs5TokenAfter [("x-sse-end", "second")]
              let _ ← noteFailures failRef secondFailures
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"CS5 H2 Standalone.close returned some error {reprStr err}"]
             | .error err => [s!"CS5 H2 Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let accepts ← peer.acceptsCount
    let frames ← peer.framesSnapshot
    let requestHeaders := frames.toList.filter fun frame =>
      frame.direction == "client" && frame.kind == "HEADERS"
        && (frame.path? == some "/sse" || frame.path? == some "/second")
    let mut failures := driverFailures
    if accepts != 1 then
      failures := failures ++
        [s!"CS5 H2 complete expected one reused accepted connection, got {accepts}"]
    if requestHeaders.length != 2 then
      failures := failures ++
        [s!"CS5 H2 complete expected two request HEADERS frames, got {requestHeaders.length}"]
    if !(requestHeaders.all (fun frame => frame.connId == 0)) then
      failures := failures ++
        [s!"CS5 H2 complete expected both streams on connection 0, got {reprStr (requestHeaders.map (fun frame => (frame.path?.getD "", frame.connId)))}"]
    if requestHeaders.map (fun frame => frame.streamId) != [1, 3] then
      failures := failures ++
        [s!"CS5 H2 complete expected stream ids [1, 3], got {reprStr (requestHeaders.map (fun frame => frame.streamId))}"]
    pure failures

def cs5H1SignalFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) (isCancel : Bool) : IO (List String) := do
  let label := if isCancel then "CS5 H1 cancel" else "CS5 H1 deadline"
  let firstPath := if isCancel then "/cancel" else "/deadline"
  let afterPath := if isCancel then "/after-cancel" else "/after-deadline"
  let tag := if isCancel then "cancel" else "deadline"
  let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit :=
    fun ctx req => do
      match req.path with
      | path =>
          if path == firstPath then do
            ctx.recordEvent s!"send-head:{path}"
            ctx.sendBytes (h1ResponseHead "200 OK" (cs5H1SseHeaders tag))
            ctx.recordEvent s!"send-token1:{path}"
            ctx.sendBytes (chunkedPiece cs5TokenOne)
          else if path == afterPath then do
            ctx.recordEvent s!"send-head:{path}"
            ctx.sendBytes (h1ResponseHead "200 OK" (cs5H1SseHeaders "after"))
            ctx.sendBytes (chunkedPiece cs5TokenAfter)
            ctx.sendBytes (chunkedTerminator [("x-sse-end", "after")])
          else pure ()
  withH1PeerFailures clientPush onRequest label fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let openOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port firstPath) .streaming
          match openOut with
          | .error failure =>
              noteFailures failRef
                [s!"{label} openStream failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                ((expectH1HeadEvent s!"{label} head" headOut 200 (cs5H1SseHeaders tag))
                 ++ (expectDataEvent s!"{label} token one" dataOut cs5TokenOne.toUTF8))
              let signalOut ←
                if isCancel then TransportLeanin.Client.StreamHandle.cancel handle
                else TransportLeanin.Client.StreamHandle.deadline handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} signal" signalOut)
              let nextOne ← TransportLeanin.Client.StreamHandle.next? handle
              let nextTwo ← TransportLeanin.Client.StreamHandle.next? handle
              let awaitAfter ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                ((expectStreamFailure s!"{label} next? terminal one"
                    (if isCancel then isCancelledStreamFailure else isDeadlineStreamFailure)
                    (if isCancel then ".stream .cancelled" else ".stream .deadline")
                    nextOne)
                 ++ (expectStreamFailure s!"{label} next? terminal two"
                      (if isCancel then isCancelledStreamFailure else isDeadlineStreamFailure)
                      (if isCancel then ".stream .cancelled" else ".stream .deadline")
                      nextTwo)
                 ++ (expectStreamFailure s!"{label} await"
                      (if isCancel then isCancelledStreamFailure else isDeadlineStreamFailure)
                      (if isCancel then ".stream .cancelled" else ".stream .deadline")
                      awaitAfter))
              let _ ← peer.awaitCloses 1
              let events ← LeanIn.Task.Async.ofIO (peer.eventsSnapshot)
              let _ ← noteFailures failRef
                (if events.toList == [s!"send-head:{firstPath}", s!"send-token1:{firstPath}"] then []
                 else [s!"{label} peer sent unexpected events {reprStr events.toList}"])
          let openAfter ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port afterPath) .streaming
          match openAfter with
          | .error failure =>
              noteFailures failRef
                [s!"{label} after openStream failed: {describeStreamFailure failure}"]
          | .ok afterHandle => do
              let afterFailures ← cs5ConsumeH1 s!"{label} after" afterHandle
                (cs5H1SseHeaders "after") cs5TokenAfter [("x-sse-end", "after")]
              let _ ← noteFailures failRef afterFailures
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"{label} Standalone.close returned some error {reprStr err}"]
             | .error err => [s!"{label} Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    let mut failures := driverFailures
    if accepts != 2 then
      failures := failures ++
        [s!"{label} expected a fresh accepted connection after abandonment, got {accepts} accepted"]
    if requests.toList.map (fun request => request.path) != [firstPath, afterPath] then
      failures := failures ++
        [s!"{label} expected requests [{firstPath}, {afterPath}], got {reprStr (requests.toList.map (fun request => request.path))}"]
    if requests.toList.map (fun request => request.connId) != [0, 1] then
      failures := failures ++
        [s!"{label} expected the next request on a fresh connection, got {reprStr (requests.toList.map (fun request => request.connId))}"]
    if closes.isEmpty then
      failures := failures ++ [s!"{label} peer observed no close of the abandoned connection"]
    pure failures

def cs5H2SignalFailures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) (isCancel : Bool) : IO (List String) := do
  let label := if isCancel then "CS5 H2 cancel" else "CS5 H2 deadline"
  let firstPath := if isCancel then "/cancel" else "/deadline"
  let afterPath := if isCancel then "/after-cancel" else "/after-deadline"
  let tag := if isCancel then "cancel" else "deadline"
  let idRef ← IO.mkRef (none : Option UInt32)
  let rstSignal ← Signal.new
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some path =>
          if path == firstPath then do
            let id := frame.streamId
            ioAsync (idRef.set (some id))
            let _ ← ctx.sendHeaders id
              #[("content-type", "text/event-stream"), ("cache-control", "no-cache"),
                ("x-sse-id", tag)] false "200"
            let _ ← ctx.sendData id cs5TokenOne.toUTF8 false
            pure true
          else if path == afterPath then do
            let id := frame.streamId
            let _ ← ctx.sendHeaders id
              #[("content-type", "text/event-stream"), ("cache-control", "no-cache"),
                ("x-sse-id", "after")] false "200"
            let _ ← ctx.sendData id cs5TokenAfter.toUTF8 false
            let _ ← ctx.sendTrailers id #[("x-sse-end", "after")]
            pure true
          else pure true
      | "RST_STREAM", _ => do
          let id? ← ioAsync idRef.get
          match id? with
          | some id =>
              if frame.streamId == id then
                ioAsync (Signal.resolve rstSignal clientPush)
              else pure ()
          | none => pure ()
          pure true
      | _, _ => pure true }
  withH2PeerFailures clientPush behavior label fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .negotiate)
      match ← TransportLeanin.Client.Standalone.new e cfg controls with
      | .error err =>
          noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let openOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port firstPath) .streaming
          match openOut with
          | .error failure =>
              noteFailures failRef
                [s!"{label} openStream failed: {describeStreamFailure failure}"]
          | .ok handle => do
              let headOut ← TransportLeanin.Client.StreamHandle.next? handle
              let dataOut ← TransportLeanin.Client.StreamHandle.next? handle
              let _ ← noteFailures failRef
                ((expectHeadEvent s!"{label} head" headOut 200 (cs5H2SseHeaders tag))
                 ++ (expectDataEvent s!"{label} token one" dataOut cs5TokenOne.toUTF8))
              let signalOut ←
                if isCancel then TransportLeanin.Client.StreamHandle.cancel handle
                else TransportLeanin.Client.StreamHandle.deadline handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} signal" signalOut)
              let _ ← Signal.await rstSignal
              let nextOne ← TransportLeanin.Client.StreamHandle.next? handle
              let nextTwo ← TransportLeanin.Client.StreamHandle.next? handle
              let awaitAfter ← TransportLeanin.Client.StreamHandle.await handle
              let _ ← noteFailures failRef
                ((expectStreamFailure s!"{label} next? terminal one"
                    (if isCancel then isCancelledStreamFailure else isDeadlineStreamFailure)
                    (if isCancel then ".stream .cancelled" else ".stream .deadline")
                    nextOne)
                 ++ (expectStreamFailure s!"{label} next? terminal two"
                      (if isCancel then isCancelledStreamFailure else isDeadlineStreamFailure)
                      (if isCancel then ".stream .cancelled" else ".stream .deadline")
                      nextTwo)
                 ++ (expectStreamFailure s!"{label} await"
                      (if isCancel then isCancelledStreamFailure else isDeadlineStreamFailure)
                      (if isCancel then ".stream .cancelled" else ".stream .deadline")
                      awaitAfter))
          let openAfter ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest port afterPath) .streaming
          match openAfter with
          | .error failure =>
              noteFailures failRef
                [s!"{label} after openStream failed: {describeStreamFailure failure}"]
          | .ok afterHandle => do
              let afterFailures ← cs5ConsumeH2 s!"{label} after" afterHandle
                (cs5H2SseHeaders "after") cs5TokenAfter [("x-sse-end", "after")]
              let _ ← noteFailures failRef afterFailures
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          let _ ← noteFailures failRef
            (match closeOut with
             | .ok none => []
             | .ok (some err) => [s!"{label} Standalone.close returned some error {reprStr err}"]
             | .error err => [s!"{label} Standalone.close returned error {reprStr err}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    let driverFailures ← failRef.atomically do pure (← get)
    let accepts ← peer.acceptsCount
    let frames ← peer.framesSnapshot
    let mut failures := driverFailures
    match ← idRef.get with
    | none => failures := failures ++ [s!"{label} peer recorded no stream identifier"]
    | some id =>
        let rstIndex? := clientFrameIndex? frames fun frame =>
          frame.direction == "client" && frame.kind == "RST_STREAM"
            && frame.streamId == id
        match rstIndex? with
        | none => failures := failures ++ [s!"{label}: peer observed no client RST_STREAM for the signalled stream"]
        | some index =>
            match frames[index]? with
            | none => failures := failures ++ [s!"{label}: peer frame index was out of range"]
            | some rstFrame =>
                if rstFrame.errorCode? != some 8 then
                  failures := failures ++
                    [s!"{label}: expected RST_STREAM error code 8, got {reprStr rstFrame.errorCode?}"]
                let late := (framesAfterIndex frames index).filter fun frame =>
                  frame.direction == "server" && frame.streamId == id
                    && (frame.kind == "DATA" || frame.kind == "HEADERS")
                if !late.isEmpty then
                  failures := failures ++
                    [s!"{label}: peer observed late server frames after RST_STREAM: {reprStr (late.map (fun frame => frame.kind))}"]
    let requestHeaders := frames.toList.filter fun frame =>
      frame.direction == "client" && frame.kind == "HEADERS"
        && (frame.path? == some firstPath || frame.path? == some afterPath)
    if accepts != 1 then
      failures := failures ++
        [s!"{label} expected the same accepted H2 connection, got {accepts} accepted"]
    if requestHeaders.length != 2 then
      failures := failures ++
        [s!"{label} expected two request HEADERS frames, got {requestHeaders.length}"]
    if !(requestHeaders.all (fun frame => frame.connId == 0)) then
      failures := failures ++
        [s!"{label} expected both streams on connection 0, got {reprStr (requestHeaders.map (fun frame => (frame.path?.getD "", frame.connId)))}"]
    if requestHeaders.map (fun frame => frame.streamId) != [1, 3] then
      failures := failures ++
        [s!"{label} expected stream ids [1, 3], got {reprStr (requestHeaders.map (fun frame => frame.streamId))}"]
    pure failures

def cs5PooledH1Failures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Unit :=
    fun ctx req => do
      match req.path with
      | "/pool-a" => do
          ctx.recordEvent "send-head:/pool-a"
          ctx.sendBytes (h1ResponseHead "200 OK" (cs5H1SseHeaders "a"))
          ctx.sendBytes (chunkedPiece "data: a\n\n")
          ctx.sendBytes (chunkedTerminator [("x-sse-end", "a")])
      | "/pool-b" => do
          ctx.recordEvent "send-head:/pool-b"
          ctx.sendBytes (h1ResponseHead "200 OK" (cs5H1SseHeaders "b"))
          ctx.sendBytes (chunkedPiece "data: b\n\n")
          ctx.sendBytes (chunkedTerminator [("x-sse-end", "b")])
      | "/pool-cancel" => do
          ctx.recordEvent "send-head:/pool-cancel"
          ctx.sendBytes (h1ResponseHead "200 OK" (cs5H1SseHeaders "cancel"))
          ctx.recordEvent "send-token1:/pool-cancel"
          ctx.sendBytes (chunkedPiece "data: c1\n\n")
      | "/pool-after" => do
          ctx.recordEvent "send-head:/pool-after"
          ctx.sendBytes (h1ResponseHead "200 OK" (cs5H1SseHeaders "after"))
          ctx.sendBytes (chunkedPiece "data: after\n\n")
          ctx.sendBytes (chunkedTerminator [("x-sse-end", "after")])
      | _ => pure ()
  withH1PeerFailures clientPush onRequest "CS5 pooled H1" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let pool ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.new e controls)
      let cfg := makeClientConfig (.http1) 4096 64 (pool := some pool)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfg controls) with
      | .error err =>
          noteFailures failRef [s!"CS5 pooled H1 Client.new failed: {reprStr err}"]
      | .ok client => do
          let consume (path tag token : String) : LeanIn.Task.Async Unit := do
            let openOut ← TransportLeanin.Client.Client.openStream client
              (getRequest port path) .streaming
            match openOut with
            | .error failure =>
                noteFailures failRef
                  [s!"CS5 pooled H1 {path} openStream failed: {describeStreamFailure failure}"]
            | .ok handle => do
                let failures ← cs5ConsumeH1 s!"CS5 pooled H1 {path}" handle
                  (cs5H1SseHeaders tag) token [("x-sse-end", tag)]
                let _ ← noteFailures failRef failures
          consume "/pool-a" "a" "data: a\n\n"
          consume "/pool-b" "b" "data: b\n\n"
          let acceptsAfterTwo ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if acceptsAfterTwo == 1 then []
             else [s!"CS5 pooled H1 expected one reused accepted connection for two requests, got {acceptsAfterTwo}"])
          let cancelOpen ← TransportLeanin.Client.Client.openStream client
            (getRequest port "/pool-cancel") .streaming
          match cancelOpen with
          | .error failure =>
              noteFailures failRef
                [s!"CS5 pooled H1 /pool-cancel openStream failed: {describeStreamFailure failure}"]
          | .ok cancelHandle => do
              let cancelHead ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let cancelData ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let _ ← noteFailures failRef
                ((expectH1HeadEvent "CS5 pooled H1 cancel head" cancelHead 200
                    (cs5H1SseHeaders "cancel"))
                 ++ (expectDataEvent "CS5 pooled H1 cancel token one" cancelData
                      "data: c1\n\n".toUTF8))
              let cancelCall ← TransportLeanin.Client.StreamHandle.cancel cancelHandle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CS5 pooled H1 cancel" cancelCall)
              let nextOne ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let nextTwo ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let awaitAfter ← TransportLeanin.Client.StreamHandle.await cancelHandle
              let _ ← noteFailures failRef
                ((expectStreamFailure "CS5 pooled H1 cancel next? one"
                    isCancelledStreamFailure ".stream .cancelled" nextOne)
                 ++ (expectStreamFailure "CS5 pooled H1 cancel next? two"
                      isCancelledStreamFailure ".stream .cancelled" nextTwo)
                 ++ (expectStreamFailure "CS5 pooled H1 cancel await"
                      isCancelledStreamFailure ".stream .cancelled" awaitAfter))
              let _ ← peer.awaitCloses 1
          consume "/pool-after" "after" "data: after\n\n"
          let acceptsAfterNew ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if acceptsAfterNew == 2 then []
             else [s!"CS5 pooled H1 expected a fresh accepted connection after cancel, got {acceptsAfterNew}"])
          let requests ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
          let _ ← noteFailures failRef
            (if requests.toList.map (fun request => request.path) ==
                ["/pool-a", "/pool-b", "/pool-cancel", "/pool-after"] then []
             else [s!"CS5 pooled H1 unexpected request paths {reprStr (requests.toList.map (fun request => request.path))}"])
          let _ ← noteFailures failRef
            (if requests.toList.map (fun request => request.connId) == [0, 0, 0, 1] then []
             else [s!"CS5 pooled H1 expected connection ids [0, 0, 0, 1], got {reprStr (requests.toList.map (fun request => request.connId))}"])
          let closeOut ← runUnpinnedIO clientPush
            (TransportLeanin.Client.Client.close client)
          let _ ← noteFailures failRef
            (match closeOut with
             | none => []
             | some err => [s!"CS5 pooled H1 Client.close returned error {reprStr err}"])
          let _ ← peer.awaitCloses 2
          let closes ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            (if closes.contains 0 && closes.contains 1 then []
             else [s!"CS5 pooled H1 expected both connections closed, got {reprStr closes.toList}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    failRef.atomically do pure (← get)

def cs5PooledH2Failures (e : CheckExecutor) (controls : IO TransportLeanin.Controls)
    (clientPush : LeanIn.Task.Item → BaseIO Unit) : IO (List String) := do
  let cancelIdRef ← IO.mkRef (none : Option UInt32)
  let rstSignal ← Signal.new
  let behavior : H2Behavior := {
    onFrame := fun ctx frame record => do
      match record.kind, record.path? with
      | "HEADERS", some "/pool-a" => do
          let id := frame.streamId
          let _ ← ctx.sendHeaders id
            #[("content-type", "text/event-stream"), ("cache-control", "no-cache"),
              ("x-sse-id", "a")] false "200"
          let _ ← ctx.sendData id "data: a\n\n".toUTF8 false
          let _ ← ctx.sendTrailers id #[("x-sse-end", "a")]
          pure true
      | "HEADERS", some "/pool-b" => do
          let id := frame.streamId
          let _ ← ctx.sendHeaders id
            #[("content-type", "text/event-stream"), ("cache-control", "no-cache"),
              ("x-sse-id", "b")] false "200"
          let _ ← ctx.sendData id "data: b\n\n".toUTF8 false
          let _ ← ctx.sendTrailers id #[("x-sse-end", "b")]
          pure true
      | "HEADERS", some "/pool-cancel" => do
          let id := frame.streamId
          ioAsync (cancelIdRef.set (some id))
          let _ ← ctx.sendHeaders id
            #[("content-type", "text/event-stream"), ("cache-control", "no-cache"),
              ("x-sse-id", "cancel")] false "200"
          let _ ← ctx.sendData id "data: c1\n\n".toUTF8 false
          pure true
      | "HEADERS", some "/pool-after" => do
          let id := frame.streamId
          let _ ← ctx.sendHeaders id
            #[("content-type", "text/event-stream"), ("cache-control", "no-cache"),
              ("x-sse-id", "after")] false "200"
          let _ ← ctx.sendData id "data: after\n\n".toUTF8 false
          let _ ← ctx.sendTrailers id #[("x-sse-end", "after")]
          pure true
      | "RST_STREAM", _ => do
          let id? ← ioAsync cancelIdRef.get
          match id? with
          | some id =>
              if frame.streamId == id then
                ioAsync (Signal.resolve rstSignal clientPush)
              else pure ()
          | none => pure ()
          pure true
      | _, _ => pure true }
  withH2PeerFailures clientPush behavior "CS5 pooled H2" fun peer => do
    let port := peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      let pool ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.new e controls)
      let cfg := makeClientConfig (.negotiate) 4096 64 (pool := some pool)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e cfg controls) with
      | .error err =>
          noteFailures failRef [s!"CS5 pooled H2 Client.new failed: {reprStr err}"]
      | .ok client => do
          let consume (path tag token : String) : LeanIn.Task.Async Unit := do
            let openOut ← TransportLeanin.Client.Client.openStream client
              (getRequest port path) .streaming
            match openOut with
            | .error failure =>
                noteFailures failRef
                  [s!"CS5 pooled H2 {path} openStream failed: {describeStreamFailure failure}"]
            | .ok handle => do
                let failures ← cs5ConsumeH2 s!"CS5 pooled H2 {path}" handle
                  (cs5H2SseHeaders tag) token [("x-sse-end", tag)]
                let _ ← noteFailures failRef failures
          consume "/pool-a" "a" "data: a\n\n"
          consume "/pool-b" "b" "data: b\n\n"
          let acceptsAfterTwo ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if acceptsAfterTwo == 1 then []
             else [s!"CS5 pooled H2 expected one accepted connection for two streams, got {acceptsAfterTwo}"])
          let cancelOpen ← TransportLeanin.Client.Client.openStream client
            (getRequest port "/pool-cancel") .streaming
          match cancelOpen with
          | .error failure =>
              noteFailures failRef
                [s!"CS5 pooled H2 /pool-cancel openStream failed: {describeStreamFailure failure}"]
          | .ok cancelHandle => do
              let cancelHead ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let cancelData ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let _ ← noteFailures failRef
                ((expectHeadEvent "CS5 pooled H2 cancel head" cancelHead 200
                    (cs5H2SseHeaders "cancel"))
                 ++ (expectDataEvent "CS5 pooled H2 cancel token one" cancelData
                      "data: c1\n\n".toUTF8))
              let cancelCall ← TransportLeanin.Client.StreamHandle.cancel cancelHandle
              let _ ← noteFailures failRef
                (expectStreamOkUnit "CS5 pooled H2 cancel" cancelCall)
              let _ ← Signal.await rstSignal
              let nextOne ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let nextTwo ← TransportLeanin.Client.StreamHandle.next? cancelHandle
              let awaitAfter ← TransportLeanin.Client.StreamHandle.await cancelHandle
              let _ ← noteFailures failRef
                ((expectStreamFailure "CS5 pooled H2 cancel next? one"
                    isCancelledStreamFailure ".stream .cancelled" nextOne)
                 ++ (expectStreamFailure "CS5 pooled H2 cancel next? two"
                      isCancelledStreamFailure ".stream .cancelled" nextTwo)
                 ++ (expectStreamFailure "CS5 pooled H2 cancel await"
                      isCancelledStreamFailure ".stream .cancelled" awaitAfter))
          consume "/pool-after" "after" "data: after\n\n"
          let acceptsAfter ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
          let _ ← noteFailures failRef
            (if acceptsAfter == 1 then []
             else [s!"CS5 pooled H2 expected the pooled connection retained for the next stream, got {acceptsAfter} accepted"])
          let frames ← LeanIn.Task.Async.ofIO (peer.framesSnapshot)
          let requestHeaders := frames.toList.filter fun frame =>
            frame.direction == "client" && frame.kind == "HEADERS"
              && (frame.path? == some "/pool-a" || frame.path? == some "/pool-b"
                  || frame.path? == some "/pool-cancel" || frame.path? == some "/pool-after")
          let _ ← noteFailures failRef
            (if requestHeaders.map (fun frame => frame.path?.getD "") ==
                ["/pool-a", "/pool-b", "/pool-cancel", "/pool-after"] then []
             else [s!"CS5 pooled H2 unexpected request paths {reprStr (requestHeaders.map (fun frame => frame.path?.getD ""))}"])
          let _ ← noteFailures failRef
            (if requestHeaders.map (fun frame => frame.streamId) == [1, 3, 5, 7] then []
             else [s!"CS5 pooled H2 expected stream ids [1, 3, 5, 7], got {reprStr (requestHeaders.map (fun frame => frame.streamId))}"])
          let _ ← noteFailures failRef
            (if requestHeaders.all (fun frame => frame.connId == 0) then []
             else [s!"CS5 pooled H2 expected all streams on connection 0, got {reprStr (requestHeaders.map (fun frame => (frame.path?.getD "", frame.connId)))}"])
          match ← cancelIdRef.get with
          | none => noteFailures failRef ["CS5 pooled H2 peer recorded no cancelled stream identifier"]
          | some id =>
              let rstIndex? := clientFrameIndex? frames fun frame =>
                frame.direction == "client" && frame.kind == "RST_STREAM"
                  && frame.streamId == id
              match rstIndex? with
              | none => noteFailures failRef ["CS5 pooled H2 peer observed no client RST_STREAM for the cancelled stream"]
              | some index =>
                  match frames[index]? with
                  | none => noteFailures failRef ["CS5 pooled H2 peer frame index was out of range"]
                  | some rstFrame =>
                      let _ ← noteFailures failRef
                        (if rstFrame.errorCode? != some 8 then
                           [s!"CS5 pooled H2 expected RST_STREAM error code 8, got {reprStr rstFrame.errorCode?}"]
                         else [])
                      let late := (framesAfterIndex frames index).filter fun frame =>
                        frame.direction == "server" && frame.streamId == id
                          && (frame.kind == "DATA" || frame.kind == "HEADERS")
                      let _ ← noteFailures failRef
                        (if late.isEmpty then []
                         else [s!"CS5 pooled H2 peer observed late server frames after RST_STREAM for stream {id.toNat}: {reprStr (late.map (fun frame => frame.kind))}"])
          let closeOut ← runUnpinnedIO clientPush
            (TransportLeanin.Client.Client.close client)
          let _ ← noteFailures failRef
            (match closeOut with
             | none => []
             | some err => [s!"CS5 pooled H2 Client.close returned error {reprStr err}"])
          let _ ← peer.awaitCloses 1
          let closes ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
          let _ ← noteFailures failRef
            (if closes.contains 0 then []
             else [s!"CS5 pooled H2 expected pooled connection 0 closed on Client.close, got {reprStr closes.toList}"])
    let _ ← LeanIn.Runtime.runCarriers e 1 driver
    failRef.atomically do pure (← get)

def runCS5 : IO Bool := do
  let e1 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls1 ← freshControlsIO e1
  let h1Complete ← cs5H1CompleteFailures e1 controls1 (LeanIn.Runtime.sharedPush e1)
  let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls2 ← freshControlsIO e2
  let h2Complete ← cs5H2CompleteFailures e2 controls2 (LeanIn.Runtime.sharedPush e2)
  let e3 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls3 ← freshControlsIO e3
  let h1Cancel ← cs5H1SignalFailures e3 controls3 (LeanIn.Runtime.sharedPush e3) true
  let e4 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls4 ← freshControlsIO e4
  let h1Deadline ← cs5H1SignalFailures e4 controls4 (LeanIn.Runtime.sharedPush e4) false
  let e5 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls5 ← freshControlsIO e5
  let h2Cancel ← cs5H2SignalFailures e5 controls5 (LeanIn.Runtime.sharedPush e5) true
  let e6 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls6 ← freshControlsIO e6
  let h2Deadline ← cs5H2SignalFailures e6 controls6 (LeanIn.Runtime.sharedPush e6) false
  let e7 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls7 ← freshControlsIO e7
  let pooledH1 ← cs5PooledH1Failures e7 controls7 (LeanIn.Runtime.sharedPush e7)
  let e8 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let controls8 ← freshControlsIO e8
  let pooledH2 ← cs5PooledH2Failures e8 controls8 (LeanIn.Runtime.sharedPush e8)
  finishRow "CS5"
    (h1Complete ++ h2Complete ++ h1Cancel ++ h1Deadline ++ h2Cancel ++ h2Deadline
      ++ pooledH1 ++ pooledH2)

end ClientStreamingContract

def main : IO UInt32 := do
  let cs1 ← ClientStreamingContract.runCS1
  let cs2 ← ClientStreamingContract.runCS2
  let cs3 ← ClientStreamingContract.runCS3
  let cs4 ← ClientStreamingContract.runCS4
  let cs5 ← ClientStreamingContract.runCS5
  if cs1 && cs2 && cs3 && cs4 && cs5 then
    pure 0
  else
    pure 1

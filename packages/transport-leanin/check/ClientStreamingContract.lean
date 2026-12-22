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

end ClientStreamingContract

def main : IO UInt32 := do
  let cs1 ← ClientStreamingContract.runCS1
  let cs2 ← ClientStreamingContract.runCS2
  if cs1 && cs2 then
    pure 0
  else
    pure 1

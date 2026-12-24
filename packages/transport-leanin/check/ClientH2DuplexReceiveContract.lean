/-
  Loopback behavior contract for HTTP/2 duplex receive cancellation through the public
  `TransportLeanin.Client` facade.

  Actor: one Lean caller on the owner worker of a public
  `TransportLeanin.Client.Standalone` instance, opening `.duplex` POST streams with a gated
  `Request.bodySource` through `Standalone.openStream`, consuming
  `StreamHandle.next?`/`StreamHandle.await` on the owner lane; the check-owned peer is the wire
  actor; the control caller is a separate bodyless public request on the same check peer.

  Boundary: public `Standalone.new`/`openStream`/`close`, `StreamHandle.next?`/`await`, and the
  check-owned loopback peer's observed wire frames/accept/close records on `127.0.0.1` at an
  ephemeral port. No connection actor state, lane cell, stop token, latch, queue, or private
  adapter field is named or reached.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `client-h2-duplex-receive-cancellation-retains-frames`: a fixed set of concurrent `.duplex`
    POST streams on one public `Standalone` connection; each stream's request body source offers
    one gated non-empty piece per round (`bodyChunk` wake) while the peer answers each client
    DATA frame with one contiguous response burst (`HEADERS 200` once, then response DATA
    chunks, with `END_STREAM` on the final burst). The ordering is explicit rather than
    timing-based: stream 0's round-0 response burst is written while a harness-clock-scheduled
    owner-lane gate body pulls its first piece through the public handle, and the other streams
    start only after that burst. Each stream's `next?` must return exactly the
    scripted response DATA pieces in wire order as `some (.piece (.data bytes))`, `await` must
    return status 200, version major 2, exact headers and exact concatenated body octets, and
    the peer must observe each request HEADERS path, the concatenated request DATA equal to the
    scripted body pieces, END_STREAM, and no client `RST_STREAM`.
  * `client-h2-duplex-receive-intact-burst-control`: a bodyless GET on a fresh public
    `Standalone` connection to the same check peer, whose response is the same scripted shape
    sent as one intact burst with no concurrent request-body offers; the handle's `next?`
    returns every scripted DATA piece in order, `await` returns the exact 200/major-2 response,
    and the peer validates its request HEADERS and observes no client `RST_STREAM`.

  Run from `packages/transport-leanin`:
    lake build transport-leanin-client-h2-duplex-receive-contract &&
    lake exe transport-leanin-client-h2-duplex-receive-contract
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

namespace ClientH2DuplexReceiveContract

/-! ## Fixed scenario shape -/

def scenarioId : String := "client-h2-duplex-receive-cancellation-retains-frames"
def controlId : String := "client-h2-duplex-receive-intact-burst-control"

def streamCount : Nat := 8
def roundsPerStream : Nat := 24
def chunksPerRound : Nat := 1
def chunkSize : Nat := 300
def pieceSize : Nat := 128
def totalChunks : Nat := roundsPerStream * chunksPerRound

/-! ## Reporting and value helpers -/

def describeBytes (bytes : ByteArray) : String :=
  if bytes.size <= 24 then
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"
  else
    let head := (bytes.extract 0 8).toList.map fun b => toString b.toNat
    s!"<{bytes.size} octets: {String.intercalate " " head} ...>"

def headerPairs (headers : Array Header) : List (String × String) :=
  headers.toList.map fun header => (header.name, header.value)

def headersEqual (expected : List (String × String))
    (actual : Array Header) : Bool :=
  headerPairs actual == expected

def bytesEqual (expected actual : ByteArray) : Bool :=
  expected.toList == actual.toList

def concatBytes (chunks : Array ByteArray) : ByteArray :=
  chunks.foldl (fun acc chunk => acc ++ chunk) ByteArray.empty

def patternBytes (size start : Nat) : ByteArray :=
  ByteArray.mk ((Array.range size).map fun offset =>
    UInt8.ofNat ((start + offset) % 251))

def requestBodyPiece (streamIndex pieceIndex : Nat) : ByteArray :=
  patternBytes pieceSize ((streamIndex * 17 + pieceIndex * 3 + 1) % 251)

def responseChunk (streamIndex chunkIndex : Nat) : ByteArray :=
  patternBytes chunkSize ((streamIndex * 53 + chunkIndex * 29 + 101) % 251)

def controlChunk (chunkIndex : Nat) : ByteArray :=
  patternBytes chunkSize ((chunkIndex * 31 + 7) % 251)

def duplexResponseHeaders (streamIndex : Nat) : Array (String × String) :=
  #[("content-type", "application/octet-stream"),
    ("x-stream-id", s!"duplex-{streamIndex}")]

def controlResponseHeaders : Array (String × String) :=
  #[("content-type", "application/octet-stream"), ("x-stream-id", "control")]

def requestBodyPieces (streamIndex : Nat) : Array ByteArray :=
  (Array.range roundsPerStream).map fun pieceIndex =>
    requestBodyPiece streamIndex pieceIndex

def responsePieces (streamIndex : Nat) : Array ByteArray :=
  (Array.range totalChunks).map fun chunkIndex =>
    responseChunk streamIndex chunkIndex

def controlPieces : Array ByteArray :=
  (Array.range totalChunks).map controlChunk

def piecesEqual (expected actual : Array ByteArray) : Bool :=
  actual.size == expected.size &&
    (expected.toList.zip actual.toList).all fun pair =>
      bytesEqual pair.1 pair.2

def describePieces (pieces : Array ByteArray) : String :=
  reprStr (pieces.toList.map describeBytes)

def describeStreamEvent? : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.head response) =>
      s!"head(status={response.status.code}, version={response.version.major})"
  | some (.data bytes) => s!"data({describeBytes bytes})"
  | some (.trailers fields) => s!"trailers({reprStr (headerPairs fields)})"
  | some .end => "end"
  | some (.piece (.data bytes)) => s!"piece.data({describeBytes bytes})"
  | some (.piece (.trailers fields)) =>
      s!"piece.trailers({reprStr (headerPairs fields)})"
  | some (.message bytes) => s!"message({describeBytes bytes})"

def describeStreamFailure
    (failure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) : String :=
  reprStr failure

def expectResponse (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      Response) : List String :=
  match outcome with
  | .error failure =>
      [s!"{label}: await expected status {expectedStatus}, got error {describeStreamFailure failure}"]
  | .ok response =>
      (if response.version.major != 2 then
        [s!"{label}: expected HTTP/2 response version major 2, got {response.version.major}"]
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
      ++ (if !response.trailers.isEmpty then
          [s!"{label}: expected no trailers, got {reprStr (headerPairs response.trailers)}"]
         else [])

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

/-! ## Blocking gates and client-executor signals -/

/-- A one-shot blocking IO gate (mutex + condition variable). The body source, the peer handler
and the due-timer fire block on it until another actor releases it; no poll or sleep is used. -/
structure BlockGate where
  released : Std.Mutex Bool
  cv : Std.Condvar

def BlockGate.new : IO BlockGate := do
  pure { released := ← Std.Mutex.new (false : Bool), cv := ← Std.Condvar.new }

def BlockGate.release (gate : BlockGate) : IO Unit := do
  gate.released.atomically do
    set true
  gate.cv.notifyAll

def BlockGate.wait (gate : BlockGate) : IO Unit :=
  gate.released.atomicallyOnce gate.cv
    (pred := do return (← get))
    (k := do pure ())

/-! ## Join cells, signals, readiness, close records -/

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

/-- A one-shot signal the check resolves through the client executor's push or, from the carrier
timer fire, through a synchronous inline-fire push. -/
structure Signal where
  cell : LeanIn.Task.Join Unit

def Signal.new : IO Signal := do
  pure ⟨← LeanIn.Task.Join.new (α := Unit)⟩

def Signal.resolve (signal : Signal) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  LeanIn.Task.Join.resolveFirst signal.cell push ()

def Signal.await (signal : Signal) : LeanIn.Task.Async Unit :=
  awaitJoinCell signal.cell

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

def H2ConnCtx.sendBatch (ctx : H2ConnCtx) (frames : Array Http.H2.Codec.Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let mut bytes := ByteArray.empty
  for frame in frames do
    match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
    | .error error =>
        throw (IO.userError s!"h2 peer batch encode failed: {reprStr error}")
    | .ok encoded => bytes := bytes ++ encoded
  if !bytes.isEmpty then do
    let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
    for frame in frames do
      ioAsync (ctx.recordFrame "server" frame)
  else pure ()

def headersFrame (streamId : UInt32) (extra : Array (String × String))
    (endStream : Bool := false) (status : String := "200") :
    Http.H2.Codec.Frame :=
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
  { frameType := .headers
    flags := flags
    streamId := streamId
    payload := block }

def dataFrame (streamId : UInt32) (bytes : ByteArray)
    (endStream : Bool := false) : Http.H2.Codec.Frame :=
  { frameType := .data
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
      pure { port := port, shared := shared, stopCell := stopCell, thread := thread,
             stopped := stopped }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the check-owned h2c peer failed to start: {detail}")

def H2Peer.acceptsCount (peer : H2Peer) : IO Nat :=
  peer.shared.accepts.atomically do pure (← get)

def H2Peer.framesSnapshot (peer : H2Peer) : IO (Array H2FrameRecord) :=
  peer.shared.frames.atomically do pure (← get).reverse.toArray

def H2Peer.failureText? (peer : H2Peer) : IO (Option String) :=
  peer.shared.failure.atomically do pure (← get)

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

/-! ## Scenario peer state and behavior -/

structure DuplexChannel where
  index : Nat
  startGate : BlockGate
  gates : Array BlockGate

structure DuplexPeerState where
  streams : List (UInt32 × Nat) := []
  rounds : Array Nat := (Array.range streamCount).map fun _ => 0
  ended : Array Bool := (Array.range streamCount).map fun _ => false
  controlStream? : Option UInt32 := none

def parseStreamIndex? (path : String) : Option Nat :=
  match path.splitOn "/" with
  | ["", "duplex", index] => index.toNat?
  | _ => none

def duplexResponseHeadersList (streamIndex : Nat) : List (String × String) :=
  (duplexResponseHeaders streamIndex).toList

def duplexBurstFrames (streamIndex : Nat) (streamId : UInt32) (round : Nat) :
    Array Http.H2.Codec.Frame :=
  let head :=
    if round == 0 then
      #[headersFrame streamId (duplexResponseHeaders streamIndex) false "200"]
    else #[]
  let chunks := (Array.range chunksPerRound).map fun chunkOffset =>
    let chunkIndex := round * chunksPerRound + chunkOffset
    let finalChunk := round + 1 == roundsPerStream && chunkOffset + 1 == chunksPerRound
    dataFrame streamId (responseChunk streamIndex chunkIndex) finalChunk
  head ++ chunks

def controlBurstFrames (streamId : UInt32) : Array Http.H2.Codec.Frame :=
  let head := #[headersFrame streamId controlResponseHeaders false "200"]
  let chunks := (Array.range totalChunks).map fun chunkIndex =>
    dataFrame streamId (controlChunk chunkIndex) (chunkIndex + 1 == totalChunks)
  head ++ chunks

def duplexBehavior (data0Seen : Signal) (peerSendGate burstWritten : BlockGate)
    (state : Std.Mutex DuplexPeerState)
    (channels : Array DuplexChannel) : H2Behavior := {
  onFrame := fun ctx frame record => do
    match record.kind, record.path? with
    | "HEADERS", some "/control" => do
        let _ ← ctx.sendBatch (controlBurstFrames frame.streamId)
        let _ ← try LeanIn.Runtime.Conn.shutdown ctx.conn ctx.hooks catch _ => pure ()
        ioAsync (state.atomically do
          let st ← get
          set { st with controlStream? := some frame.streamId })
        pure true
    | "HEADERS", some path =>
        match parseStreamIndex? path with
        | some index =>
            if index >= channels.size then do
              ioAsync (ctx.shared.recordFailure
                s!"h2 peer connection {ctx.connId}: HEADERS path {path} is out of range")
              pure true
            else do
              ioAsync (state.atomically do
                let st ← get
                set { st with streams := st.streams ++ [(frame.streamId, index)] })
              pure true
        | none => do
            ioAsync (ctx.shared.recordFailure
              s!"h2 peer connection {ctx.connId}: unexpected HEADERS path {path}")
            pure true
    | "DATA", _ => do
        let st ← ioAsync (state.atomically do pure (← get))
        match st.streams.find? (fun entry => entry.1 == frame.streamId) with
        | none => do
            ioAsync (ctx.shared.recordFailure
              s!"h2 peer connection {ctx.connId}: DATA for unknown stream {frame.streamId}")
            pure true
        | some (_, index) => do
            if record.payload.isEmpty then do
              let allEnded ← ioAsync (state.atomically do
                let cur ← get
                let ended := if record.endStream then cur.ended.set! index true else cur.ended
                set { cur with ended := ended }
                pure (ended.all fun done => done))
              if record.endStream && allEnded then do
                let _ ← try LeanIn.Runtime.Conn.shutdown ctx.conn ctx.hooks catch _ => pure ()
                pure true
              else pure true
            else do
              let round ← ioAsync (state.atomically do
                let cur ← get
                let round := cur.rounds[index]!
                let rounds := cur.rounds.set! index (round + 1)
                let ended := if record.endStream then cur.ended.set! index true else cur.ended
                set { cur with rounds := rounds, ended := ended }
                pure round)
              if round >= roundsPerStream then do
                ioAsync (ctx.shared.recordFailure
                  s!"h2 peer connection {ctx.connId}: stream {frame.streamId} sent more request DATA than {roundsPerStream} rounds")
                pure true
              else do
                if index == 0 && round == 0 then do
                  let _ ← ioAsync (Signal.resolve data0Seen ctx.shared.clientPush)
                  let _ ← ioAsync (peerSendGate.wait)
                  let _ ← ctx.sendBatch (duplexBurstFrames index frame.streamId round)
                  let _ ← ioAsync (burstWritten.release)
                  for channel in channels do
                    if channel.index != 0 then
                      ioAsync (channel.startGate.release)
                else
                  let _ ← ctx.sendBatch (duplexBurstFrames index frame.streamId round)
                if round + 1 < roundsPerStream then
                  match channels[index]? with
                  | some channel =>
                      match channel.gates[round]? with
                      | some gate => ioAsync (gate.release)
                      | none => pure ()
                  | none => pure ()
                else pure ()
                let allEnded ← ioAsync (state.atomically do
                  let cur ← get
                  pure (cur.ended.all fun done => done))
                if record.endStream && allEnded then do
                  let _ ← try LeanIn.Runtime.Conn.shutdown ctx.conn ctx.hooks catch _ => pure ()
                  pure true
                else pure true
    | _, _ => pure true }

/-! ## Executor, config and stream helpers -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls × LeanIn.Runtime.Clock × LeanIn.Runtime.HarnessClock) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  let controls := TransportLeanin.Controls.withoutStop hooks clock
  pure (controls, clock, hc)

/-- Run a `Task.Async` computation as pinned work on the current owner lane. -/
def pinnedAsync {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync action))

/-- Fire a delivered waiter item synchronously on the thread resolving the cell. -/
def inlineFirePush : LeanIn.Task.Item → BaseIO Unit := fun item => do
  let _ ← EIO.toBaseIO (show IO Unit from item.fireWith 0)
  pure ()

def makeStandaloneConfig (port : Nat) : IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError "the loopback URL has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := .negotiate
          maxBodyBytes := 65536 }
        maxConnections := 1
        pendingLimit := 64 }

def getRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def duplexBodySource (channel : DuplexChannel) : BodySource :=
  { length := some (roundsPerStream * pieceSize)
    openReader := do
      let indexRef ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← indexRef.get
        if index >= roundsPerStream then
          pure .end
        else do
          if index == 0 then
            channel.startGate.wait
          else
            match channel.gates[index - 1]? with
            | some gate => gate.wait
            | none => pure ()
          indexRef.set (index + 1)
          pure (.piece (requestBodyPiece channel.index index)) } }

def duplexRequest (port : Nat) (streamIndex : Nat)
    (channel : DuplexChannel) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port,
             path := s!"/duplex/{streamIndex}" }
    bodySource := some (duplexBodySource channel) }

partial def collectPieces (label : String) (handle : StreamHandle)
    (acc : Array ByteArray) :
    LeanIn.Task.Async (Except String (Array ByteArray)) := do
  match ← StreamHandle.next? handle with
  | .ok none => pure (.ok acc)
  | .ok (some (.piece (.data bytes))) => collectPieces label handle (acc.push bytes)
  | .ok event =>
      pure (.error s!"{label}: unexpected next? event {describeStreamEvent? event}")
  | .error failure =>
      pure (.error s!"{label}: next? failed: {describeStreamFailure failure}")

def consumeStreamFrom (label : String) (handle : StreamHandle)
    (expectedPieces : Array ByteArray) (expectedStatus : Nat)
    (expectedHeaders : List (String × String))
    (initialPieces : Array ByteArray) (initialFailures : List String)
    (collectMore : Bool) :
    LeanIn.Task.Async (List String) := do
  let collected ←
    if collectMore then collectPieces label handle initialPieces
    else pure (Except.ok initialPieces)
  match collected with
  | .error detail => pure (initialFailures ++ [detail])
  | .ok pieces => do
      let awaitOut ← StreamHandle.await handle
      let pieceFailures :=
        if piecesEqual expectedPieces pieces then []
        else
          [s!"{label}: expected response pieces of sizes {reprStr (expectedPieces.toList.map fun p => p.size)}, got {pieces.size} pieces of sizes {reprStr (pieces.toList.map fun p => p.size)} (expected first {match expectedPieces[0]? with | some p => describeBytes p | none => "none"}, got {match pieces[0]? with | some p => describeBytes p | none => "none"})"]
      pure (initialFailures ++ pieceFailures
        ++ expectResponse label expectedStatus expectedHeaders
            (concatBytes expectedPieces) awaitOut)

def consumeStream (label : String) (handle : StreamHandle)
    (expectedPieces : Array ByteArray) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) :
    LeanIn.Task.Async (List String) :=
  consumeStreamFrom label handle expectedPieces expectedStatus expectedHeaders #[] [] true

partial def openDuplexStreams (standalone : Standalone) (port : Nat)
    (channels : Array DuplexChannel) (streamIndex : Nat)
    (handles : Array (Option StreamHandle)) (failures : List String) :
    LeanIn.Task.Async (Array (Option StreamHandle) × List String) := do
  if streamIndex >= streamCount then
    pure (handles, failures)
  else do
    match channels[streamIndex]? with
    | none =>
        openDuplexStreams standalone port channels (streamIndex + 1) (handles.push none)
          (failures ++
            [s!"{scenarioId} stream {streamIndex}: no channel was configured for this stream"])
    | some channel =>
        match ← Standalone.openStream standalone
            (duplexRequest port streamIndex channel) .duplex with
        | .error failure =>
            openDuplexStreams standalone port channels (streamIndex + 1) (handles.push none)
              (failures ++
                [s!"{scenarioId} stream {streamIndex}: openStream failed: {describeStreamFailure failure}"])
        | .ok handle =>
            openDuplexStreams standalone port channels (streamIndex + 1)
              (handles.push (some handle)) failures

partial def spawnConsumers (handles : Array (Option StreamHandle)) (streamIndex : Nat)
    (stream0Pieces : Array ByteArray) (stream0Failures : List String)
    (stream0CollectMore : Bool)
    (tasks : Array (LeanIn.Task.Task (List String))) :
    LeanIn.Task.Async (Array (LeanIn.Task.Task (List String))) := do
  if streamIndex >= streamCount then
    pure tasks
  else do
    match handles[streamIndex]? with
    | none =>
        spawnConsumers handles (streamIndex + 1) stream0Pieces stream0Failures
          stream0CollectMore tasks
    | some none =>
        spawnConsumers handles (streamIndex + 1) stream0Pieces stream0Failures
          stream0CollectMore tasks
    | some (some handle) => do
        let task ← LeanIn.Task.Async.spawn
          (if streamIndex == 0 then
             consumeStreamFrom s!"{scenarioId} stream 0" handle
               (responsePieces 0) 200 (duplexResponseHeadersList 0)
               stream0Pieces stream0Failures stream0CollectMore
           else
             consumeStream s!"{scenarioId} stream {streamIndex}" handle
               (responsePieces streamIndex) 200
               (duplexResponseHeadersList streamIndex))
        spawnConsumers handles (streamIndex + 1) stream0Pieces stream0Failures
          stream0CollectMore (tasks.push task)

partial def awaitConsumers (tasks : Array (LeanIn.Task.Task (List String)))
    (index : Nat) (failures : List String) : LeanIn.Task.Async (List String) := do
  if index >= tasks.size then
    pure failures
  else do
    match tasks[index]? with
    | none => pure failures
    | some task => do
        let current ← LeanIn.Task.Async.await task
        awaitConsumers tasks (index + 1) (failures ++ current)

def runControlRow (standalone : Standalone) (port : Nat) :
    LeanIn.Task.Async (List String) := do
  match ← Standalone.openStream standalone (getRequest port "/control") .duplex with
  | .error failure =>
      pure [s!"{controlId}: openStream failed: {describeStreamFailure failure}"]
  | .ok handle =>
      consumeStream controlId handle controlPieces 200 controlResponseHeaders.toList

def gateBodyFor (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (gateReady gateSignal : Signal) (handle0 : StreamHandle) :
    LeanIn.Runtime.Pinned
      (Except (Http.Session.StreamPolicyFailure Error)
        (Option Http.Session.StreamEvent)) := do
  LeanIn.Runtime.Pinned.liftIO (Signal.resolve gateReady clientPush)
  let _ ← pinnedAsync (Signal.await gateSignal)
  pinnedAsync (StreamHandle.next? handle0)

def timerFire (peerSendGate burstWritten : BlockGate) (gateSignal : Signal) : IO Unit := do
  peerSendGate.release
  burstWritten.wait
  let _ ← LeanIn.Task.Join.resolveFirst? gateSignal.cell inlineFirePush ()
  pure ()

def releaseStartGates (channels : Array DuplexChannel) : IO Unit := do
  for channel in channels do
    channel.startGate.release

def runStressRow (e : CheckExecutor) (clock : LeanIn.Runtime.Clock)
    (hc : LeanIn.Runtime.HarnessClock) (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (standalone : Standalone) (port : Nat) (channels : Array DuplexChannel)
    (data0Seen : Signal) (peerSendGate burstWritten : BlockGate) :
    LeanIn.Task.Async (List String) := do
  let (handles, openFailures) ← openDuplexStreams standalone port channels 0 #[] []
  let handle0? : Option StreamHandle :=
    match handles[0]? with
    | some (some handle) => some handle
    | _ => none
  match handle0?, channels[0]? with
  | none, _ =>
      let _ ← LeanIn.Task.Async.ofIO (releaseStartGates channels)
      pure (openFailures ++ [s!"{scenarioId} stream 0: no opened handle for the gate body"])
  | some _, none =>
      let _ ← LeanIn.Task.Async.ofIO (releaseStartGates channels)
      pure (openFailures ++ [s!"{scenarioId} stream 0: no channel configured"])
  | some handle0, some channel0 => do
      let _ ← LeanIn.Task.Async.ofIO channel0.startGate.release
      let _ ← Signal.await data0Seen
      let gateReady ← LeanIn.Task.Async.ofIO Signal.new
      let gateSignal ← LeanIn.Task.Async.ofIO Signal.new
      match ← LeanIn.Runtime.Pinned.startOn e 0
          (gateBodyFor clientPush gateReady gateSignal handle0) with
      | .error refusal =>
          let _ ← LeanIn.Task.Async.ofIO (releaseStartGates channels)
          pure (openFailures ++
            [s!"{scenarioId} stream 0: Pinned.startOn refused: {reprStr refusal}"])
      | .ok entry => do
          let _ ← Signal.await gateReady
          let timerToken ← LeanIn.Task.Async.ofIO LeanIn.Task.Cancel.new
          let _retire ← LeanIn.Task.Async.ofIO
            (clock.scheduleCancel (Std.Time.Millisecond.Offset.ofNat 1000)
              timerToken (timerFire peerSendGate burstWritten gateSignal) (pure () : IO Unit))
          let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.advance hc)
          let settlement ← LeanIn.Runtime.PinnedEntry.await entry
          let (initialPieces, initialFailures, collectMore) :
              Array ByteArray × List String × Bool :=
            match settlement with
            | .completed (.ok (some (.piece (.data bytes)))) => (#[bytes], [], true)
            | .completed (.ok none) => (#[], [], true)
            | .completed (.ok (some event)) =>
                (#[], [s!"{scenarioId} stream 0: gate next? returned unexpected event {describeStreamEvent? event}"], true)
            | .completed (.error failure) =>
                (#[], [s!"{scenarioId} stream 0: gate next? failed: {describeStreamFailure failure}"], false)
            | .failed cause =>
                (#[], [s!"{scenarioId} stream 0: gate entry failed: {cause}"], false)
            | .cancelled cause =>
                (#[], [s!"{scenarioId} stream 0: gate entry cancelled: {cause}"], false)
            | .laneStopped =>
                (#[], [s!"{scenarioId} stream 0: gate entry settled laneStopped"], false)
          let tasks ← spawnConsumers handles 0 initialPieces initialFailures
            collectMore #[]
          let consumerFailures ← awaitConsumers tasks 0 []
          pure (openFailures ++ consumerFailures)

def closeStandalone (label : String) (standalone : Standalone) :
    LeanIn.Task.Async (List String) := do
  match ← Standalone.close standalone with
  | .ok none => pure []
  | .ok (some error) =>
      pure [s!"{label}: Standalone.close returned some error {reprStr error}"]
  | .error error =>
      pure [s!"{label}: Standalone.close returned error {reprStr error}"]

def releaseAllGates (channels : Array DuplexChannel) : IO Unit := do
  for channel in channels do
    channel.startGate.release
    for gate in channel.gates do
      gate.release

/-! ## Frame validation -/

def connIdForPath? (frames : Array H2FrameRecord) (path : String) : Option Nat :=
  match frames.find? (fun frame =>
      frame.direction == "client" && frame.kind == "HEADERS" && frame.path? == some path) with
  | some frame => some frame.connId
  | none => none

def clientStreamIdForPath? (frames : Array H2FrameRecord) (path : String) :
    Option UInt32 :=
  match frames.find? (fun frame =>
      frame.direction == "client" && frame.kind == "HEADERS" && frame.path? == some path) with
  | some frame => some frame.streamId
  | none => none

def clientFramesForStream (frames : Array H2FrameRecord) (streamId : UInt32) :
    List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.streamId == streamId

def clientHeaderFramesForPath (frames : Array H2FrameRecord) (path : String) :
    List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.kind == "HEADERS" && frame.path? == some path

def clientDataFramesForStream (frames : Array H2FrameRecord) (streamId : UInt32) :
    List H2FrameRecord :=
  clientFramesForStream frames streamId |>.filter fun frame => frame.kind == "DATA"

def clientRstFrames (frames : Array H2FrameRecord) : List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.kind == "RST_STREAM"

def clientGoAwayFrames (frames : Array H2FrameRecord) : List H2FrameRecord :=
  frames.toList.filter fun frame =>
    frame.direction == "client" && frame.kind == "GOAWAY"

def validateControlFrames (frames : Array H2FrameRecord) : List String :=
  let path := "/control"
  match connIdForPath? frames path with
  | none => [s!"{controlId}: peer recorded no client HEADERS for {path}"]
  | some connId =>
      let connFrames := frames.toList.filter fun frame =>
        frame.direction == "client" && frame.connId == connId
      let headerFrames := clientHeaderFramesForPath frames path
      (if headerFrames.length != 1 then
        [s!"{controlId}: expected one client HEADERS for {path}, got {headerFrames.length}"]
       else [])
      ++ (match headerFrames with
          | [headers] =>
              if !headers.endStream then
                [s!"{controlId}: client GET HEADERS for {path} lacked END_STREAM"]
              else []
          | _ => [])
      ++ (if connFrames.any (fun frame => frame.kind == "DATA") then
            [s!"{controlId}: client sent DATA on the bodyless control connection"]
          else [])
      ++ (if connFrames.any (fun frame => frame.kind == "RST_STREAM") then
            [s!"{controlId}: client sent RST_STREAM on the control connection"]
          else [])
      ++ (if connFrames.any (fun frame => frame.kind == "GOAWAY") then
            [s!"{controlId}: client sent GOAWAY on the control connection"]
          else [])

def stressStreamFrameFailures (frames : Array H2FrameRecord) (streamIndex : Nat) :
    List String :=
  let path := s!"/duplex/{streamIndex}"
  match clientStreamIdForPath? frames path with
  | none =>
      [s!"{scenarioId} stream {streamIndex}: peer recorded no client HEADERS for {path}"]
  | some streamId =>
      let headerFrames := clientHeaderFramesForPath frames path
      let dataFrames := clientDataFramesForStream frames streamId
      let requestBody := concatBytes (dataFrames.map fun frame => frame.payload).toArray
      let expectedBody := concatBytes (requestBodyPieces streamIndex)
      (if headerFrames.length != 1 then
        [s!"{scenarioId} stream {streamIndex}: expected one client HEADERS for {path}, got {headerFrames.length}"]
       else [])
      ++ (match headerFrames with
          | [headers] =>
              if headers.endStream then
                [s!"{scenarioId} stream {streamIndex}: duplex request HEADERS carried END_STREAM"]
              else []
          | _ => [])
      ++ (if !bytesEqual expectedBody requestBody then
            [s!"{scenarioId} stream {streamIndex}: expected request body {describeBytes expectedBody}, peer observed {describeBytes requestBody}"]
          else [])
      ++ (if !dataFrames.any (fun frame => frame.endStream) then
            [s!"{scenarioId} stream {streamIndex}: peer observed no request END_STREAM"]
          else [])

def validateStressFrames (frames : Array H2FrameRecord) : List String :=
  let rstFrames := clientRstFrames frames
  let goAwayFrames := clientGoAwayFrames frames
  let baseFailures :=
    (if rstFrames.isEmpty then []
     else [s!"{scenarioId}: peer observed client RST_STREAM frames {reprStr (rstFrames.map fun f => (f.streamId, f.errorCode?))}"])
    ++ (if goAwayFrames.isEmpty then []
        else [s!"{scenarioId}: peer observed client GOAWAY frames {reprStr (goAwayFrames.map fun f => (f.streamId, f.errorCode?))}"])
  let streamFailures :=
    (List.range streamCount).flatMap fun streamIndex =>
      stressStreamFrameFailures frames streamIndex
  let connIds :=
    ((List.range streamCount).filterMap fun streamIndex =>
      connIdForPath? frames s!"/duplex/{streamIndex}").eraseDups
  baseFailures ++ streamFailures
    ++ (if connIds.length == 1 then []
        else [s!"{scenarioId}: expected the duplex streams to share one connection, observed {connIds.length} connections"])

/-! ## Driver and entry point -/

def runContract : IO (List String × List String) := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let (controls, clock, hc) ← freshControlsIO e
  let clientPush := LeanIn.Runtime.sharedPush e
  let channels ← do
    let mut built : Array DuplexChannel := #[]
    for index in [:streamCount] do
      let startGate ← BlockGate.new
      let gates ← do
        let mut builtGates : Array BlockGate := #[]
        for _ in [:roundsPerStream - 1] do
          builtGates := builtGates.push (← BlockGate.new)
        pure builtGates
      built := built.push { index := index, startGate := startGate, gates := gates }
    pure built
  let data0Seen ← Signal.new
  let peerSendGate ← BlockGate.new
  let burstWritten ← BlockGate.new
  let peerState ← Std.Mutex.new ({} : DuplexPeerState)
  let behavior := duplexBehavior data0Seen peerSendGate burstWritten peerState channels
  let peer? ←
    try pure (some (← startH2Peer clientPush behavior))
    catch _ => pure (none : Option H2Peer)
  match peer? with
  | none =>
      pure ([s!"{controlId}: starting the check-owned h2c peer failed"],
            [s!"{scenarioId}: starting the check-owned h2c peer failed"])
  | some peer => do
      let controlRef ← Std.Mutex.new ([] : List String)
      let stressRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async Unit := do
        let config ← makeStandaloneConfig peer.port
        let controlFailures ← (do
          match ← Standalone.new e config controls with
          | .error error =>
              pure [s!"{controlId}: Standalone.new failed: {reprStr error}"]
          | .ok standalone => do
              let failures ← runControlRow standalone peer.port
              let closeFailures ← closeStandalone controlId standalone
              pure (failures ++ closeFailures))
        let _ ← LeanIn.Task.Async.ofIO (controlRef.atomically do
          set controlFailures)
        let stressFailures ← (do
          match ← Standalone.new e config controls with
          | .error error =>
              pure [s!"{scenarioId}: Standalone.new failed: {reprStr error}"]
          | .ok standalone => do
              let failures ← runStressRow e clock hc clientPush standalone peer.port
                channels data0Seen peerSendGate burstWritten
              let closeFailures ← closeStandalone scenarioId standalone
              pure (failures ++ closeFailures))
        let _ ← LeanIn.Task.Async.ofIO (stressRef.atomically do
          set stressFailures)
      let driverOutcome ←
        try
          let _ ← LeanIn.Runtime.runCarriers e 1 driver
          pure (none : Option String)
        catch error => pure (some (toString error))
      releaseAllGates channels
      let controlFailures ← controlRef.atomically do pure (← get)
      let stressFailures ← stressRef.atomically do pure (← get)
      let driverFailures :=
        match driverOutcome with
        | some detail => [s!"the driver threw: {detail}"]
        | none => []
      let stopOutcome ←
        try peer.stop
        catch _ => pure (.error (.userError "the h2c peer stop failed"))
      let peerFailure? ← peer.failureText?
      let frames ← peer.framesSnapshot
      let accepts ← peer.acceptsCount
      let teardownFailures :=
        (match stopOutcome with
         | .error error => [s!"the h2c peer failed during teardown: {error}"]
         | .ok () => [])
        ++ (match peerFailure? with
            | some detail => [s!"the h2c peer recorded a failure: {detail}"]
            | none => [])
        ++ (if accepts == 2 then []
            else [s!"expected 2 accepted connections (control and duplex), got {accepts}"])
      let controlFrameFailures := validateControlFrames frames
      let stressFrameFailures := validateStressFrames frames
      pure (controlFailures ++ driverFailures ++ controlFrameFailures ++ teardownFailures,
            stressFailures ++ driverFailures ++ stressFrameFailures ++ teardownFailures)

end ClientH2DuplexReceiveContract

def main : IO UInt32 := do
  let (controlFailures, stressFailures) ← ClientH2DuplexReceiveContract.runContract
  let controlOk ← ClientH2DuplexReceiveContract.finishRow
    ClientH2DuplexReceiveContract.controlId controlFailures
  let stressOk ← ClientH2DuplexReceiveContract.finishRow
    ClientH2DuplexReceiveContract.scenarioId stressFailures
  pure (if controlOk && stressOk then 0 else 1)

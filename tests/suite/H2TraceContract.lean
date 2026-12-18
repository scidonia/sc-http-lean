/-
  The HTTP/2 route real-execution trace contract.

  The actor is this contract executable driving the public `HttpServerLeanin.serveH2` route with
  `H2Options` dispatch selections, a check-owned raw HTTP/2 client built on the public codec, and
  check-owned scripted handlers, gates, signal latches and failure callback register. The recorded
  boundaries are the client-observed wire outcomes, the scripted handlers' entry, body-pull and
  completion records, and the `H2Failure` callback register. The mailbox-internal offer and wake
  ordering, the cursor-internal state transitions and the route-internal task-spawn ordering are
  private and not observed.

  The reference traces are the paired projections recorded from a real execution of the base
  (hand-CPS) H2 bytes with the same fixture bytes; the live traces are recorded from the migrated
  bytes' execution. `tracePair` must report each live trace paired with its frozen reference trace,
  with `firstDivergence = none`, and a deliberately diverged constructed control must still be
  rejected at its constructed event. The stage instrument stays dormant because no
  `H2_STAGE_INSTRUMENT` is set.

  `--emit-trace` runs the same four recording fixtures and prints the live traces, so the reference
  traces can be captured from an isolated base copy.
-/
import TracePair
import SuiteReport
import Http.H2
import Http.Server
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex

open Http
open HttpServerLeanin
open SuiteReport

namespace H2TraceContract

/-! ## Recording fixtures -/

structure Recorder where
  log : IO.Ref (Array TracePair.Event)
  form : TracePair.Form

def Recorder.new (form : TracePair.Form) : IO Recorder := do
  let log ← IO.mkRef (#[] : Array TracePair.Event)
  pure { log, form }

def Recorder.emit (recorder : Recorder) (kind : TracePair.EventKind)
    (seam subject outcome : String := "") : IO Unit :=
  recorder.log.modify fun events =>
    events.push { form := recorder.form, kind, seam, subject, outcome }

def Recorder.snapshot (recorder : Recorder) (surface : String) :
    IO TracePair.Trace := do
  let events ← recorder.log.get
  pure { surface, events := events.toList }

/-- A one-shot latch over a bounded channel: closing it releases any waiter, and a waiter that
arrives after the close returns immediately. Used for handler-entry signals and handler gates. -/
structure Gate where
  channel : LeanIn.Task.Sync.Channel Unit

def Gate.new : IO Gate := do
  let channel ← LeanIn.Task.Sync.Channel.new Unit 1
  pure { channel := channel }

def Gate.close (gate : Gate) : IO Unit :=
  LeanIn.Task.Sync.Channel.close gate.channel

def Gate.wait (gate : Gate) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv gate.channel)
  pure ()

def eio {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  monadLift action

/-! ## Raw HTTP/2 client over the public codec -/

abbrev Frame := Http.H2.Codec.Frame

def encodeFrame (frame : Frame) : Except String ByteArray :=
  match Http.H2.Codec.encode frame with
  | .ok bytes => .ok bytes
  | .error error => .error s!"cannot encode a check frame: {reprStr error}"

def encodeFrames (frames : Array Frame) : Except String ByteArray := do
  let mut out := ByteArray.empty
  for frame in frames do
    out := out ++ (← encodeFrame frame)
  return out

def u32Bytes (n : UInt32) : ByteArray :=
  ByteArray.mk #[(n >>> 24).toUInt8, (n >>> 16).toUInt8, (n >>> 8).toUInt8, n.toUInt8]

def headerField (name value : String) : Http.H2.Codec.Hpack.HeaderField :=
  ⟨name.toUTF8, value.toUTF8⟩

def encodeHeaderBlock (fields : Array Http.H2.Codec.Hpack.HeaderField) : ByteArray :=
  (Http.H2.Codec.Hpack.encodeHeaderList fields Http.H2.Codec.Hpack.DynamicTable.empty
    .withoutIndexing false).1

def headersFrame (streamId : UInt32) (fields : Array Http.H2.Codec.Hpack.HeaderField)
    (endStream : Bool := false) : Frame :=
  let flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
    (if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none)
  { frameType := .headers, flags := flags, streamId := streamId,
    payload := encodeHeaderBlock fields }

def requestFields (method scheme authority path : String) :
    Array Http.H2.Codec.Hpack.HeaderField :=
  #[headerField ":method" method, headerField ":scheme" scheme,
    headerField ":authority" authority, headerField ":path" path]

def requestFrame (streamId : UInt32) (method path : String) (endStream : Bool) : Frame :=
  headersFrame streamId
    (requestFields method "http" "h2.trace" path) endStream

def dataFrame (streamId : UInt32) (bytes : ByteArray) (endStream : Bool := false)
    (padLength : Option Nat := none) : Frame :=
  match padLength with
  | none =>
    { frameType := .data,
      flags := if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none,
      streamId := streamId, payload := bytes }
  | some pad =>
    let padding := ByteArray.mk (Array.replicate pad (0 : UInt8))
    let payload := ByteArray.mk #[pad.toUInt8] ++ bytes ++ padding
    let flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.padded
      (if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none)
    { frameType := .data, flags := flags, streamId := streamId, payload := payload }

def settingsFrame (settings : Array Http.H2.Codec.Settings.Setting) : Except String Frame :=
  match Http.H2.Codec.Settings.frame settings with
  | .ok frame => .ok frame
  | .error error => .error s!"cannot encode check SETTINGS: {reprStr error}"

def clientHandshakeBytes (settings : Array Http.H2.Codec.Settings.Setting) :
    Except String ByteArray := do
  let frame ← settingsFrame settings
  let bytes ← encodeFrame frame
  return Http.H2.connectionPreface ++ bytes

def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

def responseOf (statusCode : Nat) (body : ByteArray) : Http.Server.Response :=
  { status := { code := statusCode }, headers := #[], body := some (finiteSource body) }

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

structure PeerClient where
  sock : LeanIn.Net.Tcp.Client
  buffer : IO.Ref ByteArray

def decodeOneFrame (buffer : ByteArray) :
    Except String (Option (Frame × ByteArray)) :=
  match Http.H2.Codec.decode buffer 0 with
  | .ok (frame, consumed) => .ok (some (frame, buffer.extract consumed buffer.size))
  | .error .incompleteHeader => .ok none
  | .error (.incompletePayload _ _) => .ok none
  | .error error => .error s!"the server sent a frame the codec refused: {reprStr error}"

def PeerClient.connect (port : Nat) : LeanIn.Task.EAsync IO.Error PeerClient := do
  let sock ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let buffer ← eio (IO.mkRef (ByteArray.empty : ByteArray))
  pure { sock := sock, buffer := buffer }

partial def PeerClient.nextFrame? (client : PeerClient) :
    LeanIn.Task.EAsync IO.Error (Option Frame) := do
  let buffer ← eio client.buffer.get
  match decodeOneFrame buffer with
  | .error message => throw (.userError message)
  | .ok (some (frame, rest)) => do
      eio (client.buffer.set rest)
      pure (some frame)
  | .ok none =>
      match ← LeanIn.Net.Tcp.recv client.sock 65536 with
      | none => pure none
      | some chunk => do
          eio (client.buffer.set (buffer ++ chunk))
          PeerClient.nextFrame? client

def PeerClient.nextFrame (client : PeerClient) : LeanIn.Task.EAsync IO.Error Frame := do
  match ← PeerClient.nextFrame? client with
  | some frame => pure frame
  | none => throw (.userError "the server closed the connection before the expected frame")

def PeerClient.sendRaw (client : PeerClient) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.send client.sock bytes

def PeerClient.sendFrames (client : PeerClient) (frames : Array Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match encodeFrames frames with
  | .error message => throw (.userError message)
  | .ok bytes => PeerClient.sendRaw client bytes

def PeerClient.sendHandshake (client : PeerClient)
    (settings : Array Http.H2.Codec.Settings.Setting) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match clientHandshakeBytes settings with
  | .error message => throw (.userError message)
  | .ok bytes => PeerClient.sendRaw client bytes

def PeerClient.close (client : PeerClient) : LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.close client.sock

def bytesToText (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => text
  | none => s!"<{bytes.size} octets>"

def decodeHeaderBlock (block : ByteArray) : Except String (Array (String × String)) :=
  match Http.H2.Codec.Hpack.decodeHeaders (Http.H2.Codec.Bytes.Slice.ofByteArray block)
      (1 <<< 20) Http.H2.Codec.Hpack.DynamicTable.empty 4096 with
  | .error error => .error s!"the server's header block was unreadable HPACK: {reprStr error}"
  | .ok (fields, _) =>
      .ok (fields.map fun field => (bytesToText field.name, bytesToText field.value))

structure ResponseBuild where
  status : Option Nat := none
  fields : Array (String × String) := #[]
  body : ByteArray := ByteArray.empty
  trailers : Array (String × String) := #[]
  complete : Bool := false
  pending : Option (Bool × Array ByteArray) := none

structure WireResponse where
  status : Option Nat := none
  fields : Array (String × String) := #[]
  body : ByteArray := ByteArray.empty
  trailers : Array (String × String) := #[]
deriving Inhabited

def parseStatus (fields : Array (String × String)) : Option Nat :=
  fields.findSome? fun field =>
    if field.1 == ":status" then field.2.toNat? else none

def regularFields (fields : Array (String × String)) : Array (String × String) :=
  fields.filter fun field => !field.1.startsWith ":"

def applyHeaderBlock (state : ResponseBuild) (block : ByteArray) (endStream : Bool) :
    Except String ResponseBuild := do
  let fields ← decodeHeaderBlock block
  match state.status with
  | none =>
      let status := parseStatus fields
      if status.isNone then throw "the response head carried no :status field"
      let state := { state with status := status, fields := regularFields fields }
      pure (if endStream then { state with complete := true } else state)
  | some _ =>
      if !endStream then throw "a response trailers block did not carry END_STREAM"
      pure { state with trailers := regularFields fields, complete := true }

def feedFrameToResponse (state : ResponseBuild) (frame : Frame) :
    Except String ResponseBuild := do
  match frame.frameType with
  | .headers =>
    let block ← match Http.H2.Codec.applicationPayload? frame with
      | .ok block => pure block
      | .error error => throw s!"malformed HEADERS frame: {reprStr error}"
    let endStream := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
    if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endHeaders then
      applyHeaderBlock state block endStream
    else
      pure { state with pending := some (endStream, #[block]) }
  | .continuation =>
    match state.pending with
    | none => throw "a CONTINUATION arrived with no open header block"
    | some (endStream, fragments) =>
      let fragments := fragments.push frame.payload
      if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endHeaders then
        let block := Id.run do
          let mut out := ByteArray.empty
          for fragment in fragments do out := out ++ fragment
          return out
        applyHeaderBlock { state with pending := none } block endStream
      else
        pure { state with pending := some (endStream, fragments) }
  | .data =>
    let payload ← match Http.H2.Codec.applicationPayload? frame with
      | .ok payload => pure payload
      | .error error => throw s!"malformed DATA frame: {reprStr error}"
    let endStream := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
    let state := { state with body := state.body ++ payload }
    pure (if endStream then { state with complete := true } else state)
  | _ => pure state

def updateBuild (builds : Array (UInt32 × ResponseBuild)) (streamId : UInt32)
    (frame : Frame) : Except String (Array (UInt32 × ResponseBuild)) := do
  let mut found := false
  let mut out : Array (UInt32 × ResponseBuild) := #[]
  for entry in builds do
    if entry.1 == streamId then
      found := true
      let next ← feedFrameToResponse entry.2 frame
      out := out.push (entry.1, next)
    else
      out := out.push entry
  if !found then throw s!"received a response frame for stream {streamId}, which was not requested"
  return out

partial def readResponse (client : PeerClient) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error WireResponse := do
  let rec go (build : ResponseBuild) : LeanIn.Task.EAsync IO.Error WireResponse := do
    if build.complete then
      pure { status := build.status, fields := build.fields, body := build.body,
             trailers := build.trailers }
    else
      match ← PeerClient.nextFrame? client with
      | none => throw (.userError
          s!"the server closed before the response for stream {streamId} completed")
      | some frame =>
        if frame.streamId == streamId then
          match feedFrameToResponse build frame with
          | .error message => throw (.userError message)
          | .ok next => go next
        else
          go build
  go {}

def responseOutcome (response : WireResponse) : String :=
  let statusText :=
    match response.status with
    | some code => toString code
    | none => "none"
  s!"response:status={statusText}:body={bytesToText response.body}"

def resetErrorCode (frame : Frame) : Nat :=
  if frame.payload.size >= 4 then (Http.H2.readUInt32 frame.payload 0).toNat else 0

/-! ## Route harness -/

structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.watch (announce : Announce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () => Announce.fail announce (.userError "the route terminated before publishing its bound address")
      | .error error => Announce.fail announce error) _root_.Task.Priority.dedicated
  pure ()

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none => return (Except.error (.userError "the route startup wait woke without a state")))

def routePort (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

/-- Serve one connection through the public `serveH2` route on a fresh executor, run the check's
loopback client on its own carrier loop and executor against the published address, and return the
client's result once the route and client have both finished. The client program is responsible
for closing its connection so the count-bounded route can drain. -/
def serveRoute {α : Type} (handler : HttpServerLeanin.H2Handler Unit)
    (onFailure : HttpServerLeanin.H2Failure → IO Unit)
    (options : HttpServerLeanin.H2Options)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH2 executor () 1 (LeanIn.Runtime.loopback 0) handler
          onFailure options
          (count? := some 1)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => pure (Except.error error)
  | .ok address => do
    let port := routePort address
    let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error α ← try
          LeanIn.Runtime.runOn loop clientExecutor (client port)
        catch error =>
          pure (.error error)
      clientExecutor.stop
      pure result
    match outcome with
    | .error error =>
        executor.stop
        let _ ← IO.wait server
        let finished ← IO.hasFinished server
        if finished then do
          LeanIn.Runtime.Io.stop
          pure (Except.error error)
        else
          pure (Except.error
            (.userError "the H2 route task had not finished after the client error"))
    | .ok value =>
        let served : Except IO.Error Unit ← match ← IO.wait server with
          | .ok () => pure (.ok ())
          | .error error => pure (.error error)
        LeanIn.Runtime.Io.stop
        match served with
        | .ok () => pure (Except.ok value)
        | .error error => pure (Except.error error)

/-! ## Shared trace surfaces and body-pull recording -/

def interleavedSurface : String :=
  "http-server-leanin.h2.route.event-interleaved-streams"

def mailboxPullSurface : String :=
  "http-server-leanin.h2.route.mailbox-fragmented-gated-pull"

def inlineSurface : String :=
  "http-server-leanin.h2.route.inline-handler-delivery"

def streamFailureSurface : String :=
  "http-server-leanin.h2.route.stream-local-pre-response-failure"

/-- Pull a request body cursor to its end, recording one event per observed cursor outcome at the
handler boundary. -/
def pullBody (recorder : Recorder) (streamSubject : String)
    (reader : HttpServerLeanin.H2BodyReader) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut bytes := ByteArray.empty
  let mut done := false
  while !done do
    match ← reader.next with
    | .piece offset chunk endStream =>
        eio (recorder.emit .stageExit "h2.body" streamSubject
          s!"piece:offset={offset}:len={chunk.size}:endStream={endStream}")
        bytes := bytes ++ chunk
        if endStream then done := true
    | .trailers trailers =>
        eio (recorder.emit .stageExit "h2.body" streamSubject
          s!"trailers:count={trailers.size}")
        done := true
    | .end =>
        eio (recorder.emit .stageExit "h2.body" streamSubject "end")
        done := true
    | .error detail =>
        eio (recorder.emit .stageExit "h2.body" streamSubject s!"error:{detail}")
        done := true
  pure bytes

/-! ## Row 1 — two interleaved concurrent streams -/

def interleavedHandler (recorder : Recorder)
    (entered1 entered3 gate1 gate3 : Gate) :
    HttpServerLeanin.H2Handler Unit :=
  fun _ request => do
    if request.streamId == 1 then do
      eio (recorder.emit .stageEnter "h2.handler" "stream-1" "entered")
      eio (Gate.close entered1)
      Gate.wait gate1
      eio (recorder.emit .stageExit "h2.handler" "stream-1" "completed")
      pure (responseOf 200 ("reply:" ++ request.head.path).toUTF8)
    else if request.streamId == 3 then do
      eio (recorder.emit .stageEnter "h2.handler" "stream-3" "entered")
      eio (Gate.close entered3)
      Gate.wait gate3
      eio (recorder.emit .stageExit "h2.handler" "stream-3" "completed")
      pure (responseOf 200 ("reply:" ++ request.head.path).toUTF8)
    else
      throw (IO.userError s!"unexpected stream {request.streamId}")

def interleavedClient (recorder : Recorder)
    (entered1 entered3 gate1 gate3 : Gate) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _ ← peer.nextFrame
  let _ ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[requestFrame 1 "GET" "/one" true]
  Gate.wait entered1
  peer.sendFrames #[requestFrame 3 "GET" "/three" true]
  Gate.wait entered3
  eio (Gate.close gate1)
  let response1 ← readResponse peer 1
  eio (recorder.emit .stageExit "h2.client" "stream-1" (responseOutcome response1))
  eio (Gate.close gate3)
  let response3 ← readResponse peer 3
  eio (recorder.emit .stageExit "h2.client" "stream-3" (responseOutcome response3))
  peer.close

def recordInterleavedRow : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let entered1 ← Gate.new
  let entered3 ← Gate.new
  let gate1 ← Gate.new
  let gate3 ← Gate.new
  let handler := interleavedHandler recorder entered1 entered3 gate1 gate3
  let options : H2Options := { dispatch := .mailbox }
  match ← serveRoute handler (fun _ => pure ()) options
      (interleavedClient recorder entered1 entered3 gate1 gate3) with
  | .error error =>
      throw (IO.userError s!"the interleaved-streams route failed: {error}")
  | .ok () => pure ()
  recorder.snapshot interleavedSurface

/-! ## Row 2 — fragmented DATA with a gated pull under `.mailbox` -/

def fragmentSegment1 : ByteArray := "alpha-".toUTF8
def fragmentSegment2 : ByteArray := "bravo-".toUTF8
def fragmentSegment3 : ByteArray := "charlie-".toUTF8
def fragmentSegment4 : ByteArray := "delta".toUTF8

def fragmentFrames : Array Frame :=
  #[dataFrame 1 fragmentSegment1 false (some 3),
    dataFrame 1 fragmentSegment2 false none,
    dataFrame 1 fragmentSegment3 false (some 1),
    dataFrame 1 fragmentSegment4 true none]

def mailboxPullHandler (recorder : Recorder) (entered gate : Gate) :
    HttpServerLeanin.H2Handler Unit :=
  fun _ request => do
    eio (recorder.emit .stageEnter "h2.handler" "stream-1" "entered")
    eio (Gate.close entered)
    Gate.wait gate
    let bytes ← pullBody recorder "stream-1" request.body
    eio (recorder.emit .stageExit "h2.handler" "stream-1" "completed")
    pure (responseOf 200 bytes)

def mailboxPullClient (recorder : Recorder) (entered gate : Gate) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _ ← peer.nextFrame
  let _ ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[requestFrame 1 "POST" "/frag" false]
  Gate.wait entered
  peer.sendFrames fragmentFrames
  eio (recorder.emit .stageExit "h2.client" "stream-1" "fragments-sent")
  eio (Gate.close gate)
  let response ← readResponse peer 1
  eio (recorder.emit .stageExit "h2.client" "stream-1" (responseOutcome response))
  peer.close

def recordMailboxPullRow : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let entered ← Gate.new
  let gate ← Gate.new
  let handler := mailboxPullHandler recorder entered gate
  let options : H2Options := { dispatch := .mailbox }
  match ← serveRoute handler (fun _ => pure ()) options
      (mailboxPullClient recorder entered gate) with
  | .error error =>
      throw (IO.userError s!"the mailbox fragmented-pull route failed: {error}")
  | .ok () => pure ()
  recorder.snapshot mailboxPullSurface

/-! ## Row 3 — `.inline` handler delivery -/

def inlineSegment1 : ByteArray := "inline-a-".toUTF8
def inlineSegment2 : ByteArray := "inline-bc".toUTF8

def inlineBodyFrames : Array Frame :=
  #[dataFrame 1 inlineSegment1 false none,
    dataFrame 1 inlineSegment2 true none]

def inlineHandler (recorder : Recorder) : HttpServerLeanin.H2Handler Unit :=
  fun _ request => do
    eio (recorder.emit .stageEnter "h2.handler" "stream-1" "entered")
    let bytes ← pullBody recorder "stream-1" request.body
    eio (recorder.emit .stageExit "h2.handler" "stream-1" "completed")
    pure (responseOf 200 bytes)

def inlineClient (recorder : Recorder) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _ ← peer.nextFrame
  let _ ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames (#[requestFrame 1 "POST" "/inline" false] ++ inlineBodyFrames)
  let response ← readResponse peer 1
  eio (recorder.emit .stageExit "h2.client" "stream-1" (responseOutcome response))
  peer.close

def recordInlineRow : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let handler := inlineHandler recorder
  let options : H2Options := { dispatch := .inline }
  match ← serveRoute handler (fun _ => pure ()) options (inlineClient recorder) with
  | .error error =>
      throw (IO.userError s!"the inline handler route failed: {error}")
  | .ok () => pure ()
  recorder.snapshot inlineSurface

/-! ## Row 4 — stream-local pre-response failure -/

def streamFailureMessage : String :=
  "scripted handler failure before any response byte"

def failureHandler (recorder : Recorder) : HttpServerLeanin.H2Handler Unit :=
  fun _ request => do
    if request.streamId == 1 then do
      eio (recorder.emit .stageEnter "h2.handler" "stream-1" "entered")
      eio (recorder.emit .stageExit "h2.handler" "stream-1"
        s!"failed:{streamFailureMessage}")
      throw (IO.userError streamFailureMessage)
    else if request.streamId == 3 then do
      eio (recorder.emit .stageEnter "h2.handler" "stream-3" "entered")
      eio (recorder.emit .stageExit "h2.handler" "stream-3" "completed")
      pure (responseOf 200 "sibling-ok".toUTF8)
    else
      throw (IO.userError s!"unexpected stream {request.streamId}")

def failureCallback (recorder : Recorder) (failureSignal : Gate)
    (failure : HttpServerLeanin.H2Failure) : IO Unit := do
  match failure with
  | .stream streamId detail =>
      recorder.emit .stageExit "h2.failure" s!"stream-{streamId}" detail
      Gate.close failureSignal
  | .connection detail =>
      recorder.emit .stageExit "h2.failure" "connection" detail
      Gate.close failureSignal

def streamFailureClient (recorder : Recorder) (failureSignal : Gate) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _ ← peer.nextFrame
  let _ ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[requestFrame 1 "GET" "/fails" true]
  let resetFrame ← peer.nextFrame
  Gate.wait failureSignal
  eio (recorder.emit .stageExit "h2.client" "stream-1"
    s!"rst-stream:error-code={resetErrorCode resetFrame}")
  peer.sendFrames #[requestFrame 3 "GET" "/ok" true]
  let sibling ← readResponse peer 3
  eio (recorder.emit .stageExit "h2.client" "stream-3" (responseOutcome sibling))
  peer.close

def recordStreamFailureRow : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let failureSignal ← Gate.new
  let handler := failureHandler recorder
  let options : H2Options := { dispatch := .mailbox }
  match ← serveRoute handler (failureCallback recorder failureSignal) options
      (streamFailureClient recorder failureSignal) with
  | .error error =>
      throw (IO.userError s!"the stream-failure route failed: {error}")
  | .ok () => pure ()
  recorder.snapshot streamFailureSurface

/-! ## The frozen reference traces (recorded from the base bytes) -/

/-- The frozen reference-CPS trace of the interleaved concurrent streams row, recorded from the
isolated base bytes with the same fixture bytes. The event forms are tagged `.reference`;
the paired projection is the recorded crossing order. -/
def interleavedReferenceTrace : TracePair.Trace :=
  { surface := interleavedSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "h2.handler"
        subject := "stream-1"
        outcome := "entered" },
      { form := .reference
        kind := .stageEnter
        seam := "h2.handler"
        subject := "stream-3"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h2.handler"
        subject := "stream-1"
        outcome := "completed" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "response:status=200:body=reply:/one" },
      { form := .reference
        kind := .stageExit
        seam := "h2.handler"
        subject := "stream-3"
        outcome := "completed" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-3"
        outcome := "response:status=200:body=reply:/three" } ] }

/-- The frozen reference-CPS trace of the fragmented DATA gated pull row under `.mailbox`,
recorded from the isolated base bytes with the same fixture bytes. -/
def mailboxPullReferenceTrace : TracePair.Trace :=
  { surface := mailboxPullSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "h2.handler"
        subject := "stream-1"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "fragments-sent" },
      { form := .reference
        kind := .stageExit
        seam := "h2.body"
        subject := "stream-1"
        outcome := "piece:offset=0:len=6:endStream=false" },
      { form := .reference
        kind := .stageExit
        seam := "h2.body"
        subject := "stream-1"
        outcome := "piece:offset=6:len=6:endStream=false" },
      { form := .reference
        kind := .stageExit
        seam := "h2.body"
        subject := "stream-1"
        outcome := "piece:offset=12:len=8:endStream=false" },
      { form := .reference
        kind := .stageExit
        seam := "h2.body"
        subject := "stream-1"
        outcome := "piece:offset=20:len=5:endStream=true" },
      { form := .reference
        kind := .stageExit
        seam := "h2.handler"
        subject := "stream-1"
        outcome := "completed" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "response:status=200:body=alpha-bravo-charlie-delta" } ] }

/-- The frozen reference-CPS trace of the `.inline` handler delivery row, recorded from the
isolated base bytes with the same fixture bytes. -/
def inlineReferenceTrace : TracePair.Trace :=
  { surface := inlineSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "h2.handler"
        subject := "stream-1"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h2.body"
        subject := "stream-1"
        outcome := "piece:offset=0:len=9:endStream=false" },
      { form := .reference
        kind := .stageExit
        seam := "h2.body"
        subject := "stream-1"
        outcome := "piece:offset=9:len=9:endStream=true" },
      { form := .reference
        kind := .stageExit
        seam := "h2.handler"
        subject := "stream-1"
        outcome := "completed" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "response:status=200:body=inline-a-inline-bc" } ] }

/-- The frozen reference-CPS trace of the stream-local pre-response failure row, recorded from
the isolated base bytes with the same fixture bytes. -/
def streamFailureReferenceTrace : TracePair.Trace :=
  { surface := streamFailureSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "h2.handler"
        subject := "stream-1"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h2.handler"
        subject := "stream-1"
        outcome := "failed:scripted handler failure before any response byte" },
      { form := .reference
        kind := .stageExit
        seam := "h2.failure"
        subject := "stream-1"
        outcome := "scripted handler failure before any response byte" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "rst-stream:error-code=2" },
      { form := .reference
        kind := .stageEnter
        seam := "h2.handler"
        subject := "stream-3"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h2.handler"
        subject := "stream-3"
        outcome := "completed" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-3"
        outcome := "response:status=200:body=sibling-ok" },
      { form := .reference
        kind := .stageExit
        seam := "h2.failure"
        subject := "connection"
        outcome := "Http.H2.Server.ServerError.transport (Http.H2.TransportError.closed)" } ] }

/-- A constructed divergent control for the interleaved streams surface: the second client
response reports status 503 and a diverged body instead of the observed response. -/
def interleavedDivergentTrace : TracePair.Trace :=
  { surface := interleavedSurface
    events := [
      { form := .reference
        kind := .stageEnter
        seam := "h2.handler"
        subject := "stream-1"
        outcome := "entered" },
      { form := .reference
        kind := .stageEnter
        seam := "h2.handler"
        subject := "stream-3"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h2.handler"
        subject := "stream-1"
        outcome := "completed" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "response:status=200:body=reply:/one" },
      { form := .reference
        kind := .stageExit
        seam := "h2.handler"
        subject := "stream-3"
        outcome := "completed" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-3"
        outcome := "response:status=503:body=diverged" } ] }

/-! ## Contract cases -/

def traceRowsForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .machine

def referenceForms (trace : TracePair.Trace) : Bool :=
  trace.events.all fun event => event.form == .reference

def pairingCase (name : String) (surface : String)
    (recordRow : IO TracePair.Trace) (reference : TracePair.Trace) : IO Bool :=
  runCase name fun failures => do
    let live ← recordRow
    let nonEmpty ← failures.that
      s!"{name}: the live trace records the route boundaries' crossings"
      "the live trace has no events"
      (!live.events.isEmpty)
    let machineForm ← failures.that
      s!"{name}: the live trace is emitted in machine form"
      "a live trace event was not emitted in machine form"
      (traceRowsForms live)
    let referenceForm ← failures.that
      s!"{name}: the frozen reference trace is emitted in reference form"
      "a reference trace event was not emitted in reference form"
      (referenceForms reference)
    let referenceNonEmpty ← failures.that
      s!"{name}: the frozen reference trace is non-empty"
      "the frozen reference trace has no events"
      (!reference.events.isEmpty)
    let sameSurface ← failures.eq
      s!"{name}: live and reference traces name the same surface"
      surface live.surface
    let projections ← failures.eq
      s!"{name}: live and reference paired projections agree"
      reference.projection live.projection
    let paired ← failures.eq
      s!"{name}: tracePair reports the live pair paired"
      true (TracePair.tracePair live reference)
    let noDivergence ← failures.eq
      s!"{name}: firstDivergence reports none for the live pair"
      (none : Option TracePair.Divergence)
      (TracePair.firstDivergence live reference)
    pure (nonEmpty && machineForm && referenceForm && referenceNonEmpty && sameSurface
      && projections && paired && noDivergence)

def interleavedPairingCase : IO Bool :=
  pairingCase "h2-trace-interleaved-streams-pairs" interleavedSurface
    recordInterleavedRow interleavedReferenceTrace

def mailboxPullPairingCase : IO Bool :=
  pairingCase "h2-trace-mailbox-fragmented-pull-pairs" mailboxPullSurface
    recordMailboxPullRow mailboxPullReferenceTrace

def inlinePairingCase : IO Bool :=
  pairingCase "h2-trace-inline-handler-pairs" inlineSurface
    recordInlineRow inlineReferenceTrace

def streamFailurePairingCase : IO Bool :=
  pairingCase "h2-trace-stream-failure-pairs" streamFailureSurface
    recordStreamFailureRow streamFailureReferenceTrace

def divergentControlCase : IO Bool :=
  runCase "h2-trace-divergent-rejected" fun failures => do
    let rejected ← failures.eq
      "h2-trace-divergent-rejected: tracePair reports the divergent control unpaired"
      false (TracePair.tracePair interleavedReferenceTrace interleavedDivergentTrace)
    let divergence ← failures.eq
      "h2-trace-divergent-rejected: firstDivergence names the constructed event"
      (some (TracePair.Divergence.event 5
        { kind := .stageExit
          seam := "h2.client"
          subject := "stream-3"
          outcome := "response:status=200:body=reply:/three" }
        { kind := .stageExit
          seam := "h2.client"
          subject := "stream-3"
          outcome := "response:status=503:body=diverged" }))
      (TracePair.firstDivergence interleavedReferenceTrace interleavedDivergentTrace)
    pure (rejected && divergence)

/-! ## Trace rendering for the isolated base capture -/

def formTag : TracePair.Form → String
  | .machine => "machine"
  | .reference => "reference"

def kindTag : TracePair.EventKind → String
  | .spawn => "spawn"
  | .awaitOp => "awaitOp"
  | .channelOffer => "channelOffer"
  | .channelWake => "channelWake"
  | .cellResolve => "cellResolve"
  | .stageEnter => "stageEnter"
  | .stageExit => "stageExit"

def renderTrace (name : String) (trace : TracePair.Trace) : IO Unit := do
  IO.println s!"TRACE {name} surface={trace.surface} events={trace.events.length}"
  for event in trace.events do
    IO.println s!"  EVENT form={formTag event.form} kind={kindTag event.kind} seam={event.seam} subject={event.subject} outcome={event.outcome}"

def emitTraces : IO UInt32 := do
  let interleaved ← recordInterleavedRow
  let mailboxPull ← recordMailboxPullRow
  let inline ← recordInlineRow
  let streamFailure ← recordStreamFailureRow
  renderTrace "interleaved-streams" interleaved
  renderTrace "mailbox-fragmented-pull" mailboxPull
  renderTrace "inline-handler" inline
  renderTrace "stream-failure" streamFailure
  let nonEmpty := !interleaved.events.isEmpty && !mailboxPull.events.isEmpty
    && !inline.events.isEmpty && !streamFailure.events.isEmpty
  IO.println s!"FIXTURE-WORKS nonEmpty={nonEmpty}"
  pure (if nonEmpty then 0 else 1)

def runContract : IO UInt32 := do
  let interleaved ← interleavedPairingCase
  let mailboxPull ← mailboxPullPairingCase
  let inline ← inlinePairingCase
  let streamFailure ← streamFailurePairingCase
  let divergent ← divergentControlCase
  pure (if interleaved && mailboxPull && inline && streamFailure && divergent then 0 else 1)

end H2TraceContract

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--emit-trace"] => H2TraceContract.emitTraces
  | _ => H2TraceContract.runContract

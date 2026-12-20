/-
  Shared check-owned harness for the HTTP/2 route contracts.

  A check-owned loopback TCP client speaks raw HTTP/2 over a real loopback exchange to the public
  `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming` route. Request frames are built from the public `Http.H2.Codec`
  entry points and response bytes are decoded with them; the only doubles are the handlers' fixed
  in-process responses and check-owned gates that stall a stream worker. No external network,
  model, clock, or file is used.
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import Std.Sync.Mutex

open Http
open HttpServerLeanin

namespace H2Peer

/-! ## Reporting -/

def reportPass (label : String) : IO Unit :=
  IO.println s!"PASS {label}"

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    reportPass label
    pure true
  else do
    reportFailure label "the condition did not hold"
    pure false

def checkEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, got {reprStr actual}"
    pure false

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

def describeFrame (frame : Http.H2.Codec.Frame) : String :=
  "frame(type=" ++ reprStr frame.frameType ++ ", flags=" ++ toString frame.flags.raw
    ++ ", streamId=" ++ toString frame.streamId
    ++ ", payload=" ++ describeBytes frame.payload ++ ")"

def describeFrames (frames : Array Http.H2.Codec.Frame) : String :=
  "[" ++ String.intercalate ", " (frames.toList.map describeFrame) ++ "]"

/-! ## Pure frame encoding and frame construction -/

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

/-- A request header block's fields in wire order: the four pseudo-header fields, then the regular
fields the check supplied. -/
def requestFields (method scheme authority path : String)
    (regular : Array (String × String) := #[]) :
    Array Http.H2.Codec.Hpack.HeaderField :=
  #[headerField ":method" method, headerField ":scheme" scheme,
    headerField ":authority" authority, headerField ":path" path]
    ++ regular.map fun field => headerField field.1 field.2

def encodeHeaderBlock (fields : Array Http.H2.Codec.Hpack.HeaderField) : ByteArray :=
  (Http.H2.Codec.Hpack.encodeHeaderList fields Http.H2.Codec.Hpack.DynamicTable.empty
    .withoutIndexing false).1

def headersFrame (streamId : UInt32) (fields : Array Http.H2.Codec.Hpack.HeaderField)
    (endStream : Bool := false) : Frame :=
  let flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
    (if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none)
  { frameType := .headers, flags := flags, streamId := streamId,
    payload := encodeHeaderBlock fields }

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

/-- The wire payload size of a constructed DATA frame: the padding octets and the pad-length octet
are charged with the application octets. -/
def dataFrameWireSize (frame : Frame) : Nat :=
  frame.payload.size

def windowUpdateFrame (streamId : UInt32) (increment : Nat) : Frame :=
  { frameType := .windowUpdate, flags := Http.H2.Codec.Flags.none, streamId := streamId,
    payload := u32Bytes (UInt32.ofNat increment) }

/-- RST_STREAM with error code `CANCEL` (RFC 9113 §7). -/
def rstStreamFrame (streamId : UInt32) (errorCode : UInt32 := 8) : Frame :=
  { frameType := .rstStream, flags := Http.H2.Codec.Flags.none, streamId := streamId,
    payload := u32Bytes errorCode }

def settingsFrame (settings : Array Http.H2.Codec.Settings.Setting) : Except String Frame :=
  match Http.H2.Codec.Settings.frame settings with
  | .ok frame => .ok frame
  | .error error => .error s!"cannot encode check SETTINGS: {reprStr error}"

/-- The public connection preface followed by the encoded initial SETTINGS frame. -/
def clientHandshakeBytes (settings : Array Http.H2.Codec.Settings.Setting) :
    Except String ByteArray := do
  let frame ← settingsFrame settings
  let bytes ← encodeFrame frame
  return Http.H2.connectionPreface ++ bytes

/-! ## In-memory response body sources -/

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

/-! ## EAsync IO helpers -/

def eio {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  monadLift action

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

/-! ## Check-owned signal and gate

  `Signal` is a bounded queue used for handler-to-client notifications. `Gate` is a one-shot
  latch: a handler awaits the channel's close asynchronously, so the worker yields its carrier
  while stalled, and the check releases it from outside the route. -/

structure Signal (α : Type) where
  channel : LeanIn.Task.Sync.Channel α

def Signal.new (α : Type) (cap : Nat := 64) : IO (Signal α) := do
  let channel ← LeanIn.Task.Sync.Channel.new α cap
  pure { channel := channel }

def Signal.send {α : Type} (signal : Signal α) (value : α) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.send signal.channel value)
  pure ()

def Signal.await {α : Type} (signal : Signal α) : LeanIn.Task.EAsync IO.Error α := do
  match ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv signal.channel) with
  | .value value => pure value
  | .closed => throw (.userError "the check signal channel was closed before a value arrived")
  | .empty => throw (.userError "the check signal channel reported empty")

structure Gate where
  channel : LeanIn.Task.Sync.Channel Unit
  released : Std.Mutex Bool

def Gate.new : IO Gate := do
  let channel ← LeanIn.Task.Sync.Channel.new Unit 1
  let released ← Std.Mutex.new false
  pure { channel := channel, released := released }

def Gate.release (gate : Gate) : IO Unit := do
  gate.released.atomically do set true
  LeanIn.Task.Sync.Channel.close gate.channel

def Gate.wait (gate : Gate) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv gate.channel)
  pure ()

def Gate.isReleased (gate : Gate) : IO Bool :=
  gate.released.atomically do pure (← get)

/-! ## Route startup announcement -/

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

def Announce.earlyCompletionMessage : String :=
  "the route terminated before publishing its bound address"

def Announce.watch (announce : Announce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () => Announce.fail announce (.userError Announce.earlyCompletionMessage)
      | .error error => Announce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none => return (Except.error (.userError "the route startup wait woke without a state")))

/-! ## Failure observations -/

/-- One failure observation the route's required `onFailure` callback reported, recorded in the
check-owned register: a stream-local failure with the failed stream's identifier and detail, or a
connection-level failure with its detail. -/
inductive FailureObservation where
  | stream (streamId : UInt32) (detail : String)
  | connection (detail : String)
  deriving Repr, BEq

def recordFailure (register : Std.Mutex (Array FailureObservation))
    (failure : HttpServerLeanin.H2Failure) : IO Unit :=
  register.atomically do
    let observation :=
      match failure with
      | .stream streamId detail => FailureObservation.stream streamId detail
      | .connection detail => FailureObservation.connection detail
    set ((← get).push observation)

def snapshotFailures (register : Std.Mutex (Array FailureObservation)) :
    IO (Array FailureObservation) :=
  register.atomically do pure (← get)

/-- Serve `handler` through the public `serveH2CarrierGroupPinnedStreaming` route on a fresh executor, run the check's
loopback client on its own carrier loop and executor against the published address, and return the
client's result once the route and client have both finished. The client program is responsible
for closing its connection so the count-bounded route can drain. -/
private def withH2RouteCore {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.H2StreamingHandler Unit)
    (onFailure : HttpServerLeanin.H2Failure → IO Unit)
    (options : HttpServerLeanin.H2Options)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH2CarrierGroupPinnedStreaming executor () 1 (LeanIn.Runtime.loopback 0) handler
          onFailure options
          (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => pure (Except.error error)
  | .ok address => do
    let port :=
      match address with
      | .v4 bound => bound.port.toNat
      | .v6 bound => bound.port.toNat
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

/-- Serve `handler` through the public `serveH2CarrierGroupPinnedStreaming` route with an ignored failure callback. The
client program is responsible for closing its connection so the count-bounded route can drain. -/
def withH2Route {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.H2StreamingHandler Unit)
    (options : HttpServerLeanin.H2Options := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) :=
  withH2RouteCore connections handler (fun _ => pure ()) options client

/-- Serve `handler` through the public `serveH2CarrierGroupPinnedStreaming` route with the required failure callback wired to
a check-owned observation register. -/
def withH2RouteObservingFailures {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.H2StreamingHandler Unit)
    (failures : Std.Mutex (Array FailureObservation))
    (options : HttpServerLeanin.H2Options := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) :=
  withH2RouteCore connections handler (recordFailure failures) options client

/-! ## Loopback raw HTTP/2 client -/

structure PeerClient where
  sock : LeanIn.Net.Tcp.Client
  buffer : IO.Ref ByteArray
  log : IO.Ref (Array Frame)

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
  let log ← eio (IO.mkRef (#[] : Array Frame))
  pure { sock := sock, buffer := buffer, log := log }

partial def PeerClient.nextFrame? (client : PeerClient) :
    LeanIn.Task.EAsync IO.Error (Option Frame) := do
  let buffer ← eio client.buffer.get
  match decodeOneFrame buffer with
  | .error message => throw (.userError message)
  | .ok (some (frame, rest)) => do
      eio (client.buffer.set rest)
      eio (client.log.modify fun frames => frames.push frame)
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

def PeerClient.framesSentSince (client : PeerClient) (index : Nat) :
    LeanIn.Task.EAsync IO.Error (Array Frame) := do
  let frames ← eio client.log.get
  pure (frames.extract index frames.size)

def PeerClient.logSize (client : PeerClient) : LeanIn.Task.EAsync IO.Error Nat := do
  let frames ← eio client.log.get
  pure frames.size

def PeerClient.close (client : PeerClient) : LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.close client.sock

/-! ## Response decoding over the socket -/

def bytesToText (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => text
  | none => describeBytes bytes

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

partial def readResponses (client : PeerClient) (targets : Array UInt32) :
    LeanIn.Task.EAsync IO.Error (Array WireResponse) := do
  let initial := targets.map fun streamId => (streamId, ({} : ResponseBuild))
  let rec go (builds : Array (UInt32 × ResponseBuild)) :
      LeanIn.Task.EAsync IO.Error (Array WireResponse) := do
    if builds.all (fun entry => entry.2.complete) then
      pure (builds.map fun entry =>
        { status := entry.2.status, fields := entry.2.fields, body := entry.2.body,
          trailers := entry.2.trailers })
    else
      match ← PeerClient.nextFrame? client with
      | none => throw (.userError
          s!"the server closed before the requested stream responses completed: {builds.toList.map (fun e => (e.1, e.2.complete))}")
      | some frame =>
        if targets.contains frame.streamId then
          match updateBuild builds frame.streamId frame with
          | .error message => throw (.userError message)
          | .ok builds' => go builds'
        else
          go builds
  go initial

def readResponse (client : PeerClient) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error WireResponse := do
  let responses ← readResponses client #[streamId]
  pure responses[0]!

/-! ## Assertion helpers over wire responses and frames -/

def checkStatus (label : String) (expected : Nat) (response : WireResponse) : IO Bool :=
  checkEq label (some expected) response.status

def checkBody (label : String) (expected : ByteArray) (response : WireResponse) : IO Bool :=
  checkEqBytes label expected response.body

def streamFrames (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  frames.filter fun frame => frame.streamId == streamId

def windowUpdatesFor (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  (streamFrames frames streamId).filter fun frame => frame.frameType == .windowUpdate

def windowUpdateIncrement (frame : Frame) : Nat :=
  if frame.payload.size != 4 then 0
  else
    ((frame.payload.get! 0).toNat <<< 24)
      ||| ((frame.payload.get! 1).toNat <<< 16)
      ||| ((frame.payload.get! 2).toNat <<< 8)
      ||| (frame.payload.get! 3).toNat

def totalWindowUpdateIncrement (frames : Array Frame) (streamId : UInt32) : Nat :=
  (windowUpdatesFor frames streamId).foldl
    (fun total frame => total + windowUpdateIncrement frame) 0

/-- The settings parameters the server advertises, derived from the route's own `H2Options`. -/
def advertisedSettingsOf (options : HttpServerLeanin.H2Options) :
    Array Http.H2.Codec.Settings.Setting :=
  Http.H2.Server.advertisedSettings options.serverSettings

/-- One request the check builds: its stream identity, the four pseudo-header values, and the
regular fields in wire order. -/
structure RequestSpec where
  streamId : UInt32
  method : String := "GET"
  scheme : String := "http"
  authority : String := "h2.test"
  path : String := "/"
  regular : Array (String × String) := #[]

def RequestSpec.fields (spec : RequestSpec) :
    Array Http.H2.Codec.Hpack.HeaderField :=
  requestFields spec.method spec.scheme spec.authority spec.path spec.regular

def RequestSpec.frame (spec : RequestSpec) (endStream : Bool := true) : Frame :=
  H2Peer.headersFrame spec.streamId spec.fields endStream

/-- Assert the server's initial SETTINGS frame carries exactly the settings the route's
`H2Options.serverSettings` advertises, on stream 0 without the ACK flag. -/
def checkServerSettingsFrame (label : String) (options : HttpServerLeanin.H2Options)
    (frame : Frame) : IO Bool :=
  if frame.frameType != .settings || frame.streamId != 0
      || Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then do
    reportFailure label s!"expected the server's initial SETTINGS frame, got {describeFrame frame}"
    pure false
  else
    match Http.H2.Codec.Settings.decode frame with
    | .error error => do
        reportFailure label s!"the server's SETTINGS frame was refused: {reprStr error}"
        pure false
    | .ok settings =>
        let expected := advertisedSettingsOf options
        if settings == expected then do
          reportPass label
          pure true
        else do
          reportFailure label s!"expected settings {reprStr expected}, got {reprStr settings}"
          pure false

def checkSettingsAckFrame (label : String) (frame : Frame) : IO Bool :=
  let expected := Http.H2.Codec.Settings.ackFrame
  if frame == expected then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected the SETTINGS acknowledgement {describeFrame expected}, got {describeFrame frame}"
    pure false

/-- Every wire frame observed for `streamId` in `frames`. -/
def streamFramesFor (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  streamFrames frames streamId

end H2Peer

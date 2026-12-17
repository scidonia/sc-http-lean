/-
  H2 pinned receive controls: the public `serveH2` route's connection reader reads through
  `PinnedConn.recvWith?` under the route's resolved clock and per-call controls, and the typed
  connection outcomes reach the caller through the required `onFailure` callback.

  Actor: the contract executable acts as a public consumer of `HttpServerLeanin`. It calls
  `serveH2` with public `H2Options` carrying the additive `readControls : PinnedReadControls`
  field, supplies a scripted `H2Handler Unit` returning a fixed `Http.Server.Response` with an
  in-memory finite body source and a public `onFailure : H2Failure → IO Unit` wired to a
  check-owned register, and connects with a check-owned raw HTTP/2 loopback client built from
  public `Http.H2` and `Http.H2.Codec` entry points.

  Boundary: the public `serveH2` route's inner `Except IO.Error Unit` outcome, the public
  `H2Failure` values delivered to the required `onFailure` callback, and the real loopback wire
  observed by the client — connection establishment and close (client read-to-end), the server's
  SETTINGS and SETTINGS acknowledgement, and request/response frames decoded with public
  `Http.H2.Codec`. Controls enter only through public `H2Options.readControls` (`PinnedReadControls`
  with `clock?`, `stop?` and `readDeadline?`).

  Rows:
    `h2-reader-stop-typed` — a pre-fired route stop makes the reader settle immediately with the
      typed connection failure `"the HTTP/2 connection read was stopped"` in the failure register,
      with no stream failures, no handler invocation, no HEADERS or DATA wire frame and a `.ok ()`
      route outcome; the default-control part serves the handshake and one bodyless request with
      exact parsed 200 status and scripted body bytes, handler count 1, the clean-close typed
      connection failure and a `.ok ()` route outcome.
    `h2-reader-deadline-typed` — after the reader arms its deadline timer on a wrapped non-swept
      `HarnessClock` and the check advances the harness clock past the 50 ms read bound, the
      failure register holds the typed connection failure `"the HTTP/2 connection read expired"`,
      with no stream failures, no handler invocation, no HEADERS or DATA wire frame and a `.ok ()`
      route outcome; its default-control part is the affirmative control for the register, close
      and route detectors.

  Determinism: each part builds a fresh executor, loopback route, announce, failure register,
  handler counter and client. The stop token is a public `LeanIn.Task.Task Unit` built from
  `Join.new` and `Cancel.new` and fired before the route starts. Deadline ordering uses a fresh
  `HarnessClock` whose `clockWithWake` clock wrapped by a check-owned recording clock preserves
  `now` and `swept` and delegates `schedule` and `scheduleCancel` while counting arms and
  signalling an armed gate; the check advances the harness clock only after the read arms. No
  live clock, sleep or external network is used.

  Run from `packages/http-server-leanin/check/contracts`:
    lake build http-server-leanin-h2-pinned-recv-contract
    lake exe http-server-leanin-h2-pinned-recv-contract
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Async.TCP
import Std.Sync.Mutex

open Http
open HttpServerLeanin

namespace H2PinnedRecvContract

/-! ## Failure observations and reporting -/

/-- One failure observation the route's required `onFailure` callback reported, recorded in the
check-owned register: a stream-local failure with the failed stream's identifier and detail, or a
connection-level failure with its detail. -/
inductive FailureObservation where
  | stream (streamId : UInt32) (detail : String)
  | connection (detail : String)
  deriving Repr, BEq

def recordFailure (register : Std.Mutex (Array FailureObservation))
    (failure : H2Failure) : IO Unit :=
  register.atomically do
    let observation :=
      match failure with
      | .stream streamId detail => FailureObservation.stream streamId detail
      | .connection detail => FailureObservation.connection detail
    set ((← get).push observation)

def snapshotFailures (register : Std.Mutex (Array FailureObservation)) :
    IO (Array FailureObservation) :=
  register.atomically do pure (← get)

/-- A readable rendering of bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-- The failures gathered by one row, with every entry naming the expected and observed value. -/
structure Failures where
  items : IO.Ref (Array String)

def Failures.new : IO Failures := do
  pure { items := ← IO.mkRef (#[] : Array String) }

def Failures.add (f : Failures) (detail : String) : IO Unit :=
  f.items.modify fun entries => entries.push detail

def Failures.finish (f : Failures) (label : String) : IO Bool := do
  let entries ← f.items.get
  if entries.isEmpty then do
    IO.println s!"PASS {label}"
    pure true
  else do
    IO.println s!"FAIL {label}: {String.intercalate "; " entries.toList}"
    pure false

def Failures.checkEqNat (f : Failures) (what : String) (expected actual : Nat) : IO Unit :=
  if expected == actual then pure ()
  else f.add s!"{what}: expected {expected}, observed {actual}"

def Failures.checkEqBytes (f : Failures) (what : String)
    (expected actual : ByteArray) : IO Unit :=
  if expected == actual then pure ()
  else f.add s!"{what}: expected {describeBytes expected}, observed {describeBytes actual}"

def Failures.checkThat (f : Failures) (what : String) (detail : String)
    (condition : Bool) : IO Unit :=
  if condition then pure ()
  else f.add s!"{what}: {detail}"

def Failures.checkFailures (f : Failures) (what : String)
    (expected actual : Array FailureObservation) : IO Unit :=
  if expected == actual then pure ()
  else f.add s!"{what}: expected {reprStr expected}, observed {reprStr actual}"

def describeError (error : IO.Error) : String :=
  match error with
  | .userError detail => s!"userError {reprStr detail}"
  | other => toString other

def Failures.checkRouteOk (f : Failures) (what : String)
    (outcome : Except IO.Error Unit) : IO Unit :=
  match outcome with
  | .ok () => pure ()
  | .error error =>
      f.add s!"{what}: expected route outcome .ok (), observed .error ({describeError error})"

/-! ## Clock, stop, gate and announce helpers -/

/-- The number of clock arms observed, with a condition-variable wait until a fresh arm lands.
The condition closes the race between reading the count and the parked read arming its deadline. -/
structure ArmCounter where
  state : Std.Mutex Nat
  cv : Std.Condvar

def ArmCounter.new : IO ArmCounter := do
  let state ← Std.Mutex.new 0
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def ArmCounter.bump (counter : ArmCounter) : IO Unit :=
  counter.state.atomically do
    set ((← get) + 1)
    counter.cv.notifyAll

def ArmCounter.count (counter : ArmCounter) : IO Nat :=
  counter.state.atomically do return (← get)

def ArmCounter.waitAbove (counter : ArmCounter) (before : Nat) : IO Unit :=
  counter.state.atomicallyOnce counter.cv
    (pred := do return (← get) > before)
    (k := pure ())

/-- A non-swept harness clock wrapped to count and signal every arm at the injection boundary:
`schedule` and `scheduleCancel` delegate to the harness clock, increment the arm counter and
signal the armed gate; `now`, `sleep` and `swept` are the harness clock's own. -/
def recordingClock (base : LeanIn.Runtime.Clock) (arms : ArmCounter) :
    LeanIn.Runtime.Clock :=
  { base with
    schedule := fun delay cancel fire => do
      base.schedule delay cancel fire
      arms.bump
    scheduleCancel := fun delay cancel fire onCancel => do
      let retire ← base.scheduleCancel delay cancel fire onCancel
      arms.bump
      pure retire }

/-- A public stop token: a fresh `Join Unit` cell and `Cancel` token. -/
def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def fireStop (stop : LeanIn.Task.Task Unit) : IO Unit :=
  LeanIn.Task.Cancel.cancel stop.token

/-- The bound address a route publishes, handed to the check's client once the group listens. -/
structure Announce where
  state : Std.Mutex (Option Std.Net.SocketAddress)
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit :=
  announce.state.atomically do
    set (some address)
    announce.cv.notifyAll

def Announce.wait (announce : Announce) : IO Std.Net.SocketAddress :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some address => return address
      | none =>
        throw (IO.userError "H2PinnedRecvContract: the route woke without a bound address"))

/-! ## In-memory response body sources and route launch -/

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

def eio {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  monadLift action

def launchRoute {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (handler : H2Handler Unit)
    (failures : Std.Mutex (Array FailureObservation))
    (options : H2Options) (announce : Announce) :
    IO (_root_.Task (Except IO.Error (Except IO.Error Unit))) := do
  let task ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH2 executor () 1 (LeanIn.Runtime.loopback 0) handler
          (recordFailure failures) options
          (count? := some 1)
          (announce := fun address _ => Announce.publish announce address)
      pure outcome)
    _root_.Task.Priority.dedicated
  pure task

/-- Drive one announced route with `drive`, await its task, and return its inner outcome.
The client shuts its connection in a `finally`; the route part stops the executor, awaits any
unsettled route task and stops the runtime in a `finally`. -/
def driveRoute {cap : Nat} (f : Failures) (part : String)
    (executor : LeanIn.Runtime.Executor cap) (announce : Announce)
    (server : _root_.Task (Except IO.Error (Except IO.Error Unit)))
    (drive : Std.Net.SocketAddress → IO Unit) :
    IO (Option (Except IO.Error Unit)) := do
  let outcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let settled ← IO.mkRef false
  let work : IO Unit :=
    try
      let address ← Announce.wait announce
      drive address
      let result ← IO.wait server
      settled.set true
      match result with
      | .error error => f.add s!"{part}: the route task failed: {describeError error}"
      | .ok outcome => outcomeRef.set (some outcome)
    catch error =>
      f.add s!"{part}: the part failed before its assertions: {describeError error}"
  try
    work
  finally
    try executor.stop catch _error => pure ()
    try
      if !(← settled.get) then
        let _ ← IO.wait server
        pure ()
      else pure ()
    catch _error => pure ()
    try LeanIn.Runtime.Io.stop catch _error => pure ()
  outcomeRef.get

/-! ## Pure frame encoding and decoding -/

abbrev Frame := Http.H2.Codec.Frame

def describeFrame (frame : Frame) : String :=
  "frame(type=" ++ reprStr frame.frameType ++ ", flags=" ++ toString frame.flags.raw
    ++ ", streamId=" ++ toString frame.streamId
    ++ ", payload=" ++ describeBytes frame.payload ++ ")"

def describeFrames (frames : Array Frame) : String :=
  "[" ++ String.intercalate ", " (frames.toList.map describeFrame) ++ "]"

def encodeFrame (frame : Frame) : Except String ByteArray :=
  match Http.H2.Codec.encode frame with
  | .ok bytes => .ok bytes
  | .error error => .error s!"cannot encode a check frame: {reprStr error}"

def encodeFrames (frames : Array Frame) : Except String ByteArray := do
  let mut out := ByteArray.empty
  for frame in frames do
    out := out ++ (← encodeFrame frame)
  return out

def headerField (name value : String) : Http.H2.Codec.Hpack.HeaderField :=
  ⟨name.toUTF8, value.toUTF8⟩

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

def decodeOneFrame (buffer : ByteArray) :
    Except String (Option (Frame × ByteArray)) :=
  match Http.H2.Codec.decode buffer 0 with
  | .ok (frame, consumed) => .ok (some (frame, buffer.extract consumed buffer.size))
  | .error .incompleteHeader => .ok none
  | .error (.incompletePayload _ _) => .ok none
  | .error error => .error s!"the server sent a frame the codec refused: {reprStr error}"

partial def decodeWireFramesGo (rest : ByteArray) (acc : Array Frame) :
    Except String (Array Frame) :=
  if rest.isEmpty then .ok acc
  else
    match decodeOneFrame rest with
    | .error message => .error message
    | .ok none => .error "the server sent trailing partial frame bytes"
    | .ok (some (frame, after)) => decodeWireFramesGo after (acc.push frame)

def decodeWireFrames (wire : ByteArray) : Except String (Array Frame) :=
  decodeWireFramesGo wire #[]

/-! ## Check-owned raw loopback client -/

def connectClient (address : Std.Net.SocketAddress) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  pure client

def sendBytes (client : Std.Async.TCP.Socket.Client) (bytes : ByteArray) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client bytes)

def shutdownClient (client : Std.Async.TCP.Socket.Client) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)

def readToEnd (client : Std.Async.TCP.Socket.Client) : IO ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 65536) with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

structure PeerClient where
  sock : Std.Async.TCP.Socket.Client
  buffer : IO.Ref ByteArray
  frames : IO.Ref (Array Frame)

def PeerClient.connect (address : Std.Net.SocketAddress) : IO PeerClient := do
  let sock ← connectClient address
  let buffer ← IO.mkRef (ByteArray.empty : ByteArray)
  let frames ← IO.mkRef (#[] : Array Frame)
  pure { sock := sock, buffer := buffer, frames := frames }

partial def PeerClient.nextFrame? (client : PeerClient) : IO (Option Frame) := do
  let buffer ← client.buffer.get
  match decodeOneFrame buffer with
  | .error message => throw (IO.userError message)
  | .ok (some (frame, rest)) => do
      client.buffer.set rest
      client.frames.modify fun frames => frames.push frame
      pure (some frame)
  | .ok none =>
      match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client.sock 65536) with
      | none => pure none
      | some chunk => do
          client.buffer.set (buffer ++ chunk)
          PeerClient.nextFrame? client

def PeerClient.nextFrame (client : PeerClient) : IO Frame := do
  match ← client.nextFrame? with
  | some frame => pure frame
  | none => throw (IO.userError "the server closed the connection before the expected frame")

def PeerClient.sendRaw (client : PeerClient) (bytes : ByteArray) : IO Unit :=
  sendBytes client.sock bytes

def PeerClient.sendFrames (client : PeerClient) (frames : Array Frame) : IO Unit := do
  match encodeFrames frames with
  | .error message => throw (IO.userError message)
  | .ok bytes => PeerClient.sendRaw client bytes

def PeerClient.sendHandshake (client : PeerClient)
    (settings : Array Http.H2.Codec.Settings.Setting) : IO Unit := do
  match clientHandshakeBytes settings with
  | .error message => throw (IO.userError message)
  | .ok bytes => PeerClient.sendRaw client bytes

def PeerClient.close (client : PeerClient) : IO Unit :=
  shutdownClient client.sock

/-- Run `body` with a fresh loopback client and shut the client's write side in a `finally`. -/
def withWireClient {α : Type} (address : Std.Net.SocketAddress)
    (body : PeerClient → IO α) : IO α := do
  let client ← PeerClient.connect address
  try
    body client
  finally
    try
      client.close
    catch _error => pure ()

/-! ## Response decoding over frames -/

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
  body : ByteArray := ByteArray.empty
  complete : Bool := false
  pending : Option (Bool × Array ByteArray) := none

def parseStatus (fields : Array (String × String)) : Option Nat :=
  fields.findSome? fun field =>
    if field.1 == ":status" then field.2.toNat? else none

def applyHeaderBlock (state : ResponseBuild) (block : ByteArray) (endStream : Bool) :
    Except String ResponseBuild := do
  let fields ← decodeHeaderBlock block
  match state.status with
  | none =>
      let status := parseStatus fields
      if status.isNone then throw "the response head carried no :status field"
      pure { state with status := status, complete := endStream }
  | some _ =>
      if !endStream then throw "a response trailers block did not carry END_STREAM"
      pure { state with complete := true }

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

partial def readResponse (client : PeerClient) (streamId : UInt32)
    (state : ResponseBuild) : IO ResponseBuild := do
  if state.complete then
    pure state
  else
    match ← client.nextFrame? with
    | none => throw (IO.userError "the server closed before the response completed")
    | some frame =>
        if frame.streamId != streamId then
          readResponse client streamId state
        else
          match feedFrameToResponse state frame with
          | .error message => throw (IO.userError message)
          | .ok next => readResponse client streamId next

structure DefaultObserved where
  firstFrame : Frame
  secondFrame : Frame
  response : ResponseBuild
  leftover : ByteArray

def defaultRequest : Frame :=
  headersFrame 1
    (requestFields "GET" "http" "h2.contract" "/h2-pinned-recv" #[]) true

/-- The order-fixed default-control client: send the preface and SETTINGS, read the two server
handshake frames, send the SETTINGS acknowledgement and one bodyless request, read the response to
END_STREAM, report any bytes buffered after it, and close. -/
def defaultClient (address : Std.Net.SocketAddress) : IO DefaultObserved := do
  let client ← PeerClient.connect address
  try
    client.sendHandshake Http.H2.clientSettings
    let firstFrame ← client.nextFrame
    let secondFrame ← client.nextFrame
    client.sendFrames #[Http.H2.Codec.Settings.ackFrame, defaultRequest]
    let response ← readResponse client 1 ({} : ResponseBuild)
    let leftover ← client.buffer.get
    pure
      { firstFrame := firstFrame, secondFrame := secondFrame, response := response,
        leftover := leftover }
  finally
    try
      client.close
    catch _error => pure ()

def checkServerSettingsFrame (f : Failures) (what : String) (options : H2Options)
    (frame : Frame) : IO Unit :=
  if frame.frameType != .settings || frame.streamId != 0
      || Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
    f.add s!"{what}: expected the server's initial SETTINGS frame, observed {describeFrame frame}"
  else
    match Http.H2.Codec.Settings.decode frame with
    | .error error =>
        f.add s!"{what}: the server's SETTINGS frame was refused: {reprStr error}"
    | .ok settings =>
        let expected := Http.H2.Server.advertisedSettings options.serverSettings
        if settings == expected then pure ()
        else f.add s!"{what}: expected settings {reprStr expected}, observed {reprStr settings}"

/-! ## Shared default-control part -/

def runDefaultControl (label : String) (f : Failures)
    (responseStatus : Nat) (responseBody : ByteArray) : IO Unit := do
  let part := s!"{label} default-control"
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let invocations ← IO.mkRef (0 : Nat)
  let handler : H2Handler Unit := fun _ _request => do
    eio (invocations.modify fun count => count + 1)
    pure (responseOf responseStatus responseBody)
  let options : H2Options := {}
  let expectedCleanCloseDetail : String :=
    reprStr ((Http.H2.Server.ServerError.transport Http.H2.TransportError.closed) :
      Http.H2.Server.ServerError)
  let server ← launchRoute executor handler failures options announce
  let firstFrameRef ← IO.mkRef (none : Option Frame)
  let secondFrameRef ← IO.mkRef (none : Option Frame)
  let responseRef ← IO.mkRef (none : Option ResponseBuild)
  let leftoverRef ← IO.mkRef (none : Option ByteArray)
  let outcome? ← driveRoute f part executor announce server (fun address => do
    let observed ← defaultClient address
    firstFrameRef.set (some observed.firstFrame)
    secondFrameRef.set (some observed.secondFrame)
    responseRef.set (some observed.response)
    leftoverRef.set (some observed.leftover))
  match ← firstFrameRef.get with
  | none => f.add s!"{part}: expected the server's SETTINGS frame, observed none"
  | some frame =>
      checkServerSettingsFrame f s!"{part}: the server's SETTINGS frame" options frame
  match ← secondFrameRef.get with
  | none => f.add s!"{part}: expected the server's SETTINGS acknowledgement, observed none"
  | some frame =>
      let expected := Http.H2.Codec.Settings.ackFrame
      f.checkThat s!"{part}: the server acknowledges the client's SETTINGS"
        s!"expected {describeFrame expected}, observed {describeFrame frame}"
        (frame == expected)
  match ← responseRef.get with
  | none => f.add s!"{part}: expected a parsed response, observed none"
  | some response => do
      f.checkThat s!"{part}: the response parses to the scripted status"
        s!"expected some {responseStatus}, observed {reprStr response.status}"
        (response.status == some responseStatus)
      f.checkEqBytes s!"{part}: the response parses to the scripted body bytes"
        responseBody response.body
  match ← leftoverRef.get with
  | none => pure ()
  | some leftover =>
      f.checkEqBytes s!"{part}: no trailing bytes after the complete response"
        ByteArray.empty leftover
  f.checkEqNat s!"{part}: the handler invocation count" 1 (← invocations.get)
  f.checkFailures s!"{part}: the failure register records the clean-close connection failure"
    #[FailureObservation.connection expectedCleanCloseDetail]
    (← snapshotFailures failures)
  match outcome? with
  | none => pure ()
  | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome

/-! ## Row 1 — `h2-reader-stop-typed` -/

def h2ReaderStopTyped : IO Bool := do
  let label := "h2-reader-stop-typed"
  let f ← Failures.new
  let responseStatus : Nat := 200
  let responseBody : ByteArray := "h2-reader-stop-control-body".toUTF8
  let expectedStopDetail : String :=
    reprStr ((Http.H2.Server.ServerError.transport
      (Http.H2.TransportError.readFailed "the HTTP/2 connection read was stopped")) :
      Http.H2.Server.ServerError)
  let stopPart : IO Unit := do
    let part := s!"{label} stop"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let invocations ← IO.mkRef (0 : Nat)
    let stop ← newStop
    fireStop stop
    let handler : H2Handler Unit := fun _ _request => do
      eio (invocations.modify fun count => count + 1)
      pure (responseOf responseStatus responseBody)
    let readControls : PinnedReadControls := { stop? := some stop }
    let options : H2Options := { readControls := readControls }
    let server ← launchRoute executor handler failures options announce
    let wireRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withWireClient address fun client => do
        let wire ← readToEnd client.sock
        wireRef.set wire)
    let wire ← wireRef.get
    match decodeWireFrames wire with
    | .error message =>
        f.add s!"{part}: the client's read-to-end did not decode as complete frames: {message}"
    | .ok frames =>
        f.checkThat s!"{part}: the wire carries no HEADERS or DATA frame"
          s!"observed frames {describeFrames frames}"
          (frames.all fun frame =>
            frame.frameType != .headers && frame.frameType != .data)
    f.checkFailures s!"{part}: the failure register" #[FailureObservation.connection expectedStopDetail]
      (← snapshotFailures failures)
    f.checkEqNat s!"{part}: the handler invocation count" 0 (← invocations.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try stopPart catch error =>
    f.add s!"{label} stop: the part failed before its assertions: {describeError error}"
  try runDefaultControl label f responseStatus responseBody catch error =>
    f.add s!"{label} default-control: the part failed before its assertions: {describeError error}"
  f.finish label

/-! ## Row 2 — `h2-reader-deadline-typed` -/

def h2ReaderDeadlineTyped : IO Bool := do
  let label := "h2-reader-deadline-typed"
  let f ← Failures.new
  let responseStatus : Nat := 200
  let responseBody : ByteArray := "h2-reader-deadline-control-body".toUTF8
  let expectedDeadlineDetail : String :=
    reprStr ((Http.H2.Server.ServerError.transport
      (Http.H2.TransportError.readFailed "the HTTP/2 connection read expired")) :
      Http.H2.Server.ServerError)
  let deadlinePart : IO Unit := do
    let part := s!"{label} deadline"
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let invocations ← IO.mkRef (0 : Nat)
    let hc ← LeanIn.Runtime.HarnessClock.new
    let baseClock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let arms ← ArmCounter.new
    let clock := recordingClock baseClock arms
    let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
    let handler : H2Handler Unit := fun _ _request => do
      eio (invocations.modify fun count => count + 1)
      pure (responseOf responseStatus responseBody)
    let readControls : PinnedReadControls :=
      { clock? := some clock, readDeadline? := some bound }
    let options : H2Options := { readControls := readControls }
    let server ← launchRoute executor handler failures options announce
    let wireRef ← IO.mkRef ByteArray.empty
    let outcome? ← driveRoute f part executor announce server (fun address => do
      withWireClient address fun client => do
        arms.waitAbove 0
        let _ ← LeanIn.Runtime.HarnessClock.advance hc
        let wire ← readToEnd client.sock
        wireRef.set wire)
    let wire ← wireRef.get
    match decodeWireFrames wire with
    | .error message =>
        f.add s!"{part}: the client's read-to-end did not decode as complete frames: {message}"
    | .ok frames =>
        f.checkThat s!"{part}: the wire carries no HEADERS or DATA frame"
          s!"observed frames {describeFrames frames}"
          (frames.all fun frame =>
            frame.frameType != .headers && frame.frameType != .data)
        f.checkThat s!"{part}: any decoded wire frame is GOAWAY"
          s!"observed frames {describeFrames frames}"
          (frames.all fun frame => frame.frameType == .goAway)
    f.checkFailures s!"{part}: the failure register"
      #[FailureObservation.connection expectedDeadlineDetail]
      (← snapshotFailures failures)
    f.checkEqNat s!"{part}: the handler invocation count" 0 (← invocations.get)
    match outcome? with
    | none => pure ()
    | some outcome => f.checkRouteOk s!"{part}: the route outcome" outcome
  try deadlinePart catch error =>
    f.add s!"{label} deadline: the part failed before its assertions: {describeError error}"
  try runDefaultControl label f responseStatus responseBody catch error =>
    f.add s!"{label} default-control: the part failed before its assertions: {describeError error}"
  f.finish label

end H2PinnedRecvContract

open H2PinnedRecvContract

def main : IO UInt32 := do
  let stopOk ← h2ReaderStopTyped
  let deadlineOk ← h2ReaderDeadlineTyped
  if stopOk && deadlineOk then do
    IO.println "H2 pinned receive contract: all rows passed"
    pure 0
  else do
    IO.println "H2 pinned receive contract: at least one row failed"
    pure 1

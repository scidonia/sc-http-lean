/-
  The HTTP/2 response-pump real-execution trace contract.

  The actor is this contract executable driving the public `HttpServerLeanin.serveH2` route on a
  check-owned loopback connection with a check-owned raw HTTP/2 client built on the public
  `Http.H2.Codec`, scripted handlers returning check-owned gated `Http.BodySource` responses,
  check-owned IO latches gating the `openReader`/`next` callbacks, one-shot gates, and the public
  `H2Failure` callback register. The recorded boundaries are the client-observed
  wire frames, the `BodySource` callbacks, the scripted handler entry/completion records, and the
  failure callback register. Internal mailbox offer/wake/cursor/task-spawn ordering and the stage
  instrument are private and not observed.

  The reference traces are the paired projections recorded from a real execution of the base
  (hand-CPS) H2 bytes with the same fixture bytes; the live traces are recorded from the migrated
  bytes' execution. `tracePair` must report every live trace paired with its frozen reference
  trace with `firstDivergence = none`, and a deliberately diverged constructed control must be
  rejected at its constructed event.

  `--emit-trace` runs the same four recording fixtures and prints the live traces, so the
  reference traces can be captured from an isolated base copy.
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

namespace PumpTraceContract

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

/-- The HTTP/2 response-pump trace surface. -/
def pumpSurface : String := "http-server-leanin.h2.pump-shells"

/-! ## Check-owned gates and IO latches -/

/-- A one-shot EAsync gate over a bounded channel: closing it releases every waiter, and a
waiter that arrives after the close returns immediately. -/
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

/-- A one-shot blocking IO latch over a mutex and condition variable, so a `BodySource` callback
can block until the check releases it. Releasing before a wait makes the wait return at once. -/
structure IOLatch where
  state : Std.Mutex Bool
  cv : Std.Condvar

def IOLatch.new : IO IOLatch := do
  let state ← Std.Mutex.new false
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def IOLatch.release (latch : IOLatch) : IO Unit :=
  latch.state.atomically do
    set true
    latch.cv.notifyAll

def IOLatch.wait (latch : IOLatch) : IO Unit :=
  latch.state.atomicallyOnce latch.cv
    (pred := do return (← get))
    (k := do return ())

def eio {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  monadLift action

/-! ## Trace-event helpers at the check-owned boundaries -/

def bytesToText (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => text
  | none => s!"<{bytes.size} octets>"

def recordClientHead (recorder : Recorder) (subject : String) (status : Nat)
    (endStream : Bool) : IO Unit :=
  recorder.emit .stageExit "h2.client" subject
    s!"head:status={status}:endStream={endStream}"

def recordClientData (recorder : Recorder) (subject : String) (bytes : ByteArray)
    (last : Bool) : IO Unit :=
  recorder.emit .stageExit "h2.client" subject
    s!"data:last={last}:piece={bytesToText bytes}"

def recordSourceOpenRequested (recorder : Recorder) : IO Unit :=
  recorder.emit .stageEnter "h2.source" "open" "requested"

def recordSourceOpenOpened (recorder : Recorder) : IO Unit :=
  recorder.emit .stageExit "h2.source" "open" "opened"

def recordSourcePieceEntered (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageEnter "h2.source" subject "entered"

def recordSourcePieceRequested (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageEnter "h2.source" subject "requested"

def recordSourcePiece (recorder : Recorder) (subject : String) : IO Unit :=
  recorder.emit .stageExit "h2.source" subject "piece"

def recordSourcePullRequested (recorder : Recorder) : IO Unit :=
  recorder.emit .stageEnter "h2.source" "pull" "requested"

def recordSourcePullRefused (recorder : Recorder) : IO Unit :=
  recorder.emit .stageExit "h2.source" "pull" "refused"

def recordFailureConnection (recorder : Recorder) (detail : String) : IO Unit :=
  recorder.emit .stageExit "h2.failure" "connection" detail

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

def rstStreamFrame (streamId : UInt32) (errorCode : UInt32) : Frame :=
  { frameType := .rstStream, flags := Http.H2.Codec.Flags.none, streamId := streamId,
    payload := u32Bytes errorCode }

def settingsFrame (settings : Array Http.H2.Codec.Settings.Setting) : Except String Frame :=
  match Http.H2.Codec.Settings.frame settings with
  | .ok frame => .ok frame
  | .error error => .error s!"cannot encode check SETTINGS: {reprStr error}"

def clientHandshakeBytes (settings : Array Http.H2.Codec.Settings.Setting) :
    Except String ByteArray := do
  let frame ← settingsFrame settings
  let bytes ← encodeFrame frame
  return Http.H2.connectionPreface ++ bytes

def decodeHeaderBlock (block : ByteArray) : Except String (Array (String × String)) :=
  match Http.H2.Codec.Hpack.decodeHeaders (Http.H2.Codec.Bytes.Slice.ofByteArray block)
      (1 <<< 20) Http.H2.Codec.Hpack.DynamicTable.empty 4096 with
  | .error error => .error s!"the server's header block was unreadable HPACK: {reprStr error}"
  | .ok (fields, _) =>
      .ok (fields.map fun field => (bytesToText field.name, bytesToText field.value))

def parseStatus (fields : Array (String × String)) : Option Nat :=
  fields.findSome? fun field =>
    if field.1 == ":status" then field.2.toNat? else none

def regularFields (fields : Array (String × String)) : Array (String × String) :=
  fields.filter fun field => !field.1.startsWith ":"

def checkHeadFrame (label : String) (frame : Frame) (streamId : UInt32)
    (expectedStatus : Nat) (expectedEndStream : Bool) : IO Unit := do
  if frame.frameType != .headers then
    throw (IO.userError
      s!"{label}: expected a HEADERS frame, got {reprStr frame.frameType}")
  if frame.streamId != streamId then
    throw (IO.userError
      s!"{label}: expected stream {streamId}, got {frame.streamId}")
  let block ← match Http.H2.Codec.applicationPayload? frame with
    | .ok block => pure block
    | .error error => throw (IO.userError s!"{label}: malformed HEADERS frame: {reprStr error}")
  let fields ← match decodeHeaderBlock block with
    | .ok fields => pure fields
    | .error message => throw (IO.userError s!"{label}: {message}")
  let status ← match parseStatus fields with
    | some status => pure status
    | none => throw (IO.userError s!"{label}: the response head carried no :status field")
  let endStream := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
  if status != expectedStatus then
    throw (IO.userError
      s!"{label}: expected status {expectedStatus}, got {status}")
  if endStream != expectedEndStream then
    throw (IO.userError
      s!"{label}: expected endStream {expectedEndStream}, got {endStream}")

def readDataFrame (label : String) (frame : Frame) (streamId : UInt32) :
    IO (ByteArray × Bool) := do
  if frame.frameType != .data then
    throw (IO.userError s!"{label}: expected a DATA frame, got {reprStr frame.frameType}")
  if frame.streamId != streamId then
    throw (IO.userError s!"{label}: expected stream {streamId}, got {frame.streamId}")
  let payload ← match Http.H2.Codec.applicationPayload? frame with
    | .ok payload => pure payload
    | .error error => throw (IO.userError s!"{label}: malformed DATA frame: {reprStr error}")
  let last := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
  pure (payload, last)

structure PeerClient where
  sock : LeanIn.Net.Tcp.Client
  buffer : IO.Ref ByteArray
  frames : IO.Ref (Array Frame)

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
  let frames ← eio (IO.mkRef (#[] : Array Frame))
  pure { sock := sock, buffer := buffer, frames := frames }

partial def PeerClient.nextFrame? (client : PeerClient) :
    LeanIn.Task.EAsync IO.Error (Option Frame) := do
  let buffer ← eio client.buffer.get
  match decodeOneFrame buffer with
  | .error message => throw (.userError message)
  | .ok (some (frame, rest)) => do
      eio (client.buffer.set rest)
      eio (client.frames.modify fun frames => frames.push frame)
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

partial def PeerClient.drainToClose (client : PeerClient) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← PeerClient.nextFrame? client with
  | none => pure ()
  | some _ => PeerClient.drainToClose client

/-- Read one stream's response frames, ignoring frames for other streams (which the client frame
log still records). -/
structure WireResponse where
  status : Option Nat := none
  fields : Array (String × String) := #[]
  body : ByteArray := ByteArray.empty
  endStream : Bool := false
deriving Inhabited

partial def readResponseFrom (client : PeerClient) (streamId : UInt32)
    (status? : Option Nat) (fields : Array (String × String)) (body : ByteArray) :
    LeanIn.Task.EAsync IO.Error WireResponse := do
  match ← PeerClient.nextFrame? client with
  | none => throw (.userError
      s!"the server closed before the response for stream {streamId} completed")
  | some frame =>
      if frame.streamId != streamId then
        readResponseFrom client streamId status? fields body
      else
        match frame.frameType with
        | .headers =>
            let block ← match Http.H2.Codec.applicationPayload? frame with
              | .ok block => pure block
              | .error error =>
                  throw (.userError s!"malformed HEADERS frame: {reprStr error}")
            let headerFields ← match decodeHeaderBlock block with
              | .ok headerFields => pure headerFields
              | .error message => throw (.userError message)
            let endStream :=
              Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
            let status := parseStatus headerFields
            let fields := regularFields headerFields
            if endStream then
              pure { status := status, fields := fields, body := body, endStream := true }
            else
              readResponseFrom client streamId status fields body
        | .data =>
            let payload ← match Http.H2.Codec.applicationPayload? frame with
              | .ok payload => pure payload
              | .error error =>
                  throw (.userError s!"malformed DATA frame: {reprStr error}")
            let endStream :=
              Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
            if endStream then
              pure { status := status?, fields := fields, body := body ++ payload,
                     endStream := true }
            else
              readResponseFrom client streamId status? fields (body ++ payload)
        | _ => readResponseFrom client streamId status? fields body

def readResponse (client : PeerClient) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error WireResponse :=
  readResponseFrom client streamId none #[] ByteArray.empty

def responseOutcome (response : WireResponse) : String :=
  let statusText :=
    match response.status with
    | some code => toString code
    | none => "none"
  s!"response:status={statusText}:body={bytesToText response.body}:endStream={response.endStream}"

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
      | none => return (Except.error (.userError
          "the route startup wait woke without a state")))

def routePort (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

/-- Serve one connection through the public `serveH2` route on a fresh executor, run the check's
loopback client on its own carrier loop and executor against the published address, and return the
client's result once the route and client have both finished. The client program closes its
connection so the count-bounded route can drain. -/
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
  | .error error =>
      executor.stop
      pure (Except.error error)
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

/-! ## Check-owned response body sources -/

/-- A gated two-piece response source: `openReader` and the second `next` block on check-owned
IO latches; the second pull announces its entry and, once released, records the supplied piece
and closes the returned gate. The third pull reports the end without recording an event. -/
def gatedTwoPieceSource (recorder : Recorder) (openLatch secondLatch : IOLatch)
    (secondEntered piece2Returned : Gate) (firstPiece secondPiece : ByteArray) :
    BodySource :=
  { length := some (firstPiece.size + secondPiece.size)
    openReader := do
      IOLatch.wait openLatch
      recordSourceOpenRequested recorder
      recordSourceOpenOpened recorder
      let cursor ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← cursor.get
        cursor.set (index + 1)
        if index == 0 then do
          recordSourcePieceEntered recorder "piece-1"
          recordSourcePiece recorder "piece-1"
          pure (.piece firstPiece)
        else if index == 1 then do
          recordSourcePieceRequested recorder "piece-2"
          Gate.close secondEntered
          IOLatch.wait secondLatch
          recordSourcePiece recorder "piece-2"
          Gate.close piece2Returned
          pure (.piece secondPiece)
        else
          pure .end } }

/-- A gated failing response source: `openReader` blocks on a check-owned IO latch, then `next`
records the pull and returns a fixed error detail. -/
def failingSource (recorder : Recorder) (openLatch : IOLatch) (detail : String) :
    BodySource :=
  { length := some 4
    openReader := do
      IOLatch.wait openLatch
      recordSourceOpenOpened recorder
      pure { next := do
        recordSourcePullRequested recorder
        recordSourcePullRefused recorder
        pure (.error detail) } }

/-- A response source that records a liveness promise if `openReader` is ever called. -/
def livenessSource (openCalled : IO.Promise Unit) : BodySource :=
  { length := some 4
    openReader := do
      IO.Promise.resolve () openCalled
      pure { next := pure .end } }

def responseOfSource (statusCode : Nat) (source : BodySource) : Http.Server.Response :=
  { status := { code := statusCode }, headers := #[], body := some source }

def bodylessResponse (statusCode : Nat) : Http.Server.Response :=
  { status := { code := statusCode }, headers := #[], body := none }

/-! ## Row recorders -/

def piece1 : ByteArray := "abcd".toUTF8
def piece2 : ByteArray := "efgh".toUTF8
def sourceFailureDetail : String := "body pull failed"

/-- Record the lookahead-gated-pull row: a two-piece source whose open and second pull are
gated; the client reads the head, releases the open latch, releases the second pull after its
entry signal, and reads the two DATA frames in order after the second piece returns. -/
def recordLookaheadRow : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let openLatch ← IOLatch.new
  let secondLatch ← IOLatch.new
  let secondEntered ← Gate.new
  let piece2Returned ← Gate.new
  let source :=
    gatedTwoPieceSource recorder openLatch secondLatch secondEntered piece2Returned
      piece1 piece2
  let handler : H2Handler Unit := fun _ _ => pure (responseOfSource 200 source)
  let options : H2Options := { dispatch := .mailbox }
  match ← serveRoute handler (fun _ => pure ()) options
      (lookaheadClient recorder openLatch secondLatch secondEntered piece2Returned) with
  | .error error =>
      throw (IO.userError s!"the lookahead-gated-pull route failed: {error}")
  | .ok () => pure ()
  recorder.snapshot pumpSurface
where
  lookaheadClient (recorder : Recorder) (openLatch secondLatch : IOLatch)
      (secondEntered piece2Returned : Gate) (port : Nat) :
      LeanIn.Task.EAsync IO.Error Unit := do
    let peer ← PeerClient.connect port
    try
      peer.sendHandshake Http.H2.clientSettings
      let _ ← peer.nextFrame
      let _ ← peer.nextFrame
      peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
      peer.sendFrames #[requestFrame 1 "GET" "/lookahead" true]
      let head ← peer.nextFrame
      eio (checkHeadFrame "lookahead head" head 1 200 false)
      eio (recordClientHead recorder "stream-1" 200 false)
      eio (IOLatch.release openLatch)
      Gate.wait secondEntered
      eio (IOLatch.release secondLatch)
      Gate.wait piece2Returned
      let frame1 ← peer.nextFrame
      let (payload1, last1) ← eio (readDataFrame "lookahead piece-1" frame1 1)
      if payload1 != piece1 || last1 then
        throw (.userError
          s!"the first DATA frame was {reprStr (bytesToText payload1)} last={last1}")
      eio (recordClientData recorder "stream-1" payload1 false)
      let frame2 ← peer.nextFrame
      let (payload2, last2) ← eio (readDataFrame "lookahead piece-2" frame2 1)
      if payload2 != piece2 || !last2 then
        throw (.userError
          s!"the second DATA frame was {reprStr (bytesToText payload2)} last={last2}")
      eio (recordClientData recorder "stream-1" payload2 true)
      let frames ← eio peer.frames.get
      let dataFrames := frames.filter fun frame =>
        frame.streamId == 1 && frame.frameType == .data
      if dataFrames.size != 2 then
        throw (.userError
          s!"the frame-observation detector saw {dataFrames.size} stream-1 DATA frames")
      peer.close
    catch error =>
      try peer.close catch _ => pure ()
      throw error

/-- Record the reset-during-pull row: stream 1's second pull is gated; the client resets stream
1 and requests bodyless stream 3, reads the sibling response, releases the pull, waits for the
source to supply the second piece, and asserts no stream-1 DATA frame was observed. -/
def recordResetRow : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let openLatch ← IOLatch.new
  let secondLatch ← IOLatch.new
  let secondEntered ← Gate.new
  let piece2Returned ← Gate.new
  let source :=
    gatedTwoPieceSource recorder openLatch secondLatch secondEntered piece2Returned
      piece1 piece2
  let sibling : Http.Server.Response := bodylessResponse 200
  let handler : H2Handler Unit := fun _ request => do
    if request.streamId == 1 then
      pure (responseOfSource 200 source)
    else if request.streamId == 3 then
      pure sibling
    else
      throw (IO.userError s!"unexpected stream {request.streamId}")
  let options : H2Options := { dispatch := .mailbox }
  match ← serveRoute handler (fun _ => pure ()) options
      (resetClient recorder openLatch secondLatch secondEntered piece2Returned) with
  | .error error =>
      throw (IO.userError s!"the reset-during-pull route failed: {error}")
  | .ok () => pure ()
  recorder.snapshot pumpSurface
where
  resetClient (recorder : Recorder) (openLatch secondLatch : IOLatch)
      (secondEntered piece2Returned : Gate) (port : Nat) :
      LeanIn.Task.EAsync IO.Error Unit := do
    let peer ← PeerClient.connect port
    try
      peer.sendHandshake Http.H2.clientSettings
      let _ ← peer.nextFrame
      let _ ← peer.nextFrame
      peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
      peer.sendFrames #[requestFrame 1 "GET" "/reset-during-pull" true]
      let head ← peer.nextFrame
      eio (checkHeadFrame "reset head" head 1 200 false)
      eio (recordClientHead recorder "stream-1" 200 false)
      eio (IOLatch.release openLatch)
      Gate.wait secondEntered
      peer.sendFrames
        #[rstStreamFrame 1 8, requestFrame 3 "GET" "/sibling" true]
      let sibling ← readResponse peer 3
      if sibling.status != some 200 then
        throw (.userError s!"the sibling response status was {reprStr sibling.status}")
      if !sibling.body.isEmpty || !sibling.endStream then
        throw (.userError
          s!"the sibling response body was not empty/endStream")
      eio (recorder.emit .stageExit "h2.client" "stream-3"
        (responseOutcome sibling))
      eio (IOLatch.release secondLatch)
      Gate.wait piece2Returned
      let frames ← eio peer.frames.get
      let stream1Data := frames.filter fun frame =>
        frame.streamId == 1 && frame.frameType == .data
      if !stream1Data.isEmpty then
        throw (.userError
          s!"the reset stream observed {stream1Data.size} stream-1 DATA frames")
      peer.close
    catch error =>
      try peer.close catch _ => pure ()
      throw error

/-- Record the source-failure row: the source opens after the head is observed and its first
pull refuses; the connection-level failure callback records the detail and releases the client,
which drains the GOAWAY and connection end before closing. -/
def recordSourceFailureRow : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let openLatch ← IOLatch.new
  let failureSignal ← Gate.new
  let source := failingSource recorder openLatch sourceFailureDetail
  let handler : H2Handler Unit := fun _ _ => pure (responseOfSource 200 source)
  let onFailure : H2Failure → IO Unit := fun failure => do
    match failure with
    | .connection detail =>
        recordFailureConnection recorder detail
        Gate.close failureSignal
    | .stream _ _ => pure ()
  let options : H2Options := { dispatch := .mailbox }
  match ← serveRoute handler onFailure options
      (sourceFailureClient recorder openLatch failureSignal) with
  | .error error =>
      throw (IO.userError s!"the source-failure route failed: {error}")
  | .ok () => pure ()
  let trace ← recorder.snapshot pumpSurface
  match trace.events.find? (fun event =>
      event.seam == "h2.failure" && event.subject == "connection") with
  | none =>
      throw (IO.userError "the failure callback recorded no connection-level failure")
  | some event =>
      if !event.outcome.contains sourceFailureDetail then
        throw (IO.userError
          s!"the connection failure detail {reprStr event.outcome} does not contain the source detail")
  pure trace
where
  sourceFailureClient (recorder : Recorder) (openLatch : IOLatch)
      (failureSignal : Gate) (port : Nat) :
      LeanIn.Task.EAsync IO.Error Unit := do
    let peer ← PeerClient.connect port
    try
      peer.sendHandshake Http.H2.clientSettings
      let _ ← peer.nextFrame
      let _ ← peer.nextFrame
      peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
      peer.sendFrames #[requestFrame 1 "GET" "/source-failure" true]
      let head ← peer.nextFrame
      eio (checkHeadFrame "failure head" head 1 200 false)
      eio (recordClientHead recorder "stream-1" 200 false)
      eio (IOLatch.release openLatch)
      Gate.wait failureSignal
      peer.drainToClose
      let frames ← eio peer.frames.get
      let stream1Data := frames.filter fun frame =>
        frame.streamId == 1 && frame.frameType == .data
      if !stream1Data.isEmpty then
        throw (.userError
          s!"the failed stream observed {stream1Data.size} stream-1 DATA frames")
      let goAways := frames.filter fun frame => frame.frameType == .goAway
      if goAways.size != 1 then
        throw (.userError
          s!"the connection close observed {goAways.size} GOAWAY frames")
      match goAways[0]? with
      | none => throw (.userError "the connection close observed no GOAWAY frame")
      | some goAway =>
          if goAway.payload.size < 8 then
            throw (.userError s!"the GOAWAY payload was {goAway.payload.size} octets")
          let code := Http.H2.readUInt32 goAway.payload 4
          eio (recorder.emit .stageExit "h2.client" "connection"
            s!"goaway:error-code={code.toNat}:connection-end")
      peer.close
    catch error =>
      try peer.close catch _ => pure ()
      throw error

/-- Record the head-only-policy row: a HEAD request with a response carrying a body source
whose openReader resolves a liveness promise; the client reads the HEADERS with END_STREAM and
closes, and the row asserts the source was never opened. -/
def recordHeadOnlyRow : IO TracePair.Trace := do
  let recorder ← Recorder.new .machine
  let openCalled ← (IO.Promise.new : IO (IO.Promise Unit))
  let source := livenessSource openCalled
  let handler : H2Handler Unit := fun _ _ => do
    eio (recorder.emit .stageEnter "h2.handler" "stream-1" "entered")
    eio (recorder.emit .stageExit "h2.handler" "stream-1" "completed")
    pure (responseOfSource 200 source)
  let options : H2Options := { dispatch := .mailbox }
  match ← serveRoute handler (fun _ => pure ()) options
      (headOnlyClient recorder) with
  | .error error =>
      throw (IO.userError s!"the head-only-policy route failed: {error}")
  | .ok () => pure ()
  if ← openCalled.isResolved then
    throw (IO.userError "the head-only response opened the body source")
  recorder.snapshot pumpSurface
where
  headOnlyClient (recorder : Recorder) (port : Nat) :
      LeanIn.Task.EAsync IO.Error Unit := do
    let peer ← PeerClient.connect port
    try
      peer.sendHandshake Http.H2.clientSettings
      let _ ← peer.nextFrame
      let _ ← peer.nextFrame
      peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
      peer.sendFrames #[requestFrame 1 "HEAD" "/head-only" true]
      let head ← peer.nextFrame
      eio (checkHeadFrame "head-only head" head 1 200 true)
      eio (recordClientHead recorder "stream-1" 200 true)
      peer.close
    catch error =>
      try peer.close catch _ => pure ()
      throw error

/-! ## The frozen reference traces (recorded from the base bytes) -/

/-- The frozen reference trace of the lookahead-gated-pull row, recorded from the isolated base
bytes with the same fixture bytes. The event forms are tagged `.reference`; the paired
projection is the recorded crossing order. -/
def lookaheadReferenceTrace : TracePair.Trace :=
  { surface := pumpSurface
    events := [
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "head:status=200:endStream=false" },
      { form := .reference
        kind := .stageEnter
        seam := "h2.source"
        subject := "open"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "h2.source"
        subject := "open"
        outcome := "opened" },
      { form := .reference
        kind := .stageEnter
        seam := "h2.source"
        subject := "piece-1"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h2.source"
        subject := "piece-1"
        outcome := "piece" },
      { form := .reference
        kind := .stageEnter
        seam := "h2.source"
        subject := "piece-2"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "h2.source"
        subject := "piece-2"
        outcome := "piece" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "data:last=false:piece=abcd" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "data:last=true:piece=efgh" } ] }

/-- The frozen reference trace of the reset-during-pull row, recorded from the isolated base
bytes with the same fixture bytes. -/
def resetReferenceTrace : TracePair.Trace :=
  { surface := pumpSurface
    events := [
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "head:status=200:endStream=false" },
      { form := .reference
        kind := .stageEnter
        seam := "h2.source"
        subject := "open"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "h2.source"
        subject := "open"
        outcome := "opened" },
      { form := .reference
        kind := .stageEnter
        seam := "h2.source"
        subject := "piece-1"
        outcome := "entered" },
      { form := .reference
        kind := .stageExit
        seam := "h2.source"
        subject := "piece-1"
        outcome := "piece" },
      { form := .reference
        kind := .stageEnter
        seam := "h2.source"
        subject := "piece-2"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-3"
        outcome := "response:status=200:body=:endStream=true" },
      { form := .reference
        kind := .stageExit
        seam := "h2.source"
        subject := "piece-2"
        outcome := "piece" } ] }

/-- The frozen reference trace of the source-failure row, recorded from the isolated base bytes
with the same fixture bytes. -/
def sourceFailureReferenceTrace : TracePair.Trace :=
  { surface := pumpSurface
    events := [
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "head:status=200:endStream=false" },
      { form := .reference
        kind := .stageExit
        seam := "h2.source"
        subject := "open"
        outcome := "opened" },
      { form := .reference
        kind := .stageEnter
        seam := "h2.source"
        subject := "pull"
        outcome := "requested" },
      { form := .reference
        kind := .stageExit
        seam := "h2.source"
        subject := "pull"
        outcome := "refused" },
      { form := .reference
        kind := .stageExit
        seam := "h2.failure"
        subject := "connection"
        outcome := "Http.H2.Server.ServerError.invalidEvent \"body pull failed\"" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "connection"
        outcome := "goaway:error-code=2:connection-end" } ] }

/-- The frozen reference trace of the head-only-policy row, recorded from the isolated base
bytes with the same fixture bytes. -/
def headOnlyReferenceTrace : TracePair.Trace :=
  { surface := pumpSurface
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
        outcome := "completed" },
      { form := .reference
        kind := .stageExit
        seam := "h2.client"
        subject := "stream-1"
        outcome := "head:status=200:endStream=true" } ] }

def lookaheadDivergentTrace : TracePair.Trace :=
  { surface := pumpSurface
    events := lookaheadReferenceTrace.events.filter fun event =>
      !(event.seam == "h2.source" && event.subject == "piece-1"
        && event.outcome == "piece") }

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

def lookaheadPairingCase : IO Bool :=
  pairingCase "h2-pump-lookahead-gated-pull-pairs" pumpSurface
    recordLookaheadRow lookaheadReferenceTrace

def resetPairingCase : IO Bool :=
  pairingCase "h2-pump-reset-during-pull-pairs" pumpSurface
    recordResetRow resetReferenceTrace

def sourceFailurePairingCase : IO Bool :=
  pairingCase "h2-pump-source-failure-pairs" pumpSurface
    recordSourceFailureRow sourceFailureReferenceTrace

def headOnlyPairingCase : IO Bool :=
  pairingCase "h2-pump-head-only-policy-pairs" pumpSurface
    recordHeadOnlyRow headOnlyReferenceTrace

def lookaheadDivergentExpected : TracePair.Divergence :=
  .event 4
    { kind := .stageExit
      seam := "h2.source"
      subject := "piece-1"
      outcome := "piece" }
    { kind := .stageEnter
      seam := "h2.source"
      subject := "piece-2"
      outcome := "requested" }

def divergentControlCase : IO Bool :=
  runCase "h2-pump-divergent-rejected" fun failures => do
    let rejected ← failures.eq
      "h2-pump-divergent-rejected: tracePair reports the divergent control unpaired"
      false (TracePair.tracePair lookaheadReferenceTrace lookaheadDivergentTrace)
    let divergence ← failures.eq
      "h2-pump-divergent-rejected: firstDivergence names the constructed event"
      (some lookaheadDivergentExpected)
      (TracePair.firstDivergence lookaheadReferenceTrace lookaheadDivergentTrace)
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
  let lookahead ← recordLookaheadRow
  let reset ← recordResetRow
  let sourceFailure ← recordSourceFailureRow
  let headOnly ← recordHeadOnlyRow
  renderTrace "pump-lookahead-gated-pull" lookahead
  renderTrace "pump-reset-during-pull" reset
  renderTrace "pump-source-failure" sourceFailure
  renderTrace "pump-head-only-policy" headOnly
  let nonEmpty := !lookahead.events.isEmpty && !reset.events.isEmpty
    && !sourceFailure.events.isEmpty && !headOnly.events.isEmpty
  let selfPairs := TracePair.tracePair lookahead lookahead
    && TracePair.tracePair reset reset
    && TracePair.tracePair sourceFailure sourceFailure
    && TracePair.tracePair headOnly headOnly
  let divergent :=
    { lookahead with
      events := lookahead.events.filter fun event =>
        !(event.seam == "h2.source" && event.subject == "piece-1"
          && event.outcome == "piece") }
  let divergentRejected := !(TracePair.tracePair lookahead divergent)
  let divergenceExact := TracePair.firstDivergence lookahead divergent ==
    some lookaheadDivergentExpected
  IO.println s!"DETECTOR-CONTROL selfPairs={selfPairs} divergentRejected={divergentRejected} divergenceExact={divergenceExact}"
  IO.println s!"FIXTURE-WORKS nonEmpty={nonEmpty}"
  pure (if nonEmpty && selfPairs && divergentRejected && divergenceExact then 0 else 1)

def runContract : IO UInt32 := do
  let lookahead ← lookaheadPairingCase
  let reset ← resetPairingCase
  let sourceFailure ← sourceFailurePairingCase
  let headOnly ← headOnlyPairingCase
  let divergent ← divergentControlCase
  pure (if lookahead && reset && sourceFailure && headOnly && divergent then 0 else 1)

end PumpTraceContract

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--emit-trace"] => PumpTraceContract.emitTraces
  | _ => PumpTraceContract.runContract

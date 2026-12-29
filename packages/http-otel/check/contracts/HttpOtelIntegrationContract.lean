/-
  Loopback integration contract for the `http-otel` package adapters wired into the public
  client and server telemetry configurations.

  Actor: an application configuring the public `TransportLeanin.Client.Standalone` and
  `TransportLeanin.Client.Client` telemetry observers, the public `HttpServerLeanin` H1
  serving route with an application `ServerTelemetry` glue around `HttpOtel.ServerAdapter`,
  the public `H2Options`/`H2InlineOptions` routes with `HttpOtel.ServerH2Adapter`, and
  `HttpOtel.compose` with an application observer. Check-owned loopback peers speak real
  HTTP/1.1 or h2c bytes on `127.0.0.1` ephemeral ports.

  Boundary: public client/server configuration values, public H1/H2 route options and
  telemetry glue records, public `HttpOtel` adapters and composition, public
  `Http.Telemetry.Observer` callbacks, public v0.4.0 `Otel` handles, and the loopback wire
  bytes/headers. No private adapter/route state, public network, LLM, or tracked fixture is
  reached.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `I1`: public client telemetry configs (Standalone and Client) over loopback HTTP/1.1.
  * `I2`: public H1 serving route with `ServerTelemetry` glue around `ServerAdapter`.
  * `I3`: public H2 `H2Options`/`H2InlineOptions` routes with `ServerH2Adapter`.
  * `I4`: application composition over loopback with custom OTel instruments and log.
  * `I5`: client ambient/explicit parenting and destination-role redaction over loopback.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-otel/check/contracts && lake build http-otel-integration-contract && lake exe http-otel-integration-contract'
-/
import HttpOtel
import Http.H1
import Http.H2
import Http.Server
import Http.Telemetry
import Http.Value
import Http.Protocol
import Http.Wire
import Http.Policy.Retry
import Http.Policy.Redirect
import HttpServerLeanin
import TransportLeanin
import TransportLeanin.Client
import Otel.Observer
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex

set_option maxRecDepth 10000

namespace LeanIn.Task.EAsync

/-- Lift an `IO` action into `EAsync IO.Error`. -/
def ofIO {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  monadLift action

end LeanIn.Task.EAsync

open Http
open HttpServerLeanin

namespace H2CheckPeer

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

def dataFrame (streamId : UInt32) (bytes : ByteArray) (endStream : Bool := false) : Frame :=
  { frameType := .data,
    flags := if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none,
    streamId := streamId, payload := bytes }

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
      | .ok () => Announce.fail announce Announce.earlyCompletionMessage
      | .error error => Announce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))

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

def PeerClient.close (client : PeerClient) : LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.close client.sock

partial def drainAllFrames (peer : PeerClient) (acc : Array Frame := #[]) :
    LeanIn.Task.EAsync IO.Error (Array Frame) := do
  match ← PeerClient.nextFrame? peer with
  | none => pure acc
  | some frame => drainAllFrames peer (acc.push frame)

def bytesToText (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => text
  | none => s!"<{bytes.size} bytes>"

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
      | none => throw (.userError "the server closed before the requested response completed")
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
  headersFrame spec.streamId spec.fields endStream

private def routeStartup {α : Type}
    (serve : Std.Net.SocketAddress → (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit) →
      IO Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let announce ← Announce.new
  let server ← IO.asTask (do
      try
        serve (LeanIn.Runtime.loopback 0) (fun address _ => Announce.publish announce address)
        pure ()
      catch error =>
        Announce.fail announce error
        throw error) _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => pure (.error error)
  | .ok address => do
    let port :=
      match address with
      | .v4 bound => bound.port.toNat
      | .v6 bound => bound.port.toNat
    let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error α ← try
          LeanIn.Runtime.runOn loop clientExecutor (client port)
        catch error => pure (.error error)
      clientExecutor.stop
      pure result
    let served : Except IO.Error Unit ← IO.wait server
    LeanIn.Runtime.Io.stop
    match served with
    | .ok () => pure outcome
    | .error error => pure (.error error)

def withMailboxRoute {α : Type} (connections : Nat)
    (handler : H2StreamingHandler Unit)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  routeStartup (fun address announce => do
      let (_, outcome) ←
        serveH2CarrierGroupPinnedStreaming executor () 1 address handler onFailure options
          (count? := some connections) (announce := announce)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error) client

def withInlineRoute {α : Type} (connections : Nat)
    (handler : H2StreamingHandler Unit)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  routeStartup (fun address announce => do
      let (_, outcome) ←
        serveH2CarrierGroupPinnedStreamingInline executor () 1 address handler onFailure options
          (count? := some connections) (announce := announce)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error) client

end H2CheckPeer

open HttpOtel
open H2CheckPeer

namespace HttpOtelIntegrationContract

/-! ## Reporting -/

initialize failCountRef : IO.Ref Nat ← IO.mkRef 0

private def report (label : String) (ok : Bool) (detail : String := "") : IO Bool := do
  if ok then do
    IO.println s!"PASS {label}"
    (← IO.getStdout).flush
    pure true
  else do
    failCountRef.modify fun n => n + 1
    IO.println s!"FAIL {label}: {detail}"
    (← IO.getStdout).flush
    pure false

private def endsWithZero (n : Nat) : Bool := n == 0

/-! ## Recording OTel telemetry probe -/

private structure InstrumentCall where
  kind : String
  name : String
  description : String
  unit : String

private inductive RecordedMetricValue where
  | number (value : Otel.MetricNumber)
  | float (value : Float)
deriving Repr

private structure MetricRecord where
  kind : String
  name : String
  value : RecordedMetricValue
  attributes : Otel.Attributes

private instance : Inhabited MetricRecord :=
  ⟨{ kind := "", name := "", value := .float 0.0, attributes := [] }⟩

private structure SpanStartRecord where
  index : Nat
  name : String
  parent? : Option Otel.SpanContext
  kind : Otel.SpanKind
  attributes : Otel.Attributes
  links : List Otel.Link
  context : Otel.SpanContext

private structure TelemetryProbe where
  telemetry : Otel.Telemetry
  meterCalls : IO.Ref (Array InstrumentCall)
  metricRecords : IO.Ref (Array MetricRecord)
  spanStarts : IO.Ref (Array SpanStartRecord)
  spanAttributes : IO.Ref (Array (Nat × Otel.Attributes))
  spanStatuses : IO.Ref (Array (Nat × Otel.Status))
  spanEnds : IO.Ref (Array Nat)
  logRecords : IO.Ref (Array Otel.LogRecord)
  monoReads : IO.Ref Nat
  monoStep : Nat
  traceState : String
  clock : Otel.Clock

private def mkTelemetryProbe (monoStep : Nat := 500_000_000)
    (traceState : String := "vendor=state") : IO TelemetryProbe := do
  let baseTraceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let baseCtx := (Otel.SpanContext.parse? baseTraceparent traceState).getD
    { traceId := { hi := 1, lo := 2 }
      spanId := { value := 3 }
      flags := 1
      traceState := traceState }
  let meterCalls ← IO.mkRef (#[] : Array InstrumentCall)
  let metricRecords ← IO.mkRef (#[] : Array MetricRecord)
  let noteFactory (kind name description unit : String) : IO Unit := do
    meterCalls.modify fun xs =>
      xs.push { kind := kind, name := name, description := description, unit := unit }
  let meter : Otel.Meter :=
    { scope := { name := "http-otel-integration-contract" }
      counter := fun name opts => do
        noteFactory "counter" name opts.description opts.unit
        pure
          { record := fun number attrs =>
              metricRecords.modify fun xs =>
                xs.push { kind := "counter", name := name,
                          value := .number number, attributes := attrs } }
      upDownCounter := fun name opts => do
        noteFactory "upDownCounter" name opts.description opts.unit
        pure
          { record := fun number attrs =>
              metricRecords.modify fun xs =>
                xs.push { kind := "upDownCounter", name := name,
                          value := .number number, attributes := attrs } }
      gauge := fun name opts => do
        noteFactory "gauge" name opts.description opts.unit
        pure
          { record := fun number attrs =>
              metricRecords.modify fun xs =>
                xs.push { kind := "gauge", name := name,
                          value := .number number, attributes := attrs } }
      histogram := fun name opts => do
        noteFactory "histogram" name opts.description opts.unit
        pure
          { record := fun value attrs =>
              metricRecords.modify fun xs =>
                xs.push { kind := "histogram", name := name,
                          value := .float value, attributes := attrs } } }
  let logRecords ← IO.mkRef (#[] : Array Otel.LogRecord)
  let logQueue : Otel.ExportQueue Otel.LogRecord :=
    { enqueue := fun record => do
        logRecords.modify fun xs => xs.push record
        pure true
      flush := pure ()
      shutdown := pure ()
      stats := pure ({} : Otel.ExportQueueStats) }
  let logger : Otel.Logger :=
    { scope := { name := "http-otel-integration-contract" }
      resource := {}
      clock := Otel.Clock.fixed 1000
      queue := some logQueue }
  let spanStarts ← IO.mkRef (#[] : Array SpanStartRecord)
  let spanAttributes ← IO.mkRef (#[] : Array (Nat × Otel.Attributes))
  let spanStatuses ← IO.mkRef (#[] : Array (Nat × Otel.Status))
  let spanEnds ← IO.mkRef (#[] : Array Nat)
  let spanSeq ← IO.mkRef (0 : Nat)
  let tracer : Otel.Tracer :=
    { isInert := false
      startSpanImpl := fun name parent? kind attributes links => do
        let seq ← spanSeq.get
        spanSeq.set (seq + 1)
        let index := seq
        let traceId :=
          match parent? with
          | some parent => if parent.isValid then parent.traceId else baseCtx.traceId
          | none => baseCtx.traceId
        let state :=
          match parent? with
          | some parent => if parent.traceState.isEmpty then traceState else parent.traceState
          | none => traceState
        let ctx : Otel.SpanContext :=
          { traceId := traceId
            spanId := { value := UInt64.ofNat (seq + 1) }
            flags := 1
            traceState := state }
        spanStarts.modify fun xs =>
          xs.push
            { index := index, name := name, parent? := parent?, kind := kind,
              attributes := attributes, links := links, context := ctx }
        pure
          { context := ctx
            isRecording := true
            recordAttribute := fun key value =>
              spanAttributes.modify fun xs => xs.push (index, [(key, value)])
            recordAttributes := fun attrs => do
              if !attrs.isEmpty then
                spanAttributes.modify fun xs => xs.push (index, attrs)
            recordEvent := fun _ _ => pure ()
            recordLink := fun _ _ => pure ()
            updateName := fun _ => pure ()
            setStatus := fun status =>
              spanStatuses.modify fun xs => xs.push (index, status)
            recordException := fun _ _ _ _ => pure ()
            endSpan := do
              spanEnds.modify fun xs => xs.push index } }
  let monoReads ← IO.mkRef (0 : Nat)
  let clock : Otel.Clock :=
    { nowUnixNanos := pure 1000
      monoNanos := do
        let n ← monoReads.get
        monoReads.set (n + 1)
        pure (n * monoStep) }
  let telemetry : Otel.Telemetry :=
    { tracer := tracer, logger := logger, meter := meter }
  pure
    { telemetry := telemetry
      meterCalls := meterCalls
      metricRecords := metricRecords
      spanStarts := spanStarts
      spanAttributes := spanAttributes
      spanStatuses := spanStatuses
      spanEnds := spanEnds
      logRecords := logRecords
      monoReads := monoReads
      monoStep := monoStep
      traceState := traceState
      clock := clock }

private def observerOn (probe : TelemetryProbe) (slowThresholdMs : Nat := 10_000) :
    IO Otel.Observer :=
  Otel.Observer.withTelemetry probe.telemetry
    { slowThresholdMs := slowThresholdMs, clock := probe.clock }

private def strAttr (key value : String) : String × Otel.Value := (key, .string value)
private def intAttr (key : String) (value : Nat) : String × Otel.Value :=
  (key, .int (Int.ofNat value))
private def doubleAttr (key : String) (value : Float) : String × Otel.Value :=
  (key, .double value)

private def findAttr? (attrs : Otel.Attributes) (key : String) : Option Otel.Value :=
  Otel.Attributes.find? attrs key

private def containsSubstring (haystack needle : String) : Bool :=
  !needle.isEmpty && (haystack.splitOn needle).length > 1

private partial def valueMentions (needle : String) : Otel.Value → Bool
  | .string text => containsSubstring text needle
  | .int value => containsSubstring (toString value) needle
  | .array elems => elems.any (valueMentions needle)
  | .kvlist entries =>
      entries.any fun entry =>
        containsSubstring entry.1 needle || valueMentions needle entry.2
  | _ => false

private def attrsMention (attrs : Otel.Attributes) (needle : String) : Bool :=
  attrs.any fun entry =>
    containsSubstring entry.1 needle || valueMentions needle entry.2

private def valueEqualsNumber (value : RecordedMetricValue) (expected : Otel.MetricNumber) :
    Bool :=
  match value with
  | .number actual => actual == expected
  | .float _ => false

private def valueEqualsFloat (value : RecordedMetricValue) (expected : Float) : Bool :=
  match value with
  | .float actual => actual == expected
  | .number _ => false

private def metricIs (record : MetricRecord) (kind name : String)
    (number? : Option Otel.MetricNumber) (float? : Option Float)
    (attrs : Otel.Attributes) : Bool :=
  record.kind == kind && record.name == name && record.attributes == attrs &&
    (match number? with
     | some expected => valueEqualsNumber record.value expected
     | none => true) &&
    (match float? with
     | some expected => valueEqualsFloat record.value expected
     | none => true)

private def metricsNamed (records : Array MetricRecord) (name : String) :
    Array MetricRecord :=
  records.filter fun record => record.name == name

private def spanStart? (probe : TelemetryProbe) (index : Nat) :
    IO (Option SpanStartRecord) := do
  pure (← probe.spanStarts.get)[index]?

private def probeSpanAttrs (probe : TelemetryProbe) (index : Nat) : IO Otel.Attributes := do
  let entries ← probe.spanAttributes.get
  pure (entries.foldl (init := ([] : Otel.Attributes)) fun acc entry =>
    if entry.1 == index then acc ++ entry.2 else acc)

private def probeSpanStatus? (probe : TelemetryProbe) (index : Nat) :
    IO (Option Otel.Status) := do
  let statuses ← probe.spanStatuses.get
  pure (statuses.findSome? fun entry =>
    if entry.1 == index then some entry.2 else none)

private def probeMentions (probe : TelemetryProbe) (needle : String) : IO Bool := do
  let metrics ← probe.metricRecords.get
  let logs ← probe.logRecords.get
  let starts ← probe.spanStarts.get
  let endAttrs ← probe.spanAttributes.get
  let statuses ← probe.spanStatuses.get
  let metricHit := metrics.any fun record => attrsMention record.attributes needle
  let logHit := logs.any fun record =>
    valueMentions needle record.body || attrsMention record.attributes needle
  let startHit := starts.any fun start =>
    containsSubstring start.name needle || attrsMention start.attributes needle
  let endHit := endAttrs.any fun entry => attrsMention entry.2 needle
  let statusHit := statuses.any fun entry => containsSubstring entry.2.message needle
  pure (metricHit || logHit || startHit || endHit || statusHit)

private def probeLogCount (probe : TelemetryProbe) : IO Nat := do
  pure (← probe.logRecords.get).size

private def headerPairsOf (headers : Array Header) : Array (String × String) :=
  headers.map fun header => (header.name, header.value)

private def findHeader? (pairs : Array (String × String)) (name : String) : Option String :=
  pairs.findSome? fun pair =>
    if pair.1.toLower == name.toLower then some pair.2 else none

private def sameSpanContext (a b : Otel.SpanContext) : Bool :=
  a.traceId == b.traceId && a.spanId == b.spanId && a.flags == b.flags &&
    a.traceState == b.traceState

private def traceContextOf (ctx : Otel.SpanContext) : LeanIn.TraceContext :=
  { traceIdHi := ctx.traceId.hi
    traceIdLo := ctx.traceId.lo
    spanId := ctx.spanId.value
    flags := ctx.flags
    traceState := ctx.traceState }

private def sameTraceContext (a b : LeanIn.TraceContext) : Bool :=
  a.traceIdHi == b.traceIdHi && a.traceIdLo == b.traceIdLo && a.spanId == b.spanId &&
    a.flags == b.flags && a.traceState == b.traceState

/-! ## H1 loopback route and raw HTTP client helpers -/

private partial def drainPinnedBody (next : LeanIn.Runtime.Pinned (Http.BodyRead))
    (acc : ByteArray := ByteArray.empty) : LeanIn.Runtime.Pinned ByteArray := do
  match ← next with
  | .piece piece => drainPinnedBody next (acc ++ piece)
  | .end => pure acc
  | .error detail => throw (.userError detail)

private def withH1Route {α : Type} (connections : Nat)
    (handler : PinnedStreamingHandler Unit)
    (telemetry? : Option ServerTelemetry)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server ← IO.asTask (do
      try
        let (_, outcome) ←
          serveH1CarrierGroupPinnedStreaming executor () 1 (LeanIn.Runtime.loopback 0) handler
            (count? := some connections)
            (announce := fun address _ => Announce.publish announce address)
            (telemetry? := telemetry?)
        match outcome with
        | .ok () => pure ()
        | .error error => throw error
      catch error =>
        Announce.fail announce error
        throw error) _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => pure (.error error)
  | .ok address => do
    let port :=
      match address with
      | .v4 bound => bound.port.toNat
      | .v6 bound => bound.port.toNat
    let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error α ← try
          LeanIn.Runtime.runOn loop clientExecutor (client port)
        catch error => pure (.error error)
      clientExecutor.stop
      pure result
    let _served : Except IO.Error Unit ← IO.wait server
    LeanIn.Runtime.Io.stop
    pure outcome

private def headerLines (fields : List (String × String)) : String :=
  String.join (fields.map fun entry => entry.1 ++ ": " ++ entry.2 ++ "\r\n")

private def requestWithBody (method target : String) (fields : List (String × String))
    (body : ByteArray := ByteArray.empty) : ByteArray :=
  (method ++ " " ++ target ++ " HTTP/1.1\r\n" ++ headerLines fields ++ "\r\n").toUTF8 ++ body

private def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

private def withTcpClient {α : Type} (port : Nat)
    (k : LeanIn.Net.Tcp.Client → LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error α := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let outcome : Except IO.Error α ← try
      let value ← k client
      pure (.ok value)
    catch error =>
      pure (.error error)
  let closed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close client
      pure (.ok ())
    catch error =>
      pure (.error error)
  match outcome with
  | .error error => throw error
  | .ok value =>
      match closed with
      | .ok () => pure value
      | .error error => throw error

private partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) (received : Nat) :
    LeanIn.Task.EAsync IO.Error (Nat × ByteArray) := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      let bytes? ← LeanIn.Net.Tcp.recv client 65536 (some 5000)
      pure (.ok bytes?)
    catch error =>
      pure (.error error)
  match incoming with
  | .error error =>
      throw (.userError s!"the receive failed before a complete response: {error}")
  | .ok none =>
      throw (.userError s!"the peer closed before a complete response ({received} bytes arrived)")
  | .ok (some bytes) =>
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        throw (.userError s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        throw (.userError "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body (received + bytes.size)
    | .data chunk next =>
        let body := body ++ chunk
        match next.phase with
        | .complete =>
            match next.head? with
            | none => throw (.userError "the served response did not deliver a parsed head")
            | some head => pure (head.status.code, body)
        | _ =>
            readResponseLoop client next body (received + bytes.size)

private def readOneResponse (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error (Nat × ByteArray) :=
  readResponseLoop client (Http.Wire.DecoderState.initialFor .get) ByteArray.empty 0

private def readToClose (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    let incoming : Except IO.Error (Option ByteArray) ← try
        pure (.ok (← LeanIn.Net.Tcp.recv client 65536 (some 5000)))
      catch error => pure (.error error)
    match incoming with
    | .error _ => reading := false
    | .ok none => reading := false
    | .ok (some bytes) => wire := wire ++ bytes
  pure wire

private def exchangeRaw (port : Nat) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Nat × ByteArray) :=
  withTcpClient port fun client => do
    LeanIn.Net.Tcp.send client bytes
    readOneResponse client

private def exchangeToClose (port : Nat) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray :=
  withTcpClient port fun client => do
    LeanIn.Net.Tcp.send client bytes
    readToClose client

/-! ## Public client configuration helpers -/

abbrev Push := LeanIn.Task.Item → BaseIO Unit
abbrev RunOutcome := Except (Http.Session.Failure TransportLeanin.Client.Error) Response

private def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

private def loopbackOrigin (port : Nat) : IO Http.Client.Origin := do
  let url : Url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError "the loopback URL has no canonical origin")
  | some origin => pure origin

private def makeStandaloneConfig (port : Nat)
    (retry : Http.Policy.Retry.Policy Nat := {})
    (telemetry : Http.Telemetry.Observer := ({} : Http.Telemetry.Observer)) :
    IO TransportLeanin.Client.Standalone.Config := do
  let origin ← loopbackOrigin port
  pure {
    destination :=
      { origin := origin
        protocol := .http1
        retry := retry
        maxBodyBytes := 4096 }
    maxConnections := 1
    pendingLimit := 64
    drainDeadlineMs := 5000
    telemetry := telemetry }

private def makeClientConfig (telemetry : Http.Telemetry.Observer :=
    ({} : Http.Telemetry.Observer)) : TransportLeanin.Client.Config :=
  { connection := { protocol := .http1, recvChunkSize := 65536 }
    maxBodyBytes := 4096
    maxConnections := 1
    pendingLimit := 64
    drainDeadlineMs := 5000
    telemetry := telemetry }

private def mkHeaders (pairs : List (String × String)) : IO (Array Header) :=
  pairs.toArray.mapM fun pair => do
    match Header.of? pair.1 pair.2 with
    | .ok header => pure header
    | .error error => throw (IO.userError s!"invalid header {pair.1}: {reprStr error}")

private def makeRequest (method : Method) (port : Nat) (path : String)
    (headers : List (String × String) := []) (body : ByteArray := ByteArray.empty) :
    IO Request := do
  let hs ← mkHeaders headers
  pure { method := method
         url := { scheme := "http", host := "127.0.0.1", port := some port, path := path }
         headers := hs
         body := body }

private def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

private def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

private def runUnpinnedIO {α : Type} (push : Push) (action : IO α) :
    LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _task ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

private def runStandalone {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls)
    (config : TransportLeanin.Client.Standalone.Config) (request : Request) :
    LeanIn.Task.Async RunOutcome := do
  match ← TransportLeanin.Client.Standalone.new e config controls with
  | .error error => pure (.error (.transport error))
  | .ok standalone => do
      let outcome ← TransportLeanin.Client.Standalone.run standalone request
      let _ ← TransportLeanin.Client.Standalone.close standalone
      pure outcome

private def runClientOnce {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls) (push : Push)
    (config : TransportLeanin.Client.Config) (request : Request) :
    LeanIn.Task.Async RunOutcome := do
  match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e config controls) with
  | .error error => pure (.error (.transport error))
  | .ok client => do
      let outcome ← TransportLeanin.Client.Client.run client request
      let _ ← runUnpinnedIO push (TransportLeanin.Client.Client.close client)
      pure outcome

private def isOk200 (outcome : RunOutcome) (body : ByteArray) : Bool :=
  match outcome with
  | .ok response => response.status.code == 200 && response.body == body
  | .error _ => false

/-! ## H1 request observation handler (used as loopback peer and as target route) -/

private structure H1Observed where
  method : String
  target : String
  headers : Array (String × String)
  body : ByteArray
deriving Repr, BEq, Inhabited

private instance : Inhabited Http.Telemetry.PayloadObservation :=
  ⟨{ hop := 0, attempt := 0, direction := .request, bytes := 0 }⟩

private instance : Inhabited Http.Telemetry.ClientLifecycle :=
  ⟨{ method := .get,
      url := { scheme := "http", host := "127.0.0.1", port := none, path := "/" },
      outcome := .failure .other, retries := 0, redirects := 0, bytes := {} }⟩

private instance : Inhabited Http.Telemetry.ServerLifecycle :=
  ⟨{ method := none, routeTemplate := none, outcome := .failure .parse, bytes := {} }⟩

private instance : Inhabited HttpServerLeanin.H2StreamTelemetry :=
  ⟨{ streamId := 0, method := .get, routeTemplate := none }⟩

private def observeH1Request (request : PinnedRequest) :
    LeanIn.Runtime.Pinned H1Observed := do
  let body ← drainPinnedBody request.body.next
  let pairs := request.head.headers.map fun header => (header.name, header.value)
  pure
    { method := request.head.method.toString
      target := request.head.target
      headers := pairs
      body := body }

private def h1PeerHandler (observed : IO.Ref (Array H1Observed))
    (counter : IO.Ref Nat) : PinnedStreamingHandler Unit :=
  fun () request => do
    let obs ← observeH1Request request
    pinnedIO do
      observed.modify fun xs => xs.push obs
      counter.modify fun n => n + 1
    let path := request.head.target
    if path.startsWith "/retry" then
      let n ← pinnedIO (counter.get)
      if n % 2 == 1 then
        pure (responseOf 503 "retry".toUTF8)
      else
        pure (responseOf 200 "retried".toUTF8)
    else if path.endsWith "empty" then
      pure (responseOf 200 ByteArray.empty)
    else if path.endsWith "notfound" then
      pure (responseOf 404 "missing".toUTF8)
    else if path.endsWith "unavailable" then
      pure (responseOf 503 "unavailable".toUTF8)
    else
      pure (responseOf 200 "ok".toUTF8)

/-! ## I1 — public client telemetry configuration over loopback -/

private def clientRun (port : Nat)
    (mode : String)
    (observer : Http.Telemetry.Observer)
    (method : Method) (path : String) (body : ByteArray := ByteArray.empty) :
    LeanIn.Task.EAsync IO.Error RunOutcome := do
  let config ← LeanIn.Task.EAsync.ofIO (makeStandaloneConfig port (telemetry := observer))
  let request ← LeanIn.Task.EAsync.ofIO (makeRequest method port path [] body)
  let e ← LeanIn.Task.EAsync.ofIO (LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1)
  let controls ← LeanIn.Task.EAsync.ofIO (freshControlsIO e)
  let result ← LeanIn.Task.EAsync.ofIO (IO.mkRef (none : Option RunOutcome))
  let driver : LeanIn.Task.Async Unit := do
    let _ := mode
    let outcome ← runStandalone e controls config request
    LeanIn.Task.Async.ofIO (result.set (some outcome))
  let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.runCarriers e 1 driver)
  match ← LeanIn.Task.EAsync.ofIO result.get with
  | some outcome => pure outcome
  | none => throw (.userError "the standalone driver did not produce a result")

private def clientFacadeRun (port : Nat)
    (observer : Http.Telemetry.Observer)
    (method : Method) (path : String) (body : ByteArray := ByteArray.empty) :
    LeanIn.Task.EAsync IO.Error RunOutcome := do
  let config := makeClientConfig (telemetry := observer)
  let request ← LeanIn.Task.EAsync.ofIO (makeRequest method port path [] body)
  let e ← LeanIn.Task.EAsync.ofIO (LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1)
  let controls ← LeanIn.Task.EAsync.ofIO (freshControlsIO e)
  let push := LeanIn.Runtime.sharedPush e
  let result ← LeanIn.Task.EAsync.ofIO (IO.mkRef (none : Option RunOutcome))
  let driver : LeanIn.Task.Async Unit := do
    let outcome ← runClientOnce e controls push config request
    LeanIn.Task.Async.ofIO (result.set (some outcome))
  let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.runCarriers e 1 driver)
  match ← LeanIn.Task.EAsync.ofIO result.get with
  | some outcome => pure outcome
  | none => throw (.userError "the facade driver did not produce a result")

private def runEAsyncIO {α : Type} (action : LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
    let result : Except IO.Error α ← try
        LeanIn.Runtime.runOn loop e action
      catch error => pure (.error error)
    e.stop
    pure result
  LeanIn.Runtime.Io.stop
  pure outcome

private def checkI1 : IO Bool := do
  let mut ok := true
  -- Row A: enabled Standalone POST with request and response payloads.
  let observedA ← IO.mkRef (#[] : Array H1Observed)
  let counterA ← IO.mkRef (0 : Nat)
  let probeA ← mkTelemetryProbe
  let obsA ← observerOn probeA
  let adapterA ← ClientAdapter.new obsA
  let resultA ← withH1Route 1 (h1PeerHandler observedA counterA) none fun port =>
    clientRun port "standalone" adapterA.observer .post "/items/1" "abc".toUTF8
  match resultA with
  | .error error => ok := (← report "I1.A-standalone-enabled" false s!"{error}") && ok
  | .ok outcome => do
      let wire ← observedA.get
      let starts ← probeA.spanStarts.get
      let metrics ← probeA.metricRecords.get
      let logs ← probeLogCount probeA
      let spanOk :=
        match starts[0]? with
        | some start =>
            match wire[0]? with
            | some req =>
                let tp := findHeader? req.headers "traceparent"
                let ts := findHeader? req.headers "tracestate"
                match tp, ts with
                | some tpValue, some tsValue =>
                    match Otel.SpanContext.parse? tpValue tsValue with
                    | some parsed => sameSpanContext parsed start.context
                    | none => false
                | _, _ => false
            | none => false
        | none => false
      ok := (← report "I1.A-standalone-enabled-outcome-200-body"
        (isOk200 outcome "ok".toUTF8)) && ok
      ok := (← report "I1.A-standalone-span-context-equals-wire-traceparent"
        (starts.size == 1 && spanOk)) && ok
      let names := metrics.map fun r => r.name
      let expectedNames :=
        #["http.client.active_requests", "http.client.active_requests",
          "http.client.request.body.size", "http.client.response.body.size",
          "http.client.request.duration"]
      let orderOk :=
        metrics.size == 5 &&
        metricIs metrics[0]! "upDownCounter" "http.client.active_requests"
          (some (.int 1)) none metrics[0]!.attributes &&
        metricIs metrics[1]! "upDownCounter" "http.client.active_requests"
          (some (.int (-1))) none metrics[1]!.attributes &&
        names == expectedNames
      ok := (← report "I1.A-standalone-completion-order-active-body" orderOk
        s!"got {reprStr names}") && ok
      let bodyReqOk :=
        metrics.size == 5 &&
        valueEqualsFloat metrics[2]!.value 3.0 &&
        valueEqualsFloat metrics[3]!.value 2.0 &&
        findAttr? metrics[0]!.attributes "http.request.method" ==
          some (.string "POST")
      ok := (← report "I1.A-standalone-body-bytes-exact" bodyReqOk) && ok
      let durationOk :=
        metrics.size == 5 &&
        valueEqualsFloat metrics[4]!.value 0.5 &&
        findAttr? metrics[4]!.attributes "http.response.status_code" ==
          some (.int 200)
      ok := (← report "I1.A-standalone-duration-seconds-and-status" durationOk) && ok
      ok := (← report "I1.A-standalone-no-logs-success" (logs == 0)) && ok
  -- Row B: enabled Client facade on 404 (decimal errorType, no error log).
  let observedB ← IO.mkRef (#[] : Array H1Observed)
  let counterB ← IO.mkRef (0 : Nat)
  let probeB ← mkTelemetryProbe
  let obsB ← observerOn probeB
  let adapterB ← ClientAdapter.new obsB
  let resultB ← withH1Route 1 (h1PeerHandler observedB counterB) none fun port =>
    clientFacadeRun port adapterB.observer .get "/notfound"
  match resultB with
  | .error error => ok := (← report "I1.B-client-facade-404" false s!"{error}") && ok
  | .ok outcome => do
      let wire ← observedB.get
      let starts ← probeB.spanStarts.get
      let metrics ← probeB.metricRecords.get
      let logs ← probeLogCount probeB
      let statusOk :=
        match outcome with
        | .ok response => response.status.code == 404 && response.body == "missing".toUTF8
        | .error _ => false
      let wireTraceOk :=
        match starts[0]?, wire[0]? with
        | some start, some req =>
            match findHeader? req.headers "traceparent",
                findHeader? req.headers "tracestate" with
            | some tp, some ts =>
                match Otel.SpanContext.parse? tp ts with
                | some parsed => sameSpanContext parsed start.context
                | none => false
            | _, _ => false
        | _, _ => false
      let durationAttrsOk :=
        metrics.size == 5 &&
        findAttr? metrics[4]!.attributes "error.type" == some (.string "404") &&
        findAttr? metrics[4]!.attributes "http.response.status_code" == some (.int 404)
      ok := (← report "I1.B-client-404-outcome-and-trace" (statusOk && wireTraceOk)) && ok
      ok := (← report "I1.B-client-404-error-type-decimal" durationAttrsOk) && ok
      ok := (← report "I1.B-client-404-no-error-log" (logs == 0)) && ok
  -- Row C: disabled observer records nothing and injects no W3C headers.
  let observedC ← IO.mkRef (#[] : Array H1Observed)
  let counterC ← IO.mkRef (0 : Nat)
  let probeC ← mkTelemetryProbe
  let obsCRaw ← observerOn probeC
  let adapterC ← ClientAdapter.new { obsCRaw with enabled := false }
  let resultC ← withH1Route 1 (h1PeerHandler observedC counterC) none fun port =>
    clientRun port "standalone" adapterC.observer .get "/empty"
  match resultC with
  | .error error => ok := (← report "I1.C-disabled-observer" false s!"{error}") && ok
  | .ok outcome => do
      let wire ← observedC.get
      let noTrace := wire.all fun req =>
        (findHeader? req.headers "traceparent").isNone &&
        (findHeader? req.headers "tracestate").isNone
      let emptyRecords :=
        (← probeC.spanStarts.get).isEmpty &&
        (← probeC.metricRecords.get).isEmpty &&
        (← probeC.logRecords.get).isEmpty &&
        (← probeC.monoReads.get) == 0
      ok := (← report "I1.C-disabled-observer-200-empty-no-headers"
        (isOk200 outcome ByteArray.empty && noTrace && emptyRecords)) && ok
  -- Row D: inert default matches disabled wire shape.
  let observedD ← IO.mkRef (#[] : Array H1Observed)
  let counterD ← IO.mkRef (0 : Nat)
  let inertObserver : Http.Telemetry.Observer := {}
  let resultD ← withH1Route 1 (h1PeerHandler observedD counterD) none fun port =>
    clientRun port "standalone" inertObserver .get "/empty"
  match resultD with
  | .error error => ok := (← report "I1.D-inert-default" false s!"{error}") && ok
  | .ok outcome => do
      let wireC ← observedC.get
      let wireD ← observedD.get
      let nonHost (headers : Array (String × String)) :=
        headers.filter fun pair => pair.1.toLower != "host"
      let sameWire :=
        wireC.size == 1 && wireD.size == 1 &&
        wireC[0]!.method == wireD[0]!.method &&
        wireC[0]!.target == wireD[0]!.target &&
        nonHost wireC[0]!.headers == nonHost wireD[0]!.headers &&
        wireC[0]!.body == wireD[0]!.body &&
        (findHeader? wireC[0]!.headers "host").isSome &&
        (findHeader? wireD[0]!.headers "host").isSome
      ok := (← report "I1.D-inert-default-identical-wire"
        (isOk200 outcome ByteArray.empty && sameWire &&
         (findHeader? wireD[0]!.headers "traceparent").isNone)
        s!"ok200={isOk200 outcome ByteArray.empty} sameWire={sameWire} wireC={reprStr wireC} wireD={reprStr wireD}") && ok
  -- Row E: retry via public client config keeps one span and records resend count.
  let observedE ← IO.mkRef (#[] : Array H1Observed)
  let counterE ← IO.mkRef (0 : Nat)
  let probeE ← mkTelemetryProbe
  let obsE ← observerOn probeE
  let adapterE ← ClientAdapter.new obsE
  let retryPolicy : Http.Policy.Retry.Policy Nat :=
    { maxAttempts := 2, initialDelayMs := 0, maxDelayMs := 0, jitterCapMs := 0,
      retryableCodes := [503] }
  let resultE ← withH1Route 1 (h1PeerHandler observedE counterE) none fun port => do
    let config ← LeanIn.Task.EAsync.ofIO
      (makeStandaloneConfig port (retry := retryPolicy) (telemetry := adapterE.observer))
    let request ← LeanIn.Task.EAsync.ofIO (makeRequest .get port "/retry")
    let e ← LeanIn.Task.EAsync.ofIO (LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1)
    let controls ← LeanIn.Task.EAsync.ofIO (freshControlsIO e)
    let result ← LeanIn.Task.EAsync.ofIO (IO.mkRef (none : Option RunOutcome))
    let driver : LeanIn.Task.Async Unit := do
      let outcome ← runStandalone e controls config request
      LeanIn.Task.Async.ofIO (result.set (some outcome))
    let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.runCarriers e 1 driver)
    match ← LeanIn.Task.EAsync.ofIO result.get with
    | some outcome => pure outcome
    | none => throw (.userError "the retry driver did not produce a result")
  match resultE with
  | .error error => ok := (← report "I1.E-retry-resend" false s!"{error}") && ok
  | .ok outcome => do
      let wire ← observedE.get
      let starts ← probeE.spanStarts.get
      let attrs ← probeSpanAttrs probeE 0
      let retriedOk :=
        match outcome with
        | .ok response => response.status.code == 200 && response.body == "retried".toUTF8
        | .error _ => false
      let sameContext :=
        wire.size == 2 &&
        (match findHeader? wire[0]!.headers "traceparent",
            findHeader? wire[1]!.headers "traceparent" with
         | some a, some b => a == b
         | _, _ => false)
      ok := (← report "I1.E-retry-one-span-resend-count"
        (retriedOk && starts.size == 1 && sameContext &&
         findAttr? attrs "http.request.resend_count" == some (.int 1))) && ok
  pure ok

/-! ## I2 — public H1 route with ServerTelemetry adapter glue -/

private def toOtelServerStart (s : HttpServerLeanin.ServerStart) : HttpOtel.ServerStart :=
  { requestId := s.requestId
    parseRefusal := s.parseRefusal
    method? := s.method
    routeTemplate? := s.routeTemplate
    headers := s.headers }

private structure I2Glue where
  telemetry : ServerTelemetry
  localRef : IO.Ref (Option LeanIn.Task.Local)
  handlerCalls : IO.Ref Nat
  lifecycleRef : IO.Ref (Array Http.Telemetry.ServerLifecycle)

private def mkI2Glue (adapter : ServerAdapter)
    (template : Http.Telemetry.RouteTemplate) : IO I2Glue := do
  let lifecycleRef ← IO.mkRef (#[] : Array Http.Telemetry.ServerLifecycle)
  let localRef ← IO.mkRef (none : Option LeanIn.Task.Local)
  let handlerCalls ← IO.mkRef (0 : Nat)
  let lifecycleObserver : Http.Telemetry.Observer :=
    { Http.Telemetry.Observer.inert with
      onServerComplete := fun lc => lifecycleRef.modify fun xs => xs.push lc }
  let resolver : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun head =>
    if head.target.startsWith "/items/" then some template else none
  let telemetry : ServerTelemetry :=
    { observer := lifecycleObserver
      routeTemplate := resolver
      onStart := fun s => adapter.onStart (toOtelServerStart s)
      onComplete := fun c =>
        adapter.onComplete
          { start := toOtelServerStart c.start, lifecycle := c.lifecycle }
      localContext := fun s => do
        let local? ← adapter.localContext (toOtelServerStart s)
        localRef.set local?
        pure local?
      nowMs := pure 1000 }
  pure { telemetry := telemetry, localRef := localRef,
         handlerCalls := handlerCalls, lifecycleRef := lifecycleRef }

private def i2Handler (glue : I2Glue) : PinnedStreamingHandler Unit :=
  fun () request => do
    let localCtx ← LeanIn.Runtime.Pinned.«local»
    pinnedIO do
      glue.localRef.set (some localCtx)
      glue.handlerCalls.modify fun n => n + 1
    let path := request.head.target
    if path.endsWith "fail" then
      throw (.userError "scripted handler failure")
    else if path.endsWith "empty" then
      pure (responseOf 200 ByteArray.empty)
    else if path.endsWith "notfound" then
      pure (responseOf 404 "missing".toUTF8)
    else if path.endsWith "unavailable" then
      pure (responseOf 503 "unavailable".toUTF8)
    else
      pure (responseOf 200 "ok".toUTF8)

private def h1ServerCall (port : Nat) (method target : String)
    (headers : List (String × String) := []) : LeanIn.Task.EAsync IO.Error (Nat × ByteArray) := do
  let req := requestWithBody method target (("Host", "127.0.0.1") :: headers)
  exchangeRaw port req

private def checkI2 : IO Bool := do
  let mut ok := true
  -- Row A: normal POST with traceparent/tracestate, route template, local context, exact bytes.
  let probeA ← mkTelemetryProbe
  let obsA ← observerOn probeA
  let adapterA ← ServerAdapter.new obsA {}
  let templateA : Http.Telemetry.RouteTemplate := { text := "/items/{id}" }
  let glueA ← mkI2Glue adapterA templateA
  let bodyA : ByteArray := "abc".toUTF8
  let incoming : List (String × String) :=
    [("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
     ("tracestate", "rojo=00f067aa0ba902b7"),
     ("Content-Length", toString bodyA.size)]
  let resultA ← withH1Route 1 (i2Handler glueA) (some glueA.telemetry) fun port => do
    let req := requestWithBody "POST" "/items/123" (("Host", "127.0.0.1") :: incoming) bodyA
    withTcpClient port fun client => do
      LeanIn.Net.Tcp.send client req
      readOneResponse client
  match resultA with
  | .error error => ok := (← report "I2.A-h1-normal" false s!"{error}") && ok
  | .ok (status, body) => do
      let starts ← probeA.spanStarts.get
      let metrics ← probeA.metricRecords.get
      let localOpt ← glueA.localRef.get
      let lifecycles ← glueA.lifecycleRef.get
      let wireOk := status == 200 && body == "ok".toUTF8
      let parentCtx? :=
        Otel.SpanContext.parse?
          "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
          "rojo=00f067aa0ba902b7"
      let spanRelationOk :=
        match starts[0]?, parentCtx? with
        | some start, some parent =>
            start.parent? == some parent &&
            start.context.traceId == parent.traceId &&
            start.context.spanId != parent.spanId &&
            start.kind == .server
        | _, _ => false
      let attrsOk :=
        match starts[0]? with
        | some start =>
            findAttr? start.attributes "http.route" == some (.string "/items/{id}") &&
            findAttr? start.attributes "url.template" == some (.string "/items/{id}") &&
            findAttr? start.attributes "http.request.method" == some (.string "POST") &&
            findAttr? start.attributes "url.scheme" == some (.string "http") &&
            findAttr? start.attributes "network.protocol.version" == some (.string "1.1")
        | none => false
      let localOk :=
        match starts[0]?, localOpt with
        | some start, some lc =>
            sameTraceContext lc.traceContext (traceContextOf start.context)
        | _, _ => false
      let metricNames := metrics.map fun r => r.name
      let expectedNames :=
        #["http.server.active_requests", "http.server.active_requests",
          "http.server.request.body.size", "http.server.response.body.size",
          "http.server.request.duration"]
      let metricsOk :=
        metrics.size == 5 && metricNames == expectedNames &&
        metricIs metrics[0]! "upDownCounter" "http.server.active_requests"
          (some (.int 1)) none metrics[0]!.attributes &&
        valueEqualsFloat metrics[2]!.value 3.0 &&
        valueEqualsFloat metrics[3]!.value 2.0 &&
        valueEqualsFloat metrics[4]!.value 0.5 &&
        findAttr? metrics[4]!.attributes "http.response.status_code" ==
          some (.int 200)
      let rawAbsent := !(← probeMentions probeA "/items/123")
      ok := (← report "I2.A-normal-wire-status-body" wireOk) && ok
      ok := (← report "I2.A-parent-trace-and-route-context" (spanRelationOk && attrsOk)) && ok
      ok := (← report "I2.A-local-tracecontext-equals-span-context" localOk) && ok
      ok := (← report "I2.A-body-bytes-order-duration" metricsOk) && ok
      ok := (← report "I2.A-raw-path-absent-and-lifecycle"
        (rawAbsent && lifecycles.size == 1 &&
         lifecycles[0]!.routeTemplate == some templateA &&
         lifecycles[0]!.bytes.requestBytes == 3 &&
         lifecycles[0]!.bytes.responseBytes == 2)) && ok
  -- Row B: 404 decimal errorType, no error log; 503 decimal errorType with error log.
  let probeB ← mkTelemetryProbe
  let obsB ← observerOn probeB
  let adapterB ← ServerAdapter.new obsB {}
  let templateB : Http.Telemetry.RouteTemplate := { text := "/items/{id}" }
  let glueB ← mkI2Glue adapterB templateB
  let resultB ← withH1Route 2 (i2Handler glueB) (some glueB.telemetry) fun port => do
    let (s1, b1) ← h1ServerCall port "GET" "/items/notfound"
    let (s2, b2) ← h1ServerCall port "GET" "/items/unavailable"
    pure (s1, b1, s2, b2)
  match resultB with
  | .error error => ok := (← report "I2.B-status-mapping" false s!"{error}") && ok
  | .ok (s1, b1, s2, b2) => do
      let metrics ← probeB.metricRecords.get
      let logs ← probeB.logRecords.get
      let durs := metricsNamed metrics "http.server.request.duration"
      let statusOk := s1 == 404 && b1 == "missing".toUTF8 &&
        s2 == 503 && b2 == "unavailable".toUTF8
      let attrsOk :=
        durs.size == 2 &&
        findAttr? durs[0]!.attributes "error.type" == some (.string "404") &&
        findAttr? durs[1]!.attributes "error.type" == some (.string "503")
      ok := (← report "I2.B-status-wire-and-decimal-error-type"
        (statusOk && attrsOk)
        s!"responses=({s1},{reprStr b1},{s2},{reprStr b2}) durs={reprStr (durs.map fun r => r.attributes)}") && ok
      ok := (← report "I2.B-only-503-error-log"
        (logs.size == 1 && logs[0]!.severityText == "ERROR" &&
         logs[0]!.body == .string "request failed")
        s!"logs={reprStr (logs.map fun r => (r.severityText, r.body, r.attributes))}") && ok
  -- Row C: parse-refusal malformed head: no handler, _OTHER/400/http.parse_error/no route.
  let probeC ← mkTelemetryProbe
  let obsC ← observerOn probeC
  let adapterC ← ServerAdapter.new obsC {}
  let templateC : Http.Telemetry.RouteTemplate := { text := "/parse/{x}" }
  let glueC ← mkI2Glue adapterC templateC
  let resultC ← withH1Route 1 (i2Handler glueC) (some glueC.telemetry) fun port =>
    exchangeToClose port ("GET /parse/secret?token=abc HTTP/1.x\r\nHost: 127.0.0.1\r\n\r\n".toUTF8)
  match resultC with
  | .error error => ok := (← report "I2.C-parse-refusal" false s!"{error}") && ok
  | .ok wire => do
      let starts ← probeC.spanStarts.get
      let metrics ← probeC.metricRecords.get
      let logs ← probeC.logRecords.get
      let calls ← glueC.handlerCalls.get
      let attrs := ← probeSpanAttrs probeC 0
      let expectedNames :=
        #["http.server.active_requests", "http.server.active_requests",
          "http.server.request.body.size", "http.server.response.body.size",
          "http.server.request.duration"]
      let names := metrics.map fun r => r.name
      let startAttrs :=
        match starts[0]? with
        | some start => start.attributes
        | none => ([] : Otel.Attributes)
      let endAttrs := ← probeSpanAttrs probeC 0
      let parseShape :=
        starts.size == 1 &&
        findAttr? startAttrs "http.request.method" == some (.string "_OTHER") &&
        findAttr? startAttrs "http.route" == none &&
        findAttr? startAttrs "url.template" == none &&
        findAttr? endAttrs "error.type" == some (.string "http.parse_error") &&
        metrics.size == 5 && names == expectedNames &&
        findAttr? metrics[0]!.attributes "http.request.method" == some (.string "_OTHER") &&
        findAttr? metrics[4]!.attributes "http.response.status_code" == some (.int 400) &&
        findAttr? metrics[4]!.attributes "error.type" == some (.string "http.parse_error") &&
        findAttr? metrics[4]!.attributes "http.route" == none
      let rawAbsent := !(← probeMentions probeC "/parse") && !(← probeMentions probeC "token")
      ok := (← report "I2.C-parse-refusal-wire-empty" (wire.isEmpty)) && ok
      ok := (← report "I2.C-parse-refusal-shape-no-handler"
        (parseShape && rawAbsent && calls == 0 && logs.size == 1)) && ok
  -- Row D1: zero-byte response body recorded exactly.
  let probeD ← mkTelemetryProbe
  let obsD ← observerOn probeD
  let adapterD ← ServerAdapter.new obsD {}
  let templateD : Http.Telemetry.RouteTemplate := { text := "/items/{id}" }
  let glueD ← mkI2Glue adapterD templateD
  let resultD ← withH1Route 1 (i2Handler glueD) (some glueD.telemetry) fun port =>
    h1ServerCall port "GET" "/items/empty"
  match resultD with
  | .error error => ok := (← report "I2.D1-zero-response-body" false s!"{error}") && ok
  | .ok (s1, b1) => do
      let metrics ← probeD.metricRecords.get
      let respBodies := metricsNamed metrics "http.server.response.body.size"
      let reqBodies := metricsNamed metrics "http.server.request.body.size"
      let emptyOk := s1 == 200 && b1.isEmpty && respBodies.size == 1 &&
        valueEqualsFloat respBodies[0]!.value 0.0 &&
        reqBodies.size == 1 && valueEqualsFloat reqBodies[0]!.value 0.0
      ok := (← report "I2.D1-zero-response-body-recorded" emptyOk
        s!"s1={s1} b1={reprStr b1} resp={reprStr (respBodies.map fun r => r.value)} req={reprStr (reqBodies.map fun r => r.value)}") && ok
  -- Row D2: handler failure outcome bounded type/message/log.
  let probeD2 ← mkTelemetryProbe
  let obsD2 ← observerOn probeD2
  let adapterD2 ← ServerAdapter.new obsD2 {}
  let templateD2 : Http.Telemetry.RouteTemplate := { text := "/items/{id}" }
  let glueD2 ← mkI2Glue adapterD2 templateD2
  let resultD2 ← withH1Route 1 (i2Handler glueD2) (some glueD2.telemetry) fun port =>
    exchangeToClose port
      (requestWithBody "GET" "/items/fail" [("Host", "127.0.0.1")])
  match resultD2 with
  | .error error => ok := (← report "I2.D2-handler-failure" false s!"{error}") && ok
  | .ok _ => do
      let metrics ← probeD2.metricRecords.get
      let logs ← probeD2.logRecords.get
      let durs := metricsNamed metrics "http.server.request.duration"
      let failureAttrs ← probeSpanAttrs probeD2 0
      let handlerOk :=
        durs.size == 1 &&
        findAttr? durs[0]!.attributes "error.type" == some (.string "handler") &&
        findAttr? failureAttrs "error.type" == some (.string "handler") &&
        logs.any fun record =>
          record.body == .string "request failed" &&
          findAttr? record.attributes "error.type" == some (.string "handler")
      ok := (← report "I2.D2-handler-failure-bounded-type-message-log" handlerOk) && ok
  -- Row E: inert default (omitted vs explicit none) and disabled adapter zero records.
  let glueEHandler : PinnedStreamingHandler Unit := fun () request => do
    let _local ← LeanIn.Runtime.Pinned.«local»
    let _ := request
    pure (responseOf 200 "ok".toUTF8)
  let resultE1 ← withH1Route 1 glueEHandler none fun port => do
    let (s, b) ← h1ServerCall port "GET" "/items/1"
    pure (s, b)
  let resultE2 ← withH1Route 1 glueEHandler (none : Option ServerTelemetry)
    fun port => do
      let (s, b) ← h1ServerCall port "GET" "/items/1"
      pure (s, b)
  match resultE1, resultE2 with
  | .ok (s1, b1), .ok (s2, b2) =>
      ok := (← report "I2.E-inert-omitted-vs-none-identical"
        (s1 == 200 && b1 == "ok".toUTF8 && s2 == 200 && b2 == "ok".toUTF8)) && ok
  | _, _ => ok := (← report "I2.E-inert-omitted-vs-none-identical" false) && ok
  let probeF ← mkTelemetryProbe
  let obsFRaw ← observerOn probeF
  let adapterF ← ServerAdapter.new { obsFRaw with enabled := false } {}
  let glueF ← mkI2Glue adapterF { text := "/items/{id}" }
  let handlerF : PinnedStreamingHandler Unit := fun () _ => do
    let _ ← LeanIn.Runtime.Pinned.«local»
    pure (responseOf 200 "ok".toUTF8)
  let resultF ← withH1Route 1 handlerF (some glueF.telemetry) fun port => do
    let (s, b) ← h1ServerCall port "GET" "/items/1"
    pure (s, b)
  match resultF with
  | .error error => ok := (← report "I2.F-disabled-adapter-zero-work" false s!"{error}") && ok
  | .ok _ => do
      let emptyRecords :=
        (← probeF.spanStarts.get).isEmpty &&
        (← probeF.metricRecords.get).isEmpty &&
        (← probeF.logRecords.get).isEmpty &&
        (← probeF.monoReads.get) == 0
      let localNone := (← glueF.localRef.get).isNone
      ok := (← report "I2.F-disabled-adapter-zero-work" (emptyRecords && localNone)
        s!"starts={(← probeF.spanStarts.get).size} metrics={(← probeF.metricRecords.get).size} logs={(← probeF.logRecords.get).size} mono={(← probeF.monoReads.get)} localNone={localNone}") && ok
  pure ok

/-! ## I3 — public H2Options/H2InlineOptions routes with ServerH2Adapter -/

private structure H2Recorder where
  lifecycles : Std.Mutex (Array Http.Telemetry.ServerLifecycle)
  streams : IO.Ref (Array H2StreamTelemetry)
  locals : IO.Ref (Array LeanIn.TraceContext)
  cv : Std.Condvar

private def H2Recorder.new : IO H2Recorder := do
  let lifecycles ← Std.Mutex.new (#[] : Array Http.Telemetry.ServerLifecycle)
  let streams ← IO.mkRef (#[] : Array H2StreamTelemetry)
  let locals ← IO.mkRef (#[] : Array LeanIn.TraceContext)
  let cv ← Std.Condvar.new
  pure { lifecycles := lifecycles, streams := streams, locals := locals, cv := cv }

private def H2Recorder.observer (rec : H2Recorder) : Http.Telemetry.Observer :=
  { Http.Telemetry.Observer.inert with
    onServerComplete := fun lc => do
      rec.lifecycles.atomically do
        set ((← get).push lc)
        rec.cv.notifyAll }

private def H2Recorder.lifecyclesSnapshot (rec : H2Recorder) :
    IO (Array Http.Telemetry.ServerLifecycle) :=
  rec.lifecycles.atomically do pure (← get)

private def H2Recorder.waitForLifecycle (rec : H2Recorder) : IO Unit := do
  let _ ← rec.lifecycles.atomicallyOnce rec.cv
    (pred := do pure (0 < (← get).size))
    (k := do pure (← get))
  pure ()

private def h2MarkerTraceContext : LeanIn.TraceContext :=
  { traceIdHi := 0x1122334455667788
    traceIdLo := 0x99aabbccddeeff00
    spanId := 0x0102030405060708
    flags := 1
    traceState := "h2-otel-marker" }

private def h2MarkerLocal : LeanIn.Task.Local :=
  { requestId := 4242, trace := "h2-otel-marker",
    traceContext := h2MarkerTraceContext }

private def h2Resolver : Http.H2.Server.RequestHead → Option Http.Telemetry.RouteTemplate :=
  fun head =>
    if head.scheme == "http" && head.authority == "h2.test" && head.headers.isEmpty &&
        head.path.startsWith "/items/" then
      some { text := "/items/{id}" }
    else none

private def h2StreamLocal (rec : H2Recorder) :
    H2StreamTelemetry → IO (Option LeanIn.Task.Local) :=
  fun st => do
    rec.streams.modify fun xs => xs.push st
    pure (some h2MarkerLocal)

private def h2Handler (rec : H2Recorder) : H2StreamingHandler Unit :=
  fun () request => do
    let localCtx ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    eio (rec.locals.modify fun xs => xs.push localCtx.traceContext)
    if request.head.path.endsWith "fail" then
      throw (.userError "scripted H2 handler failure")
    else if request.head.path.endsWith "body" then
      let mut body := ByteArray.empty
      let mut done := false
      while !done do
        match ← request.body.next with
        | .piece _ bytes endStream =>
            body := body ++ bytes
            if endStream then done := true
        | .trailers _ => done := true
        | .end => done := true
        | .error detail => throw (.userError detail)
      let _ := body.size
      pure (responseOf 200 "ok".toUTF8)
    else
      pure (responseOf 200 "ok".toUTF8)

private def h2ClientGet (port : Nat) (spec : RequestSpec) :
    LeanIn.Task.EAsync IO.Error WireResponse := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[spec.frame true]
  let response ← readResponse peer spec.streamId
  peer.close
  pure response

private def h2AttrChecks (options : ServerOptions) (attrs : Otel.Attributes) : Bool :=
  findAttr? attrs "url.scheme" == some (.string options.scheme) &&
    findAttr? attrs "network.protocol.name" == some (.string options.protocolName) &&
    findAttr? attrs "network.protocol.version" == some (.string options.protocolVersion)

private def checkH2Metrics (label : String) (probe : TelemetryProbe)
    (options : ServerOptions) (lifecycle : Http.Telemetry.ServerLifecycle)
    (expectParse : Bool) : IO Bool := do
  let metrics ← probe.metricRecords.get
  let starts ← probe.spanStarts.get
  let logs ← probe.logRecords.get
  let expectedNames :=
    #["http.server.request.duration", "http.server.request.body.size",
      "http.server.response.body.size"]
  let names := metrics.map fun r => r.name
  let expectedDuration :=
    HttpOtel.secondsFromMs (lifecycle.durationMs.getD 0)
  let methodText :=
    if expectParse then "_OTHER"
    else match lifecycle.method with | some m => m.toString | none => "_OTHER"
  let expectedStatus :=
    if expectParse then some 400 else HttpOtel.outcomeStatus? lifecycle.outcome
  let expectedError :=
    if expectParse then some "http.parse_error" else HttpOtel.errorType? lifecycle.outcome
  let expectedReqBytes := if expectParse then 0 else lifecycle.bytes.requestBytes
  let expectedRespBytes := if expectParse then 0 else lifecycle.bytes.responseBytes
  let routeOk :=
    if expectParse then
      findAttr? metrics[0]!.attributes "http.route" == none &&
      findAttr? metrics[0]!.attributes "url.template" == none
    else
      lifecycle.routeTemplate.isSome &&
      match HttpOtel.validateRoute? lifecycle.routeTemplate with
      | some route =>
          findAttr? metrics[0]!.attributes "url.template" == some (.string route.value) &&
          findAttr? metrics[0]!.attributes "http.route" == some (.string route.value)
      | none => false
  let ok :=
    starts.isEmpty && logs.isEmpty &&
    metrics.size == 3 && names == expectedNames &&
    metricIs metrics[0]! "histogram" "http.server.request.duration" none
      (some expectedDuration) metrics[0]!.attributes &&
    findAttr? metrics[0]!.attributes "http.request.method" == some (.string methodText) &&
    findAttr? metrics[0]!.attributes "http.response.status_code" ==
      (match expectedStatus with | some s => some (.int (Int.ofNat s)) | none => none) &&
    findAttr? metrics[0]!.attributes "error.type" ==
      (match expectedError with | some e => some (.string e) | none => none) &&
    h2AttrChecks options metrics[0]!.attributes && routeOk &&
    valueEqualsFloat metrics[1]!.value (Float.ofNat expectedReqBytes) &&
    valueEqualsFloat metrics[2]!.value (Float.ofNat expectedRespBytes) &&
    (metricsNamed metrics "http.server.active_requests").isEmpty &&
    logs.isEmpty
  report label ok
    s!"names={reprStr names}, starts={(← probe.spanStarts.get).size}, logs={logs.size}, expectedDuration={expectedDuration}"

private def checkI3 : IO Bool := do
  let mut ok := true
  let options : ServerOptions :=
    { scheme := "http", serverAddress? := none, serverPort? := none,
      protocolName := "h2", protocolVersion := "2" }
  -- Row A: mailbox normal GET with streamLocal and resolver.
  let probeA ← mkTelemetryProbe
  let obsA ← observerOn probeA
  let adapterA := ServerH2Adapter.new obsA options
  let recA ← H2Recorder.new
  let h2OptionsA : H2Options :=
    { telemetry := HttpOtel.compose adapterA.observer recA.observer
      routeTemplate := some h2Resolver
      streamLocal := some (h2StreamLocal recA) }
  let specA : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.test",
      path := "/items/42" }
  let resultA ← withMailboxRoute 1 (h2Handler recA) (fun _ => pure ()) h2OptionsA
    (fun port => h2ClientGet port specA)
  match resultA with
  | .error error => ok := (← report "I3.A-mailbox-normal" false s!"{error}") && ok
  | .ok response => do
      let lifecycles ← recA.lifecyclesSnapshot
      let streams ← recA.streams.get
      let locals ← recA.locals.get
      let wireOk := response.status == some 200 && response.body == "ok".toUTF8
      match lifecycles[0]? with
      | some lc =>
          ok := (← report "I3.A-mailbox-wire-and-lifecycle"
            (wireOk && lifecycles.size == 1 && lc.method == some .get &&
             lc.routeTemplate == some { text := "/items/{id}" } &&
             lc.outcome == .response { code := 200 } &&
             lc.bytes.requestBytes == 0 && lc.bytes.responseBytes == 2)) && ok
          ok := (← checkH2Metrics "I3.A-mailbox-adapter-metrics-relations"
            probeA options lc false) && ok
          let factoryOk := streams.size == 1 &&
            streams[0]!.streamId == 1 && streams[0]!.method == .get &&
            streams[0]!.routeTemplate == some { text := "/items/{id}" } &&
            locals.size == 1 &&
            sameTraceContext locals[0]! h2MarkerTraceContext
          ok := (← report "I3.A-streamLocal-factory-and-handler-local" factoryOk) && ok
          ok := (← report "I3.A-no-raw-path"
            (!(← probeMentions probeA "/items/42"))) && ok
      | none => ok := (← report "I3.A-mailbox-wire-and-lifecycle" false "no lifecycle") && ok
  -- Row B: inline normal GET with resolver and streamLocal.
  let probeB ← mkTelemetryProbe
  let obsB ← observerOn probeB
  let adapterB := ServerH2Adapter.new obsB options
  let recB ← H2Recorder.new
  let h2OptionsB : H2InlineOptions :=
    { telemetry := HttpOtel.compose adapterB.observer recB.observer
      routeTemplate := some h2Resolver
      streamLocal := some (h2StreamLocal recB) }
  let specB : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.test",
      path := "/items/7" }
  let resultB ← withInlineRoute 1 (h2Handler recB) (fun _ => pure ()) h2OptionsB
    (fun port => h2ClientGet port specB)
  match resultB with
  | .error error => ok := (← report "I3.B-inline-normal" false s!"{error}") && ok
  | .ok response => do
      let lifecycles ← recB.lifecyclesSnapshot
      let streams ← recB.streams.get
      let locals ← recB.locals.get
      match lifecycles[0]? with
      | some lc =>
          ok := (← report "I3.B-inline-wire-and-lifecycle"
            (response.status == some 200 && response.body == "ok".toUTF8 &&
             lifecycles.size == 1 && lc.routeTemplate == some { text := "/items/{id}" } &&
             lc.bytes.responseBytes == 2)) && ok
          ok := (← checkH2Metrics "I3.B-inline-adapter-metrics-relations"
            probeB options lc false) && ok
          ok := (← report "I3.B-inline-streamLocal-and-handler-local"
            (streams.size == 1 && streams[0]!.routeTemplate ==
               some { text := "/items/{id}" } &&
             locals.size == 1 && sameTraceContext locals[0]! h2MarkerTraceContext)) && ok
      | none => ok := (← report "I3.B-inline-wire-and-lifecycle" false "no lifecycle") && ok
  -- Row C: parse refusal on mailbox (malformed HEADERS without :method).
  let probeC ← mkTelemetryProbe
  let obsC ← observerOn probeC
  let adapterC := ServerH2Adapter.new obsC options
  let recC ← H2Recorder.new
  let h2OptionsC : H2Options :=
    { telemetry := HttpOtel.compose adapterC.observer recC.observer
      routeTemplate := some h2Resolver
      streamLocal := some (h2StreamLocal recC) }
  let malformedFields : Array Http.H2.Codec.Hpack.HeaderField :=
    #[headerField ":scheme" "http", headerField ":authority" "h2.test",
      headerField ":path" "/items/9"]
  let malformedFrame := headersFrame 1 malformedFields true
  let resultC ← withMailboxRoute 1 (h2Handler recC) (fun _ => pure ()) h2OptionsC
    (fun port => do
      let peer ← PeerClient.connect port
      peer.sendHandshake Http.H2.clientSettings
      let _first ← peer.nextFrame
      let _second ← peer.nextFrame
      peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
      peer.sendFrames #[malformedFrame]
      let frames ← drainAllFrames peer #[]
      try peer.close catch _ => pure ()
      pure frames)
  match resultC with
  | .error error => ok := (← report "I3.C-parse-refusal" false s!"{error}") && ok
  | .ok frames => do
      let lifecycles ← recC.lifecyclesSnapshot
      let streams ← recC.streams.get
      let locals ← recC.locals.get
      let goAways := frames.filter fun frame => frame.frameType == .goAway
      match lifecycles[0]? with
      | some lc =>
          let parseLifecycle :=
            lifecycles.size == 1 && lc.method.isNone && lc.routeTemplate.isNone &&
            lc.outcome == .failure .parse &&
            lc.bytes.requestBytes == 0 && lc.bytes.responseBytes == 0 &&
            goAways.size == 1 && streams.isEmpty && locals.isEmpty
          ok := (← report "I3.C-parse-refusal-lifecycle-and-goaway" parseLifecycle) && ok
          ok := (← checkH2Metrics "I3.C-parse-refusal-adapter-metrics"
            probeC options lc true) && ok
          ok := (← report "I3.C-parse-refusal-no-raw-target"
            (!(← probeMentions probeC "/items/9"))) && ok
      | none => ok := (← report "I3.C-parse-refusal" false "no lifecycle") && ok
  -- Row D: bodyful POST records exact request/response bytes; handler failure records bounded error, no log/span/active.
  let probeD ← mkTelemetryProbe
  let obsD ← observerOn probeD
  let adapterD := ServerH2Adapter.new obsD options
  let recD ← H2Recorder.new
  let h2OptionsD : H2Options :=
    { telemetry := HttpOtel.compose adapterD.observer recD.observer
      routeTemplate := some h2Resolver }
  let specD : RequestSpec :=
    { streamId := 1, method := "POST", scheme := "http", authority := "h2.test",
      path := "/items/body" }
  let resultD ← withMailboxRoute 1 (h2Handler recD) (fun _ => pure ()) h2OptionsD
    (fun port => do
      let peer ← PeerClient.connect port
      peer.sendHandshake Http.H2.clientSettings
      let _first ← peer.nextFrame
      let _second ← peer.nextFrame
      peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
      peer.sendFrames #[specD.frame false, dataFrame 1 "12345".toUTF8 true]
      let response ← readResponse peer 1
      peer.close
      pure response)
  match resultD with
  | .error error => ok := (← report "I3.D-bodyful-post" false s!"{error}") && ok
  | .ok response => do
      let lifecycles ← recD.lifecyclesSnapshot
      match lifecycles[0]? with
      | some lc =>
          let bodyOk := response.status == some 200 && response.body == "ok".toUTF8 &&
            lc.bytes.requestBytes == 5 && lc.bytes.responseBytes == 2
          ok := (← report "I3.D-bodyful-exact-bytes" bodyOk) && ok
          ok := (← checkH2Metrics "I3.D-bodyful-adapter-metrics"
            probeD options lc false) && ok
      | none => ok := (← report "I3.D-bodyful-exact-bytes" false "no lifecycle") && ok
  let probeF ← mkTelemetryProbe
  let obsF ← observerOn probeF
  let adapterF := ServerH2Adapter.new obsF options
  let recF ← H2Recorder.new
  let h2OptionsF : H2Options :=
    { telemetry := HttpOtel.compose adapterF.observer recF.observer
      routeTemplate := some h2Resolver }
  let specF : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.test",
      path := "/items/fail" }
  let resultF ← withMailboxRoute 1 (h2Handler recF) (fun _ => pure ()) h2OptionsF
    (fun port => do
      let peer ← PeerClient.connect port
      peer.sendHandshake Http.H2.clientSettings
      let _first ← peer.nextFrame
      let _second ← peer.nextFrame
      peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
      peer.sendFrames #[specF.frame true]
      let _ ← peer.nextFrame
      let frames ← eio peer.log.get
      peer.close
      pure frames)
  match resultF with
  | .error error => ok := (← report "I3.F-handler-failure-no-logs" false s!"{error}") && ok
  | .ok _ => do
      recF.waitForLifecycle
      let lifecycles ← recF.lifecyclesSnapshot
      let metrics ← probeF.metricRecords.get
      let starts ← probeF.spanStarts.get
      let logs ← probeF.logRecords.get
      match lifecycles[0]? with
      | some lc =>
          let failOk :=
            lc.outcome == .failure .handler &&
            starts.isEmpty && logs.isEmpty &&
            (metricsNamed metrics "http.server.active_requests").isEmpty &&
            (metricsNamed metrics "http.server.request.duration").size == 1 &&
            findAttr? (metricsNamed metrics "http.server.request.duration")[0]!.attributes
              "error.type" == some (.string "handler")
          ok := (← report "I3.F-handler-failure-no-span-active-log" failOk
            s!"lc={reprStr lc} starts={starts.size} logs={logs.size} metrics={reprStr (metrics.map fun r => (r.name, r.attributes))}") && ok
      | none => ok := (← report "I3.F-handler-failure-no-span-active-log" false "no lifecycle") && ok
  -- Row G: inert default and disabled adapter record nothing.
  let probeG ← mkTelemetryProbe
  let obsGRaw ← observerOn probeG
  let adapterG := ServerH2Adapter.new { obsGRaw with enabled := false } options
  let recG ← H2Recorder.new
  let h2OptionsG : H2Options :=
    { telemetry := adapterG.observer }
  let resultG ← withMailboxRoute 1 (h2Handler recG) (fun _ => pure ()) h2OptionsG
    (fun port => h2ClientGet port
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.test",
        path := "/items/1" })
  match resultG with
  | .error error => ok := (← report "I3.G-inert-disabled-zero" false s!"{error}") && ok
  | .ok response => do
      let recEmpty := (← recG.lifecyclesSnapshot).isEmpty
      let probeEmpty :=
        (← probeG.spanStarts.get).isEmpty &&
        (← probeG.metricRecords.get).isEmpty &&
        (← probeG.logRecords.get).isEmpty &&
        (← probeG.monoReads.get) == 0
      ok := (← report "I3.G-disabled-adapter-zero-work"
        (response.status == some 200 && response.body == "ok".toUTF8 &&
         recEmpty && probeEmpty)) && ok
  let recH ← H2Recorder.new
  let resultH ← withInlineRoute 1 (h2Handler recH) (fun _ => pure ()) ({} : H2InlineOptions)
    (fun port => h2ClientGet port
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.test",
        path := "/items/1" })
  match resultH with
  | .error error => ok := (← report "I3.H-inert-default" false s!"{error}") && ok
  | .ok response => do
      let recEmpty := (← recH.lifecyclesSnapshot).isEmpty
      ok := (← report "I3.H-inert-inline-default-unchanged"
        (response.status == some 200 && response.body == "ok".toUTF8 && recEmpty)) && ok
  pure ok

/-! ## I4 — application composition over loopback -/

private structure AppState where
  payloads : IO.Ref (Array Http.Telemetry.PayloadObservation)
  lifecycles : IO.Ref (Array Http.Telemetry.ClientLifecycle)
  logRecords : IO.Ref (Array Otel.LogRecord)
  counter : Otel.Counter
  histogram : Otel.Histogram
  gauge : Otel.Gauge
  logger : Otel.Logger
  throwOnPrepare : Bool
  throwOnPayload : Bool

private def mkAppState (probe : TelemetryProbe) (throwOnPrepare throwOnPayload : Bool) :
    IO AppState := do
  let payloads ← IO.mkRef (#[] : Array Http.Telemetry.PayloadObservation)
  let lifecycles ← IO.mkRef (#[] : Array Http.Telemetry.ClientLifecycle)
  let counter ← probe.telemetry.meter.counter "app.payload.bytes"
    { description := "application observed payload bytes", unit := "By" }
  let histogram ← probe.telemetry.meter.histogram "app.client.response.size"
    { description := "application terminal response bytes", unit := "By" }
  let gauge ← probe.telemetry.meter.gauge "app.client.total.size"
    { description := "application terminal total bytes", unit := "By" }
  let logRecords ← IO.mkRef (#[] : Array Otel.LogRecord)
  pure { payloads := payloads, lifecycles := lifecycles, logRecords := logRecords,
         counter := counter, histogram := histogram, gauge := gauge,
         logger := probe.telemetry.logger, throwOnPrepare := throwOnPrepare,
         throwOnPayload := throwOnPayload }

private def appObserver (state : AppState) : Http.Telemetry.Observer where
  prepareHop := fun _ _ => do
    if state.throwOnPrepare then
      throw (.userError "application prepareHop boom")
    match Header.of? "x-app" "hop" with
    | .ok header => pure #[header]
    | .error _ => pure #[]
  prepareAttempt := fun _ _ => do
    match Header.of? "x-app-attempt" "attempt" with
    | .ok header => pure #[header]
    | .error _ => pure #[]
  onPayload := fun observation => do
    if state.throwOnPayload then
      throw (.userError "application payload boom")
    state.payloads.modify fun xs => xs.push observation
    let dir := match observation.direction with
      | .request => "request"
      | .response => "response"
    state.counter.addInt (Int.ofNat observation.bytes)
      [("app.direction", .string dir)]
  onClientComplete := fun lifecycle => do
    state.lifecycles.modify fun xs => xs.push lifecycle
    let statusText := match HttpOtel.outcomeStatus? lifecycle.outcome with
      | some code => toString code
      | none => "none"
    let errorText := match HttpOtel.errorType? lifecycle.outcome with
      | some e => e
      | none => ""
    state.histogram.record (Float.ofNat lifecycle.bytes.responseBytes)
      [("app.status", .string statusText), ("app.error_type", .string errorText)]
    state.gauge.record (.int (Int.ofNat (lifecycle.bytes.requestBytes +
        lifecycle.bytes.responseBytes))) [("app.method", .string lifecycle.method.toString)]
    Otel.Logger.log state.logger .info (.string "app.client.complete")
      [("app.status", .string statusText), ("app.error_type", .string errorText),
       ("app.request_bytes", .int (Int.ofNat lifecycle.bytes.requestBytes)),
       ("app.response_bytes", .int (Int.ofNat lifecycle.bytes.responseBytes))]

private def appMentions (state : AppState) (needle : String) : IO Bool := do
  let records ← state.logRecords.get
  pure (records.any fun record =>
    valueMentions needle record.body || attrsMention record.attributes needle)

private def checkI4 : IO Bool := do
  let mut ok := true
  -- Row A: success composition with custom instruments, log, adapter records and headers.
  let observedA ← IO.mkRef (#[] : Array H1Observed)
  let counterA ← IO.mkRef (0 : Nat)
  let probeA ← mkTelemetryProbe
  let obsA ← observerOn probeA
  let adapterA ← ClientAdapter.new obsA
  let appA ← mkAppState probeA false false
  let composedA := HttpOtel.compose adapterA.observer (appObserver appA)
  let resultA ← withH1Route 1 (h1PeerHandler observedA counterA) none fun port =>
    clientRun port "standalone" composedA .get "/items/1"
  match resultA with
  | .error error => ok := (← report "I4.A-composed-success" false s!"{error}") && ok
  | .ok outcome => do
      let wire ← observedA.get
      let starts ← probeA.spanStarts.get
      let metrics ← probeA.metricRecords.get
      let payloads ← appA.payloads.get
      let lifecycles ← appA.lifecycles.get
      let outOk := isOk200 outcome "ok".toUTF8
      let headersOk :=
        match wire[0]? with
        | some req =>
            findHeader? req.headers "x-app" == some "hop" &&
            (findHeader? req.headers "traceparent").isSome &&
            (match starts[0]? with
             | some start =>
                 match findHeader? req.headers "traceparent",
                     findHeader? req.headers "tracestate" with
                 | some tp, some ts =>
                     match Otel.SpanContext.parse? tp ts with
                     | some parsed => sameSpanContext parsed start.context
                     | none => false
                 | _, _ => false
             | none => false)
        | none => false
      ok := (← report "I4.A-wire-outcome-app-and-adapter-headers"
        (outOk && headersOk)) && ok
      let appPayloadOk :=
        payloads.size == 1 && payloads[0]!.direction == .response &&
        payloads[0]!.bytes == 2 &&
        (metricsNamed metrics "app.payload.bytes").size == 1 &&
        valueEqualsNumber (metricsNamed metrics "app.payload.bytes")[0]!.value (.int 2)
      ok := (← report "I4.A-app-counter-onPayload" appPayloadOk) && ok
      let appTerminalOk :=
        match lifecycles[0]? with
        | some lc =>
            (metricsNamed metrics "app.client.response.size").size == 1 &&
            valueEqualsFloat (metricsNamed metrics "app.client.response.size")[0]!.value 2.0 &&
            (metricsNamed metrics "app.client.total.size").size == 1 &&
            valueEqualsNumber (metricsNamed metrics "app.client.total.size")[0]!.value (.int 2) &&
            lc.bytes.responseBytes == 2 &&
            findAttr? (metricsNamed metrics "app.client.response.size")[0]!.attributes
              "app.status" == some (.string "200")
        | none => false
      let appLogOk :=
        (← probeA.logRecords.get).any fun record =>
          record.body == .string "app.client.complete" &&
          record.severityNumber == 9 &&
          findAttr? record.attributes "app.status" == some (.string "200") &&
          findAttr? record.attributes "app.response_bytes" == some (.int 2)
      ok := (← report "I4.A-app-histogram-gauge-and-log"
        (appTerminalOk && appLogOk)) && ok
      let adapterMetricsOk :=
        starts.size == 1 &&
        (metricsNamed metrics "http.client.active_requests").size == 2 &&
        (metricsNamed metrics "http.client.request.body.size").size == 1 &&
        (metricsNamed metrics "http.client.response.body.size").size == 1 &&
        (metricsNamed metrics "http.client.request.duration").size == 1
      ok := (← report "I4.A-adapter-records-preserved-no-duplicate"
        adapterMetricsOk) && ok
      ok := (← report "I4.A-single-span-and-metric-count"
        (starts.size == 1 && metrics.size == 8)
        s!"metrics={reprStr (metrics.map fun r => r.name)}") && ok
  -- Row B: failure composition against an unbound loopback port.
  let probeB ← mkTelemetryProbe
  let obsB ← observerOn probeB
  let adapterB ← ClientAdapter.new obsB
  let appB ← mkAppState probeB false false
  let composedB := HttpOtel.compose adapterB.observer (appObserver appB)
  let unusedPort ← do
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let addr ← LeanIn.Runtime.Listener.sockName listener
    LeanIn.Runtime.Listener.close listener
    pure (match addr with
      | .v4 bound => bound.port.toNat
      | .v6 bound => bound.port.toNat)
  let configB ← makeStandaloneConfig unusedPort (telemetry := composedB)
  let requestB ← makeRequest .get unusedPort "/fail"
  let resultB ← runEAsyncIO do
    let e ← LeanIn.Task.EAsync.ofIO (LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1)
    let controls ← LeanIn.Task.EAsync.ofIO (freshControlsIO e)
    let result ← LeanIn.Task.EAsync.ofIO (IO.mkRef (none : Option RunOutcome))
    let driver : LeanIn.Task.Async Unit := do
      let outcome ← runStandalone e controls configB requestB
      LeanIn.Task.Async.ofIO (result.set (some outcome))
    let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.runCarriers e 1 driver)
    match ← LeanIn.Task.EAsync.ofIO result.get with
    | some outcome => pure outcome
    | none => throw (.userError "the failure driver did not produce a result")
  match resultB with
  | .error error => ok := (← report "I4.B-composed-failure" false s!"{error}") && ok
  | .ok outcome => do
      let lifecycles ← appB.lifecycles.get
      let logs ← probeB.logRecords.get
      let metrics ← probeB.metricRecords.get
      let starts ← probeB.spanStarts.get
      let failOutcome :=
        match outcome with
        | .error _ => true
        | .ok _ => false
      match lifecycles[0]? with
      | some lc =>
          let errorType? := HttpOtel.errorType? lc.outcome
          let errorMessage? := HttpOtel.outcomeMessage? lc.outcome
          let appCustomOk :=
            errorType?.isSome && errorMessage?.isSome &&
            (metricsNamed metrics "app.client.response.size").size == 1 &&
            (metricsNamed metrics "app.client.total.size").size == 1 &&
            (metricsNamed metrics "app.payload.bytes").size == 0 &&
            logs.any fun record =>
              record.body == .string "app.client.complete" &&
              match errorType? with
              | some e => findAttr? record.attributes "app.error_type" == some (.string e)
              | none => false
          let adapterAttrsOk :=
            match errorType? with
            | some e =>
                (metricsNamed metrics "http.client.request.duration").size == 1 &&
                findAttr? (metricsNamed metrics "http.client.request.duration")[0]!.attributes
                  "error.type" == some (.string e)
            | none => false
          ok := (← report "I4.B-failure-app-custom-and-adapter-error"
            (failOutcome && appCustomOk && starts.size == 1 && adapterAttrsOk)) && ok
      | none => ok := (← report "I4.B-failure-app-custom-and-adapter-error" false
          "no application lifecycle") && ok
  -- Row C: throwing application callback propagates; no terminal adapter record.
  let probeC ← mkTelemetryProbe
  let obsC ← observerOn probeC
  let adapterC ← ClientAdapter.new obsC
  let appC ← mkAppState probeC true false
  let composedC := HttpOtel.compose adapterC.observer (appObserver appC)
  let configC ← makeStandaloneConfig unusedPort (telemetry := composedC)
  let requestC ← makeRequest .get unusedPort "/items/1"
  let _ := configC
  let startC : Http.Telemetry.ClientStart :=
    { method := .get, url := requestC.url, protocol := none }
  composedC.onClientStart startC
  let thrownResult : Except IO.Error (Array Header) ←
    try
      pure (.ok (← composedC.prepareHop { hop := 0 } requestC))
    catch error => pure (.error error)
  ok := (← report "I4.C-throw-propagates-no-terminal-adapter-record"
    ((match thrownResult with
      | .error error => containsSubstring (toString error) "application prepareHop boom"
      | .ok _ => false) &&
     (← probeC.spanStarts.get).size == 1 &&
     (← probeC.spanEnds.get).isEmpty &&
     (metricsNamed (← probeC.metricRecords.get) "http.client.request.duration").isEmpty &&
     (← appC.lifecycles.get).isEmpty)) && ok
  -- Row D: inert composition wire control and application-only observability.
  let observedD1 ← IO.mkRef (#[] : Array H1Observed)
  let counterD1 ← IO.mkRef (0 : Nat)
  let inertComposed := HttpOtel.compose Http.Telemetry.Observer.inert
    Http.Telemetry.Observer.inert
  let resultD1 ← withH1Route 1 (h1PeerHandler observedD1 counterD1) none fun port =>
    clientRun port "standalone" inertComposed .get "/items/1"
  let observedD2 ← IO.mkRef (#[] : Array H1Observed)
  let counterD2 ← IO.mkRef (0 : Nat)
  let resultD2 ← withH1Route 1 (h1PeerHandler observedD2 counterD2) none fun port =>
    clientRun port "standalone" ({} : Http.Telemetry.Observer) .get "/items/1"
  match resultD1, resultD2 with
  | .ok o1, .ok o2 => do
      let w1 ← observedD1.get
      let w2 ← observedD2.get
      let nonHost (headers : Array (String × String)) :=
        headers.filter fun pair => pair.1.toLower != "host"
      let wireOk :=
        w1.size == 1 && w2.size == 1 &&
        w1[0]!.method == w2[0]!.method && w1[0]!.target == w2[0]!.target &&
        nonHost w1[0]!.headers == nonHost w2[0]!.headers &&
        w1[0]!.body == w2[0]!.body &&
        (findHeader? w1[0]!.headers "traceparent").isNone &&
        (findHeader? w1[0]!.headers "x-app").isNone
      ok := (← report "I4.D-inert-composition-wire-identical"
        (isOk200 o1 "ok".toUTF8 && isOk200 o2 "ok".toUTF8 && wireOk)) && ok
  | _, _ => ok := (← report "I4.D-inert-composition-wire-identical" false) && ok
  let observedE ← IO.mkRef (#[] : Array H1Observed)
  let counterE ← IO.mkRef (0 : Nat)
  let probeE ← mkTelemetryProbe
  let appE ← mkAppState probeE false false
  let appOnly := HttpOtel.compose Http.Telemetry.Observer.inert (appObserver appE)
  let resultE ← withH1Route 1 (h1PeerHandler observedE counterE) none fun port =>
    clientRun port "standalone" appOnly .get "/items/1"
  match resultE with
  | .error error => ok := (← report "I4.E-app-only-observability" false s!"{error}") && ok
  | .ok outcome => do
      let metrics ← probeE.metricRecords.get
      let adapterAbsent :=
        (← probeE.spanStarts.get).isEmpty &&
        (metricsNamed metrics "http.client.request.duration").isEmpty &&
        (metricsNamed metrics "http.client.active_requests").isEmpty &&
        (metricsNamed metrics "http.client.request.body.size").isEmpty &&
        (metricsNamed metrics "http.client.response.body.size").isEmpty
      let appPresent :=
        (metricsNamed metrics "app.payload.bytes").size == 1 &&
        (metricsNamed metrics "app.client.response.size").size == 1 &&
        (metricsNamed metrics "app.client.total.size").size == 1 &&
        (← probeE.logRecords.get).any fun record =>
          record.body == .string "app.client.complete"
      let wire ← observedE.get
      let noTrace := wire.size == 1 &&
        (findHeader? wire[0]!.headers "traceparent").isNone
      ok := (← report "I4.E-app-only-no-adapter-records"
        (isOk200 outcome "ok".toUTF8 && adapterAbsent && appPresent && noTrace)) && ok
  pure ok

/-! ## I5 — ambient/explicit client parenting and destination-role redaction -/

private def i5MarkerTraceContext : LeanIn.TraceContext :=
  { traceIdHi := 0x123456789abcdef0
    traceIdLo := 0x0fedcba987654321
    spanId := 0x1122334455667788
    flags := 1
    traceState := "cp=otel-marker" }

private def i5MarkerLocal : LeanIn.Task.Local :=
  { requestId := 5151, trace := "cp-otel-marker",
    traceContext := i5MarkerTraceContext }

private def i5ExpectedTrace? : Option Http.Telemetry.TraceContext :=
  match LeanIn.TraceContext.formatTraceparent i5MarkerTraceContext with
  | none => none
  | some traceparent =>
      Http.Telemetry.TraceContext.parse? traceparent
        (if i5MarkerTraceContext.traceState.isEmpty then none
         else some i5MarkerTraceContext.traceState)

private def i5ParentSpan? (ctx : Http.Telemetry.TraceContext) : Option Otel.SpanContext :=
  Otel.SpanContext.parse? (Http.Telemetry.TraceContext.format ctx)
    (ctx.traceState.getD "")

private def i5ObservedSpan? (obs : H1Observed) : Option Otel.SpanContext :=
  match findHeader? obs.headers "traceparent" with
  | none => none
  | some traceparent =>
      Otel.SpanContext.parse? traceparent
        ((findHeader? obs.headers "tracestate").getD "")

private def runStandaloneWithOptions {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls)
    (config : TransportLeanin.Client.Standalone.Config) (request : Request)
    (options : TransportLeanin.Client.CallOptions) :
    LeanIn.Task.Async RunOutcome := do
  match ← TransportLeanin.Client.Standalone.new e config controls with
  | .error error => pure (.error (.transport error))
  | .ok standalone => do
      let outcome ← TransportLeanin.Client.Standalone.run standalone request options
      let _ ← TransportLeanin.Client.Standalone.close standalone
      pure outcome

private def runClientOnceWithOptions {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls) (push : Push)
    (config : TransportLeanin.Client.Config) (request : Request)
    (options : TransportLeanin.Client.CallOptions) :
    LeanIn.Task.Async RunOutcome := do
  match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e config controls) with
  | .error error => pure (.error (.transport error))
  | .ok client => do
      let outcome ← TransportLeanin.Client.Client.run client request options
      let _ ← runUnpinnedIO push (TransportLeanin.Client.Client.close client)
      pure outcome

private def i5RequestForRun (method : Method) (port : Nat) (path : String)
    (query : Http.Query) (body : ByteArray) : IO Request := do
  let base ← makeRequest method port path [] body
  pure { base with url := { base.url with query := query } }

private def clientRunWithLocal (port : Nat)
    (observer : Http.Telemetry.Observer)
    (localCtx : LeanIn.Task.Local)
    (options : TransportLeanin.Client.CallOptions)
    (method : Method) (path : String) (query : Http.Query := .empty)
    (body : ByteArray := ByteArray.empty) :
    LeanIn.Task.EAsync IO.Error RunOutcome := do
  let config ← LeanIn.Task.EAsync.ofIO (makeStandaloneConfig port (telemetry := observer))
  let request ← LeanIn.Task.EAsync.ofIO (i5RequestForRun method port path query body)
  let e ← LeanIn.Task.EAsync.ofIO (LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1)
  let controls ← LeanIn.Task.EAsync.ofIO (freshControlsIO e)
  let result ← LeanIn.Task.EAsync.ofIO (IO.mkRef (none : Option RunOutcome))
  let driver : LeanIn.Task.Async Unit :=
    LeanIn.Task.Async.withLocal localCtx (do
      let outcome ← runStandaloneWithOptions e controls config request options
      LeanIn.Task.Async.ofIO (result.set (some outcome)))
  let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.runCarriers e 1 driver)
  match ← LeanIn.Task.EAsync.ofIO result.get with
  | some outcome => pure outcome
  | none => throw (.userError "the standalone driver did not produce a result")

private def clientFacadeRunWithLocal (port : Nat)
    (observer : Http.Telemetry.Observer)
    (localCtx : LeanIn.Task.Local)
    (options : TransportLeanin.Client.CallOptions)
    (method : Method) (path : String) (query : Http.Query := .empty)
    (body : ByteArray := ByteArray.empty) :
    LeanIn.Task.EAsync IO.Error RunOutcome := do
  let config := makeClientConfig (telemetry := observer)
  let request ← LeanIn.Task.EAsync.ofIO (i5RequestForRun method port path query body)
  let e ← LeanIn.Task.EAsync.ofIO (LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1)
  let controls ← LeanIn.Task.EAsync.ofIO (freshControlsIO e)
  let push := LeanIn.Runtime.sharedPush e
  let result ← LeanIn.Task.EAsync.ofIO (IO.mkRef (none : Option RunOutcome))
  let driver : LeanIn.Task.Async Unit :=
    LeanIn.Task.Async.withLocal localCtx (do
      let outcome ← runClientOnceWithOptions e controls push config request options
      LeanIn.Task.Async.ofIO (result.set (some outcome)))
  let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.runCarriers e 1 driver)
  match ← LeanIn.Task.EAsync.ofIO result.get with
  | some outcome => pure outcome
  | none => throw (.userError "the facade driver did not produce a result")

private def i5AmbientCase (port : Nat) (outcome : RunOutcome)
    (observed : Array H1Observed) (probe : TelemetryProbe)
    (expectedParent : Otel.SpanContext) : IO (Bool × String) := do
  let starts ← probe.spanStarts.get
  let ends ← probe.spanEnds.get
  let logs ← probeLogCount probe
  let metrics ← probe.metricRecords.get
  let outcomeOk := isOk200 outcome "ok".toUTF8
  let lifecycleOk := starts.size == 1 && ends == #[0] && logs == 0
  let start? := starts[0]?
  let obs? := observed[0]?
  let parentOk :=
    match start? with
    | some start =>
        start.parent? == some expectedParent &&
        start.context.traceId == expectedParent.traceId &&
        start.context.spanId != expectedParent.spanId
    | none => false
  let wireChildOk :=
    match start?, obs? with
    | some start, some obs =>
        match i5ObservedSpan? obs with
        | some wire =>
            sameSpanContext wire start.context &&
            wire.traceId == expectedParent.traceId &&
            wire.spanId != expectedParent.spanId &&
            wire.spanId == start.context.spanId
        | none => false
    | _, _ => false
  let wireMatchesChildOk :=
    match start?, obs? with
    | some start, some obs =>
        match i5ObservedSpan? obs with
        | some wire => sameSpanContext wire start.context
        | none => false
    | _, _ => false
  let defaultDestOk :=
    match start? with
    | some start =>
        findAttr? start.attributes "server.address" == some (.string "127.0.0.1") &&
        findAttr? start.attributes "server.port" == some (.int port) &&
        metrics.any fun record =>
          findAttr? record.attributes "server.address" == some (.string "127.0.0.1") &&
          findAttr? record.attributes "server.port" == some (.int port)
    | none => false
  let okRow := outcomeOk && lifecycleOk && parentOk && wireChildOk &&
    wireMatchesChildOk && defaultDestOk
  pure (okRow,
    s!"outcome={outcomeOk} lifecycle={lifecycleOk} parent={parentOk} \
       wireChild={wireChildOk} wireMatchesChild={wireMatchesChildOk} \
       defaultDest={defaultDestOk} parentGot={reprStr (start?.map (fun s => s.parent?))}")

private def i5ExplicitCase (port : Nat) (outcome : RunOutcome)
    (observed : Array H1Observed) (probe : TelemetryProbe)
    (explicitParent ambientParent : Otel.SpanContext) :
    IO (Bool × String) := do
  let starts ← probe.spanStarts.get
  let ends ← probe.spanEnds.get
  let logs ← probeLogCount probe
  let metrics ← probe.metricRecords.get
  let outcomeOk := isOk200 outcome "ok".toUTF8
  let lifecycleOk := starts.size == 1 && ends == #[0] && logs == 0
  let start? := starts[0]?
  let obs? := observed[0]?
  let parentOk :=
    match start? with
    | some start =>
        start.parent? == some explicitParent &&
        start.parent? != some ambientParent &&
        start.context.traceId == explicitParent.traceId &&
        start.context.spanId != explicitParent.spanId
    | none => false
  let wireChildOk :=
    match start?, obs? with
    | some start, some obs =>
        match i5ObservedSpan? obs with
        | some wire =>
            sameSpanContext wire start.context &&
            wire.traceId == explicitParent.traceId &&
            wire.spanId != explicitParent.spanId &&
            !sameSpanContext wire explicitParent &&
            !sameSpanContext wire ambientParent &&
            wire.traceId != ambientParent.traceId
        | none => false
    | _, _ => false
  let defaultDestOk :=
    match start? with
    | some start =>
        findAttr? start.attributes "server.address" == some (.string "127.0.0.1") &&
        findAttr? start.attributes "server.port" == some (.int port) &&
        metrics.any fun record =>
          findAttr? record.attributes "server.address" == some (.string "127.0.0.1") &&
          findAttr? record.attributes "server.port" == some (.int port)
    | none => false
  let okRow := outcomeOk && lifecycleOk && parentOk && wireChildOk && defaultDestOk
  pure (okRow,
    s!"outcome={outcomeOk} lifecycle={lifecycleOk} parent={parentOk} \
       wireChild={wireChildOk} defaultDest={defaultDestOk} \
       parentGot={reprStr (start?.map (fun s => s.parent?))}")

private def checkI5 : IO Bool := do
  let mut ok := true
  match i5ExpectedTrace? with
  | none =>
      ok := (← report "I5.A-ambient-parent-standalone-and-client" false
        "the marker trace context did not convert to a seam TraceContext") && ok
  | some markerTrace =>
      match i5ParentSpan? markerTrace with
      | none =>
          ok := (← report "I5.A-ambient-parent-standalone-and-client" false
            "the pinned W3C parser refused the marker parent") && ok
      | some expectedParent => do
          -- I5.A Standalone ambient parent.
          let observedSA ← IO.mkRef (#[] : Array H1Observed)
          let counterSA ← IO.mkRef (0 : Nat)
          let probeSA ← mkTelemetryProbe
          let obsSA ← observerOn probeSA
          let adapterSA ← ClientAdapter.new obsSA
          let resultSA ← withH1Route 1 (h1PeerHandler observedSA counterSA) none fun port => do
            let outcome ← clientRunWithLocal port adapterSA.observer i5MarkerLocal {}
              .get "/i5-ambient-a"
            pure (port, outcome)
          let mut sAOk := false
          let mut sADetail := ""
          match resultSA with
          | .error error => sADetail := s!"{error}"
          | .ok (port, outcome) => do
              let (caseOk, detail) ← i5AmbientCase port outcome
                (← observedSA.get) probeSA expectedParent
              sAOk := caseOk
              sADetail := detail
          -- I5.A Client facade ambient parent.
          let observedCA ← IO.mkRef (#[] : Array H1Observed)
          let counterCA ← IO.mkRef (0 : Nat)
          let probeCA ← mkTelemetryProbe
          let obsCA ← observerOn probeCA
          let adapterCA ← ClientAdapter.new obsCA
          let resultCA ← withH1Route 1 (h1PeerHandler observedCA counterCA) none fun port => do
            let outcome ← clientFacadeRunWithLocal port adapterCA.observer i5MarkerLocal {}
              .get "/i5-ambient-c"
            pure (port, outcome)
          let mut cAOk := false
          let mut cADetail := ""
          match resultCA with
          | .error error => cADetail := s!"{error}"
          | .ok (port, outcome) => do
              let (caseOk, detail) ← i5AmbientCase port outcome
                (← observedCA.get) probeCA expectedParent
              cAOk := caseOk
              cADetail := detail
          ok := (← report "I5.A-ambient-parent-standalone-and-client"
            (sAOk && cAOk)
            s!"standalone: {sADetail}; client: {cADetail}") && ok

          -- I5.B explicit parent precedence over ambient on Standalone and Client.
          let explicitTrace? := Http.Telemetry.TraceContext.ofParts?
            "66666666666666666666666666666666" "6666666666666666" 1 (some "explicit=state")
          match explicitTrace? with
          | none =>
              ok := (← report "I5.B-explicit-parent-standalone-and-client" false
                "TraceContext.ofParts? refused the explicit fixture parent") && ok
          | some explicitTrace =>
              match i5ParentSpan? explicitTrace with
              | none =>
                  ok := (← report "I5.B-explicit-parent-standalone-and-client" false
                    "the pinned W3C parser refused the explicit parent") && ok
              | some explicitParent => do
                  let explicitOptions : TransportLeanin.Client.CallOptions :=
                    { parent := some explicitTrace }
                  let observedSB ← IO.mkRef (#[] : Array H1Observed)
                  let counterSB ← IO.mkRef (0 : Nat)
                  let probeSB ← mkTelemetryProbe
                  let obsSB ← observerOn probeSB
                  let adapterSB ← ClientAdapter.new obsSB
                  let resultSB ← withH1Route 1 (h1PeerHandler observedSB counterSB) none
                    fun port => do
                      let outcome ← clientRunWithLocal port adapterSB.observer
                        i5MarkerLocal explicitOptions .get "/i5-explicit-s"
                      pure (port, outcome)
                  let mut sBOk := false
                  let mut sBDetail := ""
                  match resultSB with
                  | .error error => sBDetail := s!"{error}"
                  | .ok (port, outcome) => do
                      let (caseOk, detail) ← i5ExplicitCase port outcome
                        (← observedSB.get) probeSB explicitParent expectedParent
                      sBOk := caseOk
                      sBDetail := detail
                  let observedCB ← IO.mkRef (#[] : Array H1Observed)
                  let counterCB ← IO.mkRef (0 : Nat)
                  let probeCB ← mkTelemetryProbe
                  let obsCB ← observerOn probeCB
                  let adapterCB ← ClientAdapter.new obsCB
                  let resultCB ← withH1Route 1 (h1PeerHandler observedCB counterCB) none
                    fun port => do
                      let outcome ← clientFacadeRunWithLocal port adapterCB.observer
                        i5MarkerLocal explicitOptions .get "/i5-explicit-c"
                      pure (port, outcome)
                  let mut cBOk := false
                  let mut cBDetail := ""
                  match resultCB with
                  | .error error => cBDetail := s!"{error}"
                  | .ok (port, outcome) => do
                      let (caseOk, detail) ← i5ExplicitCase port outcome
                        (← observedCB.get) probeCB explicitParent expectedParent
                      cBOk := caseOk
                      cBDetail := detail
                  -- Defaulted CallOptions still captures the ambient marker parent.
                  let observedSBC ← IO.mkRef (#[] : Array H1Observed)
                  let counterSBC ← IO.mkRef (0 : Nat)
                  let probeSBC ← mkTelemetryProbe
                  let obsSBC ← observerOn probeSBC
                  let adapterSBC ← ClientAdapter.new obsSBC
                  let resultSBC ← withH1Route 1 (h1PeerHandler observedSBC counterSBC) none
                    fun port => do
                      let outcome ← clientRunWithLocal port adapterSBC.observer
                        i5MarkerLocal ({} : TransportLeanin.Client.CallOptions)
                        .get "/i5-default-s"
                      pure (port, outcome)
                  let mut sBCOk := false
                  let mut sBCDetail := ""
                  match resultSBC with
                  | .error error => sBCDetail := s!"{error}"
                  | .ok (port, outcome) => do
                      let (caseOk, detail) ← i5AmbientCase port outcome
                        (← observedSBC.get) probeSBC expectedParent
                      sBCOk := caseOk
                      sBCDetail := detail
                  let observedCBC ← IO.mkRef (#[] : Array H1Observed)
                  let counterCBC ← IO.mkRef (0 : Nat)
                  let probeCBC ← mkTelemetryProbe
                  let obsCBC ← observerOn probeCBC
                  let adapterCBC ← ClientAdapter.new obsCBC
                  let resultCBC ← withH1Route 1 (h1PeerHandler observedCBC counterCBC) none
                    fun port => do
                      let outcome ← clientFacadeRunWithLocal port adapterCBC.observer
                        i5MarkerLocal ({ } : TransportLeanin.Client.CallOptions)
                        .get "/i5-default-c"
                      pure (port, outcome)
                  let mut cBCOk := false
                  let mut cBCDetail := ""
                  match resultCBC with
                  | .error error => cBCDetail := s!"{error}"
                  | .ok (port, outcome) => do
                      let (caseOk, detail) ← i5AmbientCase port outcome
                        (← observedCBC.get) probeCBC expectedParent
                      cBCOk := caseOk
                      cBCDetail := detail
                  let okRow := sBOk && cBOk && sBCOk && cBCOk
                  ok := (← report "I5.B-explicit-parent-standalone-and-client" okRow
                    s!"standalone: {sBDetail}; client: {cBDetail}; \
                       defaultStandalone: {sBCDetail}; defaultClient: {cBCDetail}") && ok

  -- I5.C destination-role redaction over loopback with real destination control.
  match Http.Telemetry.DestinationRole.of? "storage.read" with
  | none =>
      ok := (← report "I5.C-destination-role-redaction" false
        "DestinationRole.of? refused the fixture role") && ok
  | some role => do
      let roleOptions : TransportLeanin.Client.CallOptions :=
        { destinationRole := some role }
      let observedRole ← IO.mkRef (#[] : Array H1Observed)
      let counterRole ← IO.mkRef (0 : Nat)
      let probeRole ← mkTelemetryProbe
      let obsRole ← observerOn probeRole
      let adapterRole ← ClientAdapter.new obsRole
      let resultRole ← withH1Route 1 (h1PeerHandler observedRole counterRole) none
        fun port => do
          let outcome ← clientRunWithLocal port adapterRole.observer i5MarkerLocal
            roleOptions .get "/private/signed" (Http.Query.raw "token=SECRET")
          pure (port, outcome)
      let mut roleOk := false
      let mut roleDetail := ""
      match resultRole with
      | .error error => roleDetail := s!"{error}"
      | .ok (port, outcome) => do
          let starts ← probeRole.spanStarts.get
          let ends ← probeRole.spanEnds.get
          let logs ← probeLogCount probeRole
          let metrics ← probeRole.metricRecords.get
          let wire ← observedRole.get
          let outcomeOk := isOk200 outcome "ok".toUTF8
          let lifecycleOk := starts.size == 1 && ends == #[0] && logs == 0
          let start? := starts[0]?
          let obs? := wire[0]?
          let wireSecretOk :=
            match obs? with
            | some observed =>
                containsSubstring observed.target "/private/signed" &&
                containsSubstring observed.target "token=SECRET"
            | none => false
          let wireChildOk :=
            match start?, obs? with
            | some start, some observed =>
                match i5ObservedSpan? observed with
                | some parsed => sameSpanContext parsed start.context
                | none => false
            | _, _ => false
          let startRedactedOk :=
            match start? with
            | some start =>
                findAttr? start.attributes "server.address" == some (.string role.text) &&
                findAttr? start.attributes "url.scheme" == none &&
                findAttr? start.attributes "server.port" == none &&
                findAttr? start.attributes "url.template" == none
            | none => false
          let metricsRedactedOk :=
            metrics.all fun record =>
              findAttr? record.attributes "server.address" == some (.string role.text) &&
              findAttr? record.attributes "url.scheme" == none &&
              findAttr? record.attributes "server.port" == none &&
              findAttr? record.attributes "url.template" == none
          let endAttrs ← probeSpanAttrs probeRole 0
          let endRedactedOk :=
            findAttr? endAttrs "server.address" == none &&
            findAttr? endAttrs "url.scheme" == none &&
            findAttr? endAttrs "server.port" == none
          let needles : List String :=
            ["127.0.0.1", toString port, "/private/signed", "token=SECRET", "SECRET", "signed"]
          let mut noMention := true
          for needle in needles do
            if ← probeMentions probeRole needle then noMention := false
          -- Affirmative default-destination control through the same probe detector.
          let observedDefault ← IO.mkRef (#[] : Array H1Observed)
          let counterDefault ← IO.mkRef (0 : Nat)
          let probeDefault ← mkTelemetryProbe
          let obsDefault ← observerOn probeDefault
          let adapterDefault ← ClientAdapter.new obsDefault
          let resultDefault ← withH1Route 1 (h1PeerHandler observedDefault counterDefault)
            none fun port => do
              let outcome ← clientRunWithLocal port adapterDefault.observer
                i5MarkerLocal ({ } : TransportLeanin.Client.CallOptions)
                .get "/i5-role-default"
              pure (port, outcome)
          let mut defaultOk := false
          let mut defaultDetail := ""
          match resultDefault with
          | .error error => defaultDetail := s!"{error}"
          | .ok (port, outcome) => do
              let startsD ← probeDefault.spanStarts.get
              let outcomesD := isOk200 outcome "ok".toUTF8
              let startAttrsD :=
                match startsD[0]? with
                | some start =>
                    findAttr? start.attributes "server.address" ==
                      some (.string "127.0.0.1") &&
                    findAttr? start.attributes "server.port" == some (.int port)
                | none => false
              let hostMention ← probeMentions probeDefault "127.0.0.1"
              let portMention ← probeMentions probeDefault (toString port)
              defaultOk := outcomesD && startAttrsD && hostMention && portMention
              defaultDetail :=
                s!"outcome={outcomesD} startAttrs={startAttrsD} \
                   hostMention={hostMention} portMention={portMention}"
          -- Seeded detector control for path/query needles.
          let seedProbe ← mkTelemetryProbe
          seedProbe.spanStarts.modify fun xs =>
            xs.push
              { index := 0, name := "seed", parent? := none, kind := .client,
                attributes := [("seed.path", .string "/private/signed"),
                               ("seed.query", .string "token=SECRET")],
                links := [], context := Otel.SpanContext.invalid }
          let seedPathHit ← probeMentions seedProbe "/private/signed"
          let seedQueryHit ← probeMentions seedProbe "token=SECRET"
          let seedSecretHit ← probeMentions seedProbe "SECRET"
          let seedOk := seedPathHit && seedQueryHit && seedSecretHit
          roleOk := outcomeOk && lifecycleOk && wireSecretOk && wireChildOk &&
            startRedactedOk && metricsRedactedOk && endRedactedOk && noMention &&
            defaultOk && seedOk
          roleDetail :=
            s!"outcome={outcomeOk} lifecycle={lifecycleOk} wireSecret={wireSecretOk} \
               wireChild={wireChildOk} startRedacted={startRedactedOk} \
               metricsRedacted={metricsRedactedOk} endRedacted={endRedactedOk} \
               noMention={noMention} default={defaultDetail} seed={seedOk} \
               target={reprStr ((wire[0]?).map (fun r => r.target))}"
      ok := (← report "I5.C-destination-role-redaction" roleOk roleDetail) && ok
  pure ok

def runAll : IO Bool := do
  let mut ok := true
  ok := (← checkI1) && ok
  ok := (← checkI2) && ok
  ok := (← checkI3) && ok
  ok := (← checkI4) && ok
  ok := (← checkI5) && ok
  pure ok

end HttpOtelIntegrationContract

def main : IO UInt32 := do
  let _ ← HttpOtelIntegrationContract.runAll
  let failures ← HttpOtelIntegrationContract.failCountRef.get
  if failures == 0 then
    pure 0
  else
    pure 1

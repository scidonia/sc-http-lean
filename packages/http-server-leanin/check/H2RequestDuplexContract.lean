/-
  H2 request-body streaming and duplex-primitive contract.

  Actor: check-owned loopback clients and peers. A raw h2c downstream client drives the public
  `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink` route (and its fixed `.inline` sibling
  for the buffering control); a check-owned loopback h2c origin peer and a check-owned loopback
  HTTP/1.1 origin peer stand in for the upstream origin, recording each received body observation
  and gated response pieces. Handler work lifts the live request-body adapter
  `H2BodyReader.toBodySource` into a worker-bound `TransportLeanin.Client.Standalone` stream.

  Boundary: the public serving routes, the announced loopback listener, the raw h2c/H1 wire frames
  decoded by the public `Http.H2.Codec` and `Http.Wire` helpers, the public `H2BodyReader`,
  `H2BodySource`, `H2ResponsePlanHandler`/`H2ResponseSink` surfaces, the public client
  `Standalone.new`/`openStream`/`StreamHandle.next?` surface, and check-owned mutex registers and
  channel latches. No wall clock, sleep, external network or model is used.

  Scenarios:
    H2RD1 — live H2 request body forwarded incrementally through the opted-in route and public body
      source: the origin observes the first body piece before downstream `END_STREAM`, the body
      reaches it in order with the final observation ending the stream, the response matches the
      scripted status/headers/body/trailers/end, a bodyless GET completes on the same connection,
      and a default `ownerLaneHandler := false` request produces the existing finite 502 refusal
      before any upstream request.
    H2RD2 — bidirectional head pass-through with concurrent request-body pumping over an H2
      origin: the downstream observes the upstream response head and first token while its request
      is still open, then releases the final piece and receives the exact ordered events; the same
      flow over an H1 write-first origin and a bodyless GET control complete exactly.
    H2RD3 — live request-body flow control with a small advertised receive window and a gated
      handler: no stream credit is granted while the handler is gated, and after release the stream
      credit returns the consumed body in order with the exact full body upstream and exact
      response; a pre-released gate control completes with the same byte relation.
    H2RD4 — cancellation, reset and GOAWAY scoping: a downstream `RST_STREAM` mid-body marks the
      live request body source with the typed reset detail, cancels only that upstream stream, and
      leaves a bodyful sibling and a subsequent bodyless control completing on the connection; an
      upstream reset mid-body and an upstream GOAWAY/close mid-body map to typed stream failures
      on that downstream stream only, with no clean synthetic completion and a completing sibling.
    H2RD-control-default-dispatch — bodyful default `.mailbox` refusal and `.inline` END_STREAM
      buffering controls.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-request-duplex-contract && timeout --kill-after=1s 120s lake exe http-server-leanin-h2-request-duplex-contract'
-/
import Http
import Http.Value
import Http.Wire
import Http.H1
import Http.H2
import Http.Protocol
import Http.Server
import Http.Session
import Http.Session.Transport
import Http.Client.Config
import HttpServerLeanin
import H2Peer
import TransportLeanin.Client
import TransportLeanin.Config
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Net.Tcp
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex

open Http
open H2Peer
open HttpServerLeanin
open TransportLeanin.Client

namespace H2RequestDuplexContract

/-! ## Reporting and assertions -/

private initialize passCountRef : IO.Ref Nat ← IO.mkRef 0
private initialize failCountRef : IO.Ref Nat ← IO.mkRef 0

def pass (label : String) : IO Unit := do
  passCountRef.modify fun count => count + 1
  IO.println s!"PASS {label}"

def fail (label detail : String) : IO Unit := do
  failCountRef.modify fun count => count + 1
  IO.println s!"FAIL {label}: {detail}"

def verifyTrue (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    pass label
    pure true
  else do
    fail label detail
    pure false

def verifyTrueL (label : String) (condition : Bool) : IO Bool :=
  verifyTrue label "the condition did not hold" condition

def verifyEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α) : IO Bool :=
  if expected == actual then do
    pass label
    pure true
  else do
    fail label s!"expected {reprStr expected}, observed {reprStr actual}"
    pure false

def verifyBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    pass label
    pure true
  else do
    fail label s!"expected {describeBytes expected}, observed {describeBytes actual}"
    pure false

def verifyStatus (label : String) (expected : Nat) (response : WireResponse) : IO Bool :=
  verifyEq label (some expected) response.status

def verifyBody (label : String) (expected : ByteArray) (response : WireResponse) : IO Bool :=
  verifyBytes label expected response.body

def verifyFields (label : String) (expected : Array (String × String))
    (response : WireResponse) : IO Bool :=
  verifyEq label expected response.fields

def verifyTrailers (label : String) (expected : Array (String × String))
    (response : WireResponse) : IO Bool :=
  verifyEq label expected response.trailers

def wireOfBuild (build : ResponseBuild) : WireResponse :=
  { status := build.status, fields := build.fields, body := build.body,
    trailers := build.trailers }

def describeErrorText : IO.Error → String
  | .userError message => message
  | other => toString other

/-! ## EAsync / Async bridging -/

def ioAsync {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

/-- A one-shot latch whose release resolves the waiting handler through the route executor's
shared inject rather than settling it on an owner pinned lane. A handler resumed through a
channel close carries its owner-stop settlement and can then block a pinned verb it issues in the
same step; resolving a Join through the shared push delivers the continuation as ordinary shared
executor work. -/
structure Latch where
  cell : LeanIn.Task.Join Unit
  push : LeanIn.Task.Item → BaseIO Unit

def Latch.new (executor : CheckExecutor) : IO Latch := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  pure { cell := cell, push := LeanIn.Runtime.sharedPush executor }

def Latch.release (latch : Latch) : IO Unit := do
  LeanIn.Task.Join.resolveFirst latch.cell latch.push ()

def Latch.await (latch : Latch) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell latch.cell)
  pure ()

def mapClientErrorAsync {α : Type}
    (action : LeanIn.Task.Async (Except TransportLeanin.Client.Error α)) :
    LeanIn.Task.Async (Except IO.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (toString error))) ctx') ctx⟩

def mapPolicyErrorAsync {α : Type}
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    LeanIn.Task.Async (Except IO.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error failure => .error (.userError (reprStr failure))) ctx') ctx⟩

def liftClientE {α : Type}
    (action : LeanIn.Task.Async (Except TransportLeanin.Client.Error α)) :
    LeanIn.Task.EAsync IO.Error α :=
  mapClientErrorAsync action

def liftPolicyE {α : Type}
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    LeanIn.Task.EAsync IO.Error α :=
  mapPolicyErrorAsync action

def captureE {α : Type} (action : LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error (Except IO.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩

def awaitClientResult {α : Type}
    (action : LeanIn.Task.Async (Except TransportLeanin.Client.Error α)) :
    LeanIn.Task.EAsync IO.Error (Except TransportLeanin.Client.Error α) :=
  LeanIn.Task.EAsync.ofAsync action

def awaitPolicyResult {α : Type}
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    LeanIn.Task.EAsync IO.Error
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α) :=
  LeanIn.Task.EAsync.ofAsync action

def pinnedAction {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync (LeanIn.Task.EAsync.ofAsync action))

def callOnClientWorker {α : Type} (e : CheckExecutor) (body : LeanIn.Runtime.Pinned α) :
    LeanIn.Task.Async (Except String α) := do
  match ← LeanIn.Runtime.Pinned.startOn e 0 body with
  | .error refusal => pure (.error s!"Pinned.startOn 0 refused: {reprStr refusal}")
  | .ok entry =>
      match ← LeanIn.Runtime.PinnedEntry.await entry with
      | .completed value => pure (.ok value)
      | .failed cause => pure (.error s!"the pinned entry failed: {cause}")
      | .cancelled cause => pure (.error s!"the pinned entry was cancelled: {cause}")
      | .laneStopped => pure (.error "the pinned entry settled laneStopped")

def runOnClientExecutor {α : Type} (executor : CheckExecutor)
    (action : LeanIn.Task.Async α) : LeanIn.Task.EAsync IO.Error α := do
  let cell ← ioAsync (LeanIn.Task.Join.new (α := Except IO.Error α))
  let worker : LeanIn.Task.Async Unit := do
    let outcome ← callOnClientWorker executor (pinnedAction action)
    let result : Except IO.Error α :=
      match outcome with
      | .ok value => .ok value
      | .error message => .error (.userError message)
    LeanIn.Task.Async.ofIO
      (LeanIn.Task.Join.resolveFirst cell (LeanIn.Runtime.sharedPush executor) result)
  let _ ← ioAsync (LeanIn.Runtime.Spawn.spawn executor .normal worker)
  awaitJoinCell cell

/-! ## Utilities -/

def makeHeaders (pairs : Array (String × String)) : IO (Array Http.Header) := do
  let mut out : Array Http.Header := #[]
  for pair in pairs do
    match Http.Header.of? pair.1 pair.2 with
    | .ok header => out := out.push header
    | .error error =>
        throw (IO.userError
          s!"the header {reprStr pair.1} is invalid: {reprStr error}")
  pure out

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

def freshControls (executor : CheckExecutor) : IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let harnessClock ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake harnessClock
    (LeanIn.Runtime.sharedPush executor)
  let base ← TransportLeanin.Controls.withoutStop hooks clock
  pure (pure base)

def standaloneConfig (host : String) (port : Nat)
    (protocol : Http.Protocol.Preference) :
    Except String TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := "http", host := host, port := some port, path := "/" }
  let origin ← match Http.Client.Origin.ofUrl? url with
    | some origin => pure origin
    | none => throw "the upstream URL has no canonical origin"
  let retry : Http.Policy.Retry.Policy Nat := { maxAttempts := 1 }
  pure {
    destination := {
      origin := origin
      protocol := protocol
      retry := retry
      maxBodyBytes := 1 <<< 20 }
    maxConnections := 1
    pendingLimit := 64 }

def failureResult (status : Nat) (detail : String) : H2ResponsePlanResult :=
  .finite {
    head := {
      status := { code := status }
      headers := #[]
      body := some (Http.BodySource.ofBytes detail.toUTF8) }
    trailers := #[] }

def describePolicyFailure
    (failure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) : String :=
  reprStr failure

/-! ## Handler register -/

structure HandlerEntry where
  streamId : UInt32
  path : String
  started : Bool := false
  streaming : Bool := false
  finiteStatus? : Option Nat := none
  clientError? : Option TransportLeanin.Client.Error := none
  upstreamFailure? :
      Option (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) := none
  producerFailure? :
      Option (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) := none
  producerDetail? : Option String := none
  sourcePieces : Array ByteArray := #[]
  sourceEnded : Bool := false
  sourceError? : Option String := none
deriving Repr

def ensureEntry (entries : Array HandlerEntry) (streamId : UInt32)
    (path : String) : Array HandlerEntry :=
  if entries.any (fun entry => entry.streamId == streamId) then entries
  else entries.push { streamId := streamId, path := path }

def updateEntry (register : Std.Mutex (Array HandlerEntry)) (streamId : UInt32)
    (path : String) (f : HandlerEntry → HandlerEntry) : IO Unit :=
  register.atomically do
    let before ← get
    let entries := ensureEntry before streamId path
    set (entries.map fun entry =>
      if entry.streamId == streamId then f entry else entry)

def entryFor? (register : Std.Mutex (Array HandlerEntry)) (streamId : UInt32) :
    IO (Option HandlerEntry) :=
  register.atomically do
    pure ((← get).findSome? fun entry =>
      if entry.streamId == streamId then some entry else none)

def markStarted (register : Std.Mutex (Array HandlerEntry)) (streamId : UInt32)
    (path : String) : IO Unit :=
  updateEntry register streamId path fun entry => { entry with started := true }

def markStreaming (register : Std.Mutex (Array HandlerEntry)) (streamId : UInt32)
    (path : String) : IO Unit :=
  updateEntry register streamId path
    fun entry => { entry with streaming := true, finiteStatus? := none }

def markFinite (register : Std.Mutex (Array HandlerEntry)) (streamId : UInt32)
    (path : String) (status : Nat) : IO Unit :=
  updateEntry register streamId path
    fun entry => { entry with finiteStatus? := some status, streaming := false }

def recordClientError (register : Std.Mutex (Array HandlerEntry)) (streamId : UInt32)
    (path : String) (error : TransportLeanin.Client.Error) : IO Unit :=
  updateEntry register streamId path fun entry => { entry with clientError? := some error }

def recordUpstreamFailure (register : Std.Mutex (Array HandlerEntry))
    (streamId : UInt32) (path : String)
    (failure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) : IO Unit :=
  updateEntry register streamId path
    fun entry => { entry with upstreamFailure? := some failure }

def recordProducerFailure (register : Std.Mutex (Array HandlerEntry))
    (streamId : UInt32) (path : String)
    (failure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) : IO Unit :=
  updateEntry register streamId path
    fun entry => { entry with producerFailure? := some failure }

def recordProducerDetail (register : Std.Mutex (Array HandlerEntry))
    (streamId : UInt32) (path : String) (detail : String) : IO Unit :=
  updateEntry register streamId path
    fun entry => { entry with producerDetail? := some detail }

def recordSourcePiece (register : Std.Mutex (Array HandlerEntry))
    (streamId : UInt32) (path : String) (bytes : ByteArray) : IO Unit :=
  updateEntry register streamId path
    fun entry => { entry with sourcePieces := entry.sourcePieces.push bytes }

def recordSourceEnd (register : Std.Mutex (Array HandlerEntry))
    (streamId : UInt32) (path : String) : IO Unit :=
  updateEntry register streamId path fun entry => { entry with sourceEnded := true }

def recordSourceError (register : Std.Mutex (Array HandlerEntry))
    (streamId : UInt32) (path : String) (detail : String) : IO Unit :=
  updateEntry register streamId path
    fun entry => { entry with sourceError? := some detail }

/-! ## Origin peers: shared observations -/

structure OriginPiece where
  connection : Nat
  streamId : UInt32
  path : String
  bytes : ByteArray
  endStream : Bool
deriving Repr, BEq

structure OriginRequest where
  connection : Nat
  method : String
  path : String
deriving Repr, BEq

structure OriginFrame where
  connection : Nat
  direction : String
  kind : String
  streamId : UInt32
  endStream : Bool
deriving Repr, BEq

structure OriginState where
  accepts : Nat := 0
  closes : Nat := 0
  requests : Array OriginRequest := #[]
  pieces : Array OriginPiece := #[]
  cancelled : Array (Nat × UInt32) := #[]
  frames : Array OriginFrame := #[]
  failures : Array String := #[]

structure OriginShared where
  state : Std.Mutex OriginState
  pushRef : Std.Mutex (Option (LeanIn.Task.Item → BaseIO Unit))
  nextConn : IO.Ref Nat

def OriginShared.new : IO OriginShared := do
  pure { state := ← Std.Mutex.new ({} : OriginState),
         pushRef := ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit)),
         nextConn := ← IO.mkRef 0 }

def OriginShared.snapshot (shared : OriginShared) : IO OriginState :=
  shared.state.atomically do pure (← get)

def OriginShared.record (shared : OriginShared) (f : OriginState → OriginState) : IO Unit :=
  shared.state.atomically do set (f (← get))

def OriginShared.recordRequest (shared : OriginShared) (request : OriginRequest) : IO Unit :=
  shared.record fun state => { state with requests := state.requests.push request }

def OriginShared.recordPiece (shared : OriginShared) (piece : OriginPiece) : IO Unit :=
  shared.record fun state => { state with pieces := state.pieces.push piece }

def OriginShared.recordCancelled (shared : OriginShared)
    (connection : Nat) (streamId : UInt32) : IO Unit :=
  shared.record fun state =>
    { state with cancelled := state.cancelled.push (connection, streamId) }

def OriginShared.recordFrame (shared : OriginShared) (frame : OriginFrame) : IO Unit :=
  shared.record fun state => { state with frames := state.frames.push frame }

def OriginShared.recordFailure (shared : OriginShared) (detail : String) : IO Unit :=
  shared.record fun state => { state with failures := state.failures.push detail }

def OriginShared.recordClose (shared : OriginShared) : IO Unit :=
  shared.record fun state => { state with closes := state.closes + 1 }

def OriginShared.recordAccept (shared : OriginShared) : IO Nat :=
  shared.state.atomically do
    let state ← get
    set { state with accepts := state.accepts + 1 }
    pure state.accepts

def OriginShared.nextConnection (shared : OriginShared) : IO Nat :=
  shared.nextConn.modifyGet fun n => (n, n + 1)

def OriginShared.isCancelled (shared : OriginShared) (connection : Nat)
    (streamId : UInt32) : IO Bool :=
  shared.state.atomically do
    pure ((← get).cancelled.any fun entry =>
      entry.1 == connection && entry.2 == streamId)

def OriginShared.push (shared : OriginShared) : IO (LeanIn.Task.Item → BaseIO Unit) := do
  match ← shared.pushRef.atomically do pure (← get) with
  | some push => pure push
  | none => throw (IO.userError "the origin peer executor push was not published")

def stopOriginPeer (shared : OriginShared) (stopCell : LeanIn.Task.Join Unit)
    (thread : _root_.Task (Except IO.Error Unit)) (stopped : Std.Mutex Bool) : IO Unit := do
  let first ← stopped.atomically do
    let already ← get
    if already then pure false else do
      set true
      pure true
  if first then do
    let push ← shared.push
    LeanIn.Task.Join.resolveFirst stopCell push ()
  let _ ← IO.wait thread
  pure ()

def originThreadMain (announce : Announce) (shared : OriginShared)
    (program : LeanIn.Task.Join Unit → LeanIn.Task.EAsync IO.Error Unit)
    (stopCell : LeanIn.Task.Join Unit) : IO Unit := do
  try
    LeanIn.Runtime.withCarrierLoop fun loop => do
      let peerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let push := LeanIn.Runtime.sharedPush peerExecutor
      shared.pushRef.atomically do set (some push)
      let outcome ← LeanIn.Runtime.runOn loop peerExecutor (program stopCell)
      match outcome with
      | .ok () => pure ()
      | .error error => shared.recordFailure s!"origin peer program failed: {error}"
  catch error => do
    Announce.fail announce error
    shared.recordFailure s!"origin peer thread failed: {error}"

def bytesToText (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => text
  | none => s!"<{bytes.size} octets>"

def frameKindName (frame : Frame) : String :=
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
      if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then "PING_ACK"
      else "PING"
  | .goAway => "GOAWAY"
  | .windowUpdate => "WINDOW_UPDATE"
  | .continuation => "CONTINUATION"
  | .unknown code => s!"UNKNOWN {code.toNat}"

/-! ## Origin scripts -/

structure OriginToken where
  bytes : ByteArray
  gate : Option Gate := none

inductive OriginFailure where
  | reset (code : UInt32)
  | closeConnection
  | goAway (code : UInt32) (lastStreamId : UInt32)

structure OriginScript where
  status : Nat := 200
  headers : Array (String × String) := #[]
  trailers : Array (String × String) := #[]
  tokens : Array OriginToken := #[]
  headAfterFirstBody : Bool := false
  endAfterRequestBody : Bool := false
  failBeforeHead : Option OriginFailure := none
  bodyPieceGate : Option Gate := none
  rstGate : Option Gate := none

structure H1Script where
  status : Nat := 200
  headers : Array (String × String) := #[]
  trailers : Array (String × String) := #[]
  tokens : Array ByteArray := #[]

def chooseScript {α : Type} (defaultScript : α) (scripts : Array (String × α))
    (path : String) : α :=
  match scripts.find? (fun entry => entry.1 == path) with
  | some entry => entry.2
  | none => defaultScript

/-! ## Scripted h2c origin peer -/

structure H2OriginConfig where
  announce : Announce
  defaultScript : OriginScript
  scripts : Array (String × OriginScript) := #[]

structure H2OriginPeer where
  port : Nat
  shared : OriginShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

structure H2OriginStream where
  streamId : UInt32
  path : String
  script : OriginScript
  firstBodyGate : Gate
  bodyEndGate : Gate

structure H2OriginConn where
  shared : OriginShared
  connId : Nat
  conn : LeanIn.Runtime.Conn
  hooks : LeanIn.Runtime.Hooks
  buf : IO.Ref ByteArray
  sendLock : LeanIn.Task.Sync.Mutex

def H2OriginConn.recordFrame (ctx : H2OriginConn) (direction : String)
    (frame : Frame) : IO Unit :=
  ctx.shared.recordFrame {
    connection := ctx.connId
    direction := direction
    kind := frameKindName frame
    streamId := frame.streamId
    endStream := (frame.frameType == .data || frame.frameType == .headers)
      && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream }

def H2OriginConn.sendFrame (ctx : H2OriginConn) (frame : Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Mutex.lock ctx.sendLock)
  let outcome : Except IO.Error Unit ← try
      match encodeFrame frame with
      | .error message => pure (.error (.userError message))
      | .ok bytes => do
          let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
          ioAsync (ctx.recordFrame "server" frame)
          pure (.ok ())
    catch error => pure (.error error)
  let push ← ioAsync (ctx.shared.push)
  ioAsync (LeanIn.Task.Sync.Mutex.unlock ctx.sendLock push)
  match outcome with
  | .ok () => pure ()
  | .error error => throw error

def H2OriginConn.sendHeaders (ctx : H2OriginConn) (streamId : UInt32)
    (status : Nat) (headers : Array (String × String)) (endStream : Bool := false) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let fields := #[headerField ":status" (toString status)]
    ++ headers.map (fun pair => headerField pair.1 pair.2)
  ctx.sendFrame (headersFrame streamId fields endStream)

def H2OriginConn.sendTrailers (ctx : H2OriginConn) (streamId : UInt32)
    (fields : Array (String × String)) : LeanIn.Task.EAsync IO.Error Unit := do
  let hpack := fields.map fun pair => headerField pair.1 pair.2
  let block := encodeHeaderBlock hpack
  ctx.sendFrame {
    frameType := .headers
    flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
      Http.H2.Codec.Flags.endStream
    streamId := streamId
    payload := block }

partial def h2OriginRecvMore (ctx : H2OriginConn) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let outcome : Option (Option ByteArray) ← try
      let got? ← LeanIn.Runtime.Conn.recv ctx.conn ctx.hooks 65536
      pure (some got?)
    catch _ => pure none
  match outcome with
  | none => pure false
  | some none => pure false
  | some (some bytes) =>
      if bytes.isEmpty then h2OriginRecvMore ctx
      else do
        let current ← ioAsync ctx.buf.get
        ioAsync (ctx.buf.set (current ++ bytes))
        pure true

partial def h2OriginReadFrame? (ctx : H2OriginConn) :
    LeanIn.Task.EAsync IO.Error (Option Frame) := do
  let buffer ← ioAsync ctx.buf.get
  match Http.H2.Codec.decode buffer 0 with
  | .ok (frame, consumed) => do
      ioAsync (ctx.buf.set (buffer.extract consumed buffer.size))
      pure (some frame)
  | .error .incompleteHeader =>
      if ← h2OriginRecvMore ctx then h2OriginReadFrame? ctx else pure none
  | .error (.incompletePayload _ _) =>
      if ← h2OriginRecvMore ctx then h2OriginReadFrame? ctx else pure none
  | .error error => do
      ioAsync (ctx.shared.recordFailure
        s!"h2 origin connection {ctx.connId}: frame decode failed: {reprStr error}")
      pure none

partial def h2OriginReadPreface (ctx : H2OriginConn) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let rec ensure (count : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
    let buffer ← ioAsync ctx.buf.get
    if buffer.size >= count then pure true
    else if ← h2OriginRecvMore ctx then ensure count else pure false
  if ← ensure 24 then do
    let buffer ← ioAsync ctx.buf.get
    if buffer.extract 0 24 == Http.H2.connectionPreface then do
      ioAsync (ctx.buf.set (buffer.extract 24 buffer.size))
      pure true
    else do
      ioAsync (ctx.shared.recordFailure
        s!"h2 origin connection {ctx.connId}: client preface did not match")
      pure false
  else pure false

def releaseGate (gate : Gate) : IO Unit := do
  if !(← Gate.isReleased gate) then Gate.release gate

def h2OriginPerformFailure (ctx : H2OriginConn) (streamId : UInt32)
    (failure : OriginFailure) : LeanIn.Task.EAsync IO.Error Unit := do
  match failure with
  | .reset code =>
      try ctx.sendFrame (rstStreamFrame streamId code) catch _ => pure ()
  | .closeConnection =>
      ioAsync (do try LeanIn.Runtime.Io.close ctx.conn catch _ => pure ())
  | .goAway code lastStreamId =>
      let payload := u32Bytes (lastStreamId &&& 0x7fffffff) ++ u32Bytes code
      let frame : Frame := {
        frameType := .goAway, flags := Http.H2.Codec.Flags.none,
        streamId := 0, payload := payload }
      (try ctx.sendFrame frame catch _ => pure ())
      ioAsync (do try LeanIn.Runtime.Io.close ctx.conn catch _ => pure ())

partial def h2OriginSendTokens (ctx : H2OriginConn) (streamId : UInt32)
    (tokens : List OriginToken) : LeanIn.Task.EAsync IO.Error Bool := do
  match tokens with
  | [] => pure false
  | token :: rest =>
      if ← ioAsync (ctx.shared.isCancelled ctx.connId streamId) then pure true
      else do
        match token.gate with
        | some gate => Gate.wait gate
        | none => pure ()
        if ← ioAsync (ctx.shared.isCancelled ctx.connId streamId) then pure true
        else do
          let sent ← try
              ctx.sendFrame (dataFrame streamId token.bytes false)
              pure true
            catch _ => pure false
          if !sent then pure true else h2OriginSendTokens ctx streamId rest

partial def h2OriginSendScript (ctx : H2OriginConn) (streamId : UInt32)
    (stream : H2OriginStream) : LeanIn.Task.EAsync IO.Error Unit := do
  let script := stream.script
  match script.failBeforeHead with
  | some failure => h2OriginPerformFailure ctx streamId failure
  | none => do
      if script.headAfterFirstBody then Gate.wait stream.firstBodyGate
      (try ctx.sendHeaders streamId script.status script.headers false catch _ => pure ())
      let cancelled ← h2OriginSendTokens ctx streamId script.tokens.toList
      if cancelled then pure ()
      else do
        if script.endAfterRequestBody then do
          Gate.wait stream.bodyEndGate
          pure ()
        let cancelledAfter ← ioAsync (ctx.shared.isCancelled ctx.connId streamId)
        if cancelledAfter then pure ()
        else do
          try
            if script.trailers.isEmpty then
              ctx.sendFrame (dataFrame streamId ByteArray.empty true)
            else
              ctx.sendTrailers streamId script.trailers
          catch _ => pure ()

partial def h2OriginConnLoop (ctx : H2OriginConn) (config : H2OriginConfig)
    (streams : List H2OriginStream) : LeanIn.Task.EAsync IO.Error Unit := do
  match ← h2OriginReadFrame? ctx with
  | none => do
      ioAsync (do try LeanIn.Runtime.Io.close ctx.conn catch _ => pure ())
      ioAsync (ctx.shared.recordClose)
  | some frame => do
      ioAsync (ctx.recordFrame "client" frame)
      match frame.frameType with
      | .settings =>
          if !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
            ctx.sendFrame Http.H2.Codec.Settings.ackFrame
          h2OriginConnLoop ctx config streams
      | .ping =>
          if !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
            ctx.sendFrame {
              frameType := .ping, flags := Http.H2.Codec.Flags.ack,
              streamId := 0, payload := frame.payload }
          h2OriginConnLoop ctx config streams
      | .headers =>
          match Http.H2.Codec.applicationPayload? frame with
          | .error _ => h2OriginConnLoop ctx config streams
          | .ok block =>
              match decodeHeaderBlock block with
              | .error detail => do
                  ioAsync (ctx.shared.recordFailure
                    s!"h2 origin connection {ctx.connId}: {detail}")
                  h2OriginConnLoop ctx config streams
              | .ok fields =>
                  let path? := (fields.find? fun field => field.1 == ":path").map Prod.snd
                  match path? with
                  | none => h2OriginConnLoop ctx config streams
                  | some path => do
                      let method := ((fields.find? fun field => field.1 == ":method").map
                        Prod.snd).getD "GET"
                      ioAsync (ctx.shared.recordRequest {
                        connection := ctx.connId, method := method, path := path })
                      let script := chooseScript config.defaultScript config.scripts path
                      let firstBodyGate ← ioAsync Gate.new
                      let bodyEndGate ← ioAsync Gate.new
                      let stream : H2OriginStream := {
                        streamId := frame.streamId, path := path, script := script,
                        firstBodyGate := firstBodyGate, bodyEndGate := bodyEndGate }
                      let streams := stream ::
                        streams.filter fun entry => entry.streamId != frame.streamId
                      let _ ← LeanIn.Task.MonadAsync.spawn
                        (try h2OriginSendScript ctx frame.streamId stream
                         catch _ => pure ())
                      h2OriginConnLoop ctx config streams
      | .data =>
          let payload :=
            match Http.H2.Codec.applicationPayload? frame with
            | .ok bytes => bytes
            | .error _ => frame.payload
          let endStream := Http.H2.Codec.Flags.has frame.flags
            Http.H2.Codec.Flags.endStream
          match streams.find? fun entry => entry.streamId == frame.streamId with
          | none => h2OriginConnLoop ctx config streams
          | some stream => do
              ioAsync (ctx.shared.recordPiece {
                connection := ctx.connId, streamId := frame.streamId,
                path := stream.path, bytes := payload, endStream := endStream })
              ioAsync (releaseGate stream.firstBodyGate)
              match stream.script.bodyPieceGate with
              | some gate => ioAsync (releaseGate gate)
              | none => pure ()
              if endStream then ioAsync (releaseGate stream.bodyEndGate)
              h2OriginConnLoop ctx config streams
      | .rstStream => do
          ioAsync (ctx.shared.recordCancelled ctx.connId frame.streamId)
          match streams.find? fun entry => entry.streamId == frame.streamId with
          | none => pure ()
          | some stream => do
              ioAsync (releaseGate stream.firstBodyGate)
              ioAsync (releaseGate stream.bodyEndGate)
              match stream.script.rstGate with
              | some gate => ioAsync (releaseGate gate)
              | none => pure ()
          h2OriginConnLoop ctx config streams
      | _ => h2OriginConnLoop ctx config streams

partial def h2OriginConnectionMain (shared : OriginShared) (config : H2OriginConfig)
    (connId : Nat) (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
    let sendLock ← ioAsync (LeanIn.Task.Sync.Mutex.new)
    let ctx : H2OriginConn := {
      shared := shared, connId := connId, conn := conn, hooks := hooks, buf := buf,
      sendLock := sendLock }
    if !(← h2OriginReadPreface ctx) then do
      ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
      ioAsync (shared.recordClose)
    else
      match ← h2OriginReadFrame? ctx with
      | none => do
          ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
          ioAsync (shared.recordClose)
      | some settingsFrame => do
          ioAsync (ctx.recordFrame "client" settingsFrame)
          if settingsFrame.frameType != .settings
              || Http.H2.Codec.Flags.has settingsFrame.flags Http.H2.Codec.Flags.ack then
            ioAsync (shared.recordFailure
              s!"h2 origin connection {connId}: first client frame was not SETTINGS")
            ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
            ioAsync (shared.recordClose)
          else
            match Http.H2.Codec.Settings.frame
                (Http.H2.Server.advertisedSettings {}) with
            | .error error =>
                ioAsync (shared.recordFailure
                  s!"h2 origin connection {connId}: invalid server settings: {reprStr error}")
                ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                ioAsync (shared.recordClose)
            | .ok serverSettingsFrame => do
                ctx.sendFrame serverSettingsFrame
                ctx.sendFrame Http.H2.Codec.Settings.ackFrame
                h2OriginConnLoop ctx config []
  catch error => do
    ioAsync (shared.recordFailure
      s!"h2 origin connection {connId} failed: {error}")
    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
    ioAsync (shared.recordClose)

partial def h2OriginAcceptLoop (shared : OriginShared) (config : H2OriginConfig)
    (listener : LeanIn.Runtime.Listener) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ← try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn => do
      let _ ← ioAsync (shared.recordAccept)
      let connId ← ioAsync (shared.nextConnection)
      let _ ← LeanIn.Task.MonadAsync.spawn
        (h2OriginConnectionMain shared config connId conn hooks)
      h2OriginAcceptLoop shared config listener hooks

def h2OriginProgram (shared : OriginShared) (config : H2OriginConfig)
    (stopCell : LeanIn.Task.Join Unit) : LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  ioAsync (config.announce.publish address)
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let _ ← LeanIn.Task.MonadAsync.spawn
    (h2OriginAcceptLoop shared config listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  ioAsync (try LeanIn.Runtime.Listener.close listener catch _ => pure ())

def startH2OriginWith (defaultScript : OriginScript)
    (scripts : Array (String × OriginScript)) : IO H2OriginPeer := do
  let shared ← OriginShared.new
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let announce ← Announce.new
  let config : H2OriginConfig := {
    announce := announce, defaultScript := defaultScript, scripts := scripts }
  let thread ← IO.asTask
    (originThreadMain announce shared (h2OriginProgram shared config) stopCell)
    _root_.Task.Priority.dedicated
  match ← Announce.wait announce with
  | .ok address =>
      pure { port := portOfAddress address, shared := shared, stopCell := stopCell,
             thread := thread, stopped := ← Std.Mutex.new (false : Bool) }
  | .error error =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the h2 origin peer failed to start: {error}")

def H2OriginPeer.stop (peer : H2OriginPeer) : IO Unit :=
  stopOriginPeer peer.shared peer.stopCell peer.thread peer.stopped

def H2OriginPeer.snapshot (peer : H2OriginPeer) : IO OriginState :=
  peer.shared.snapshot

/-! ## Scripted HTTP/1.1 origin peer -/

structure H1OriginConfig where
  announce : Announce
  defaultScript : H1Script
  scripts : Array (String × H1Script) := #[]

structure H1OriginPeer where
  port : Nat
  shared : OriginShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

partial def findCRLFFrom (bytes : ByteArray) (start : Nat) : Option Nat :=
  if start + 2 > bytes.size then none
  else if bytes.get! start == 13 && bytes.get! (start + 1) == 10 then some start
  else findCRLFFrom bytes (start + 1)

def findCRLF (bytes : ByteArray) : Option Nat := findCRLFFrom bytes 0

partial def findHeaderEndFrom (bytes : ByteArray) (start : Nat) : Option Nat :=
  if start + 4 > bytes.size then none
  else if bytes.get! start == 13 && bytes.get! (start + 1) == 10
      && bytes.get! (start + 2) == 13 && bytes.get! (start + 3) == 10 then some start
  else findHeaderEndFrom bytes (start + 1)

def findHeaderEnd (bytes : ByteArray) : Option Nat := findHeaderEndFrom bytes 0

def trimCR (line : String) : String :=
  if line.endsWith "\r" then (line.dropEnd 1).toString else line

def trimSpace (text : String) : String :=
  let isSpace (c : Char) : Bool := c == ' ' || c == '\t'
  let rec dropLeft : List Char → List Char
    | c :: rest => if isSpace c then dropLeft rest else c :: rest
    | [] => []
  String.ofList ((dropLeft (dropLeft text.toList).reverse).reverse)

def parseHexNat (text : String) : Option Nat :=
  let digit? (c : Char) : Option Nat :=
    if '0' ≤ c && c ≤ '9' then some (c.toNat - '0'.toNat)
    else if 'a' ≤ c && c ≤ 'f' then some (c.toNat - 'a'.toNat + 10)
    else if 'A' ≤ c && c ≤ 'F' then some (c.toNat - 'A'.toNat + 10)
    else none
  let rec go (chars : List Char) (acc : Nat) : Option Nat :=
    match chars with
    | [] => some acc
    | c :: rest =>
        match digit? c with
        | some digit => go rest (acc * 16 + digit)
        | none => none
  if text.isEmpty then none else go text.toList 0

partial def h1ReadExactGo (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) (count : Nat) :
    LeanIn.Task.EAsync IO.Error (Option (ByteArray × ByteArray)) := do
  if buf.size >= count then
    pure (some (buf.extract 0 count, buf.extract count buf.size))
  else
    match ← LeanIn.Runtime.Conn.recv conn hooks 65536 with
    | none => pure none
    | some chunk => h1ReadExactGo conn hooks (buf ++ chunk) count

partial def h1ReadLine (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Option (String × ByteArray)) := do
  match findCRLF buf with
  | some index =>
      pure (some (bytesToText (buf.extract 0 index), buf.extract (index + 2) buf.size))
  | none =>
      match ← LeanIn.Runtime.Conn.recv conn hooks 65536 with
      | none => pure none
      | some chunk => h1ReadLine conn hooks (buf ++ chunk)

partial def h1ReadHead (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Option (ByteArray × ByteArray)) := do
  match findHeaderEnd buf with
  | some index =>
      pure (some (buf.extract 0 (index + 4), buf.extract (index + 4) buf.size))
  | none =>
      match ← LeanIn.Runtime.Conn.recv conn hooks 65536 with
      | none => pure none
      | some chunk => h1ReadHead conn hooks (buf ++ chunk)

partial def h1SkipTrailers (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) : LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
  match ← h1ReadLine conn hooks buf with
  | none => pure none
  | some (line, rest) =>
      if line == "" then pure (some rest) else h1SkipTrailers conn hooks rest

partial def h1ReadChunked (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) (pieces : Array ByteArray) :
    LeanIn.Task.EAsync IO.Error (Option (Array ByteArray × ByteArray)) := do
  match ← h1ReadLine conn hooks buf with
  | none => pure none
  | some (line, rest) =>
      let sizeText := trimSpace ((line.splitOn ";").headD line)
      match parseHexNat sizeText with
      | none => pure none
      | some 0 =>
          match ← h1SkipTrailers conn hooks rest with
          | none => pure none
          | some rest' => pure (some (pieces, rest'))
      | some count =>
          match ← h1ReadExactGo conn hooks rest count with
          | none => pure none
          | some (chunk, afterChunk) =>
              match ← h1ReadLine conn hooks afterChunk with
              | none => pure none
              | some (_, rest2) =>
                  let pieces := if chunk.isEmpty then pieces else pieces.push chunk
                  h1ReadChunked conn hooks rest2 pieces

def headerValue? (headers : Array (String × String)) (name : String) : Option String :=
  headers.findSome? fun entry =>
    if entry.1.toLower == name.toLower then some entry.2 else none

def hasChunked (value : String) : Bool :=
  (value.toLower.splitOn ",").any fun part => trimSpace part == "chunked"

def chunkFrameBytes (bytes : ByteArray) : ByteArray :=
  let hexDigit (n : Nat) : Char :=
    if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)
  let rec hexDigits (n : Nat) (acc : List Char) : List Char :=
    if n < 16 then hexDigit n :: acc
    else hexDigits (n / 16) (hexDigit (n % 16) :: acc)
  let digits := String.ofList (hexDigits bytes.size [])
  (digits ++ "\r\n").toUTF8 ++ bytes ++ "\r\n".toUTF8

def h1ResponseHeadBytes (script : H1Script) : ByteArray :=
  let statusLine := s!"HTTP/1.1 {script.status} OK\r\n"
  let headerLines := script.headers.foldl
    (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  let trailerLine :=
    if script.trailers.isEmpty then ""
    else
      let names := String.intercalate ", "
        (script.trailers.map fun (name, _) => name).toList
      s!"Trailer: {names}\r\n"
  (statusLine ++ headerLines ++ "Transfer-Encoding: chunked\r\n" ++ trailerLine
    ++ "\r\n").toUTF8

def h1TerminalBytes (trailers : Array (String × String)) : ByteArray :=
  let trailerLines := trailers.foldl
    (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  ("0\r\n" ++ trailerLines ++ "\r\n").toUTF8

def parseH1Head (headBytes : ByteArray) :
    Except String (String × String × Array (String × String)) := do
  let text ← match String.fromUTF8? headBytes with
    | some text => pure text
    | none => throw "the HTTP/1.1 request head is not UTF-8"
  let lines := (text.splitOn "\r\n").map trimCR
  let requestLine := lines.headD ""
  match requestLine.splitOn " " with
  | method :: target :: _ =>
      let headerLines := (lines.drop 1).filter fun line => !line.isEmpty
      let headers := headerLines.toArray.filterMap fun line =>
        match line.splitOn ":" with
        | name :: rest =>
            let value := trimSpace (String.intercalate ":" rest)
            some (name, value)
        | [] => none
      pure (method, target, headers)
  | _ => throw s!"the HTTP/1.1 request line is malformed: {reprStr requestLine}"

def splitTargetPath (target : String) : String :=
  match target.splitOn "?" with
  | path :: _ => if path.isEmpty then "/" else path
  | [] => "/"

partial def h1OriginConnMain (shared : OriginShared) (config : H1OriginConfig)
    (connId : Nat) (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    match ← h1ReadHead conn hooks ByteArray.empty with
    | none => do
        ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
        ioAsync (shared.recordClose)
    | some (headBytes, rest) => do
        match parseH1Head headBytes with
        | .error detail => do
            ioAsync (shared.recordFailure s!"h1 origin connection {connId}: {detail}")
            ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
            ioAsync (shared.recordClose)
        | .ok (method, target, headers) => do
            let path := splitTargetPath target
            ioAsync (shared.recordRequest {
              connection := connId, method := method, path := path })
            let chunked := match headerValue? headers "transfer-encoding" with
              | some value => hasChunked value
              | none => false
            let piecesOutcome : Option (Array ByteArray × ByteArray) ←
              if chunked then
                h1ReadChunked conn hooks rest #[]
              else
                match headerValue? headers "content-length" with
                | some value =>
                    match (trimSpace value).toNat? with
                    | some count =>
                        match ← h1ReadExactGo conn hooks rest count with
                        | none => pure none
                        | some (body, after) =>
                            pure (some (if body.isEmpty then #[] else #[body], after))
                    | none => pure (some (#[], rest))
                | none => pure (some (#[], rest))
            match piecesOutcome with
            | none => do
                ioAsync (shared.recordFailure
                  s!"h1 origin connection {connId}: the request body ended early")
                ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                ioAsync (shared.recordClose)
            | some (pieces, _) => do
                for piece in pieces do
                  ioAsync (shared.recordPiece {
                    connection := connId, streamId := 0, path := path,
                    bytes := piece, endStream := false })
                ioAsync (shared.recordPiece {
                  connection := connId, streamId := 0, path := path,
                  bytes := ByteArray.empty, endStream := true })
                let script := chooseScript config.defaultScript config.scripts path
                let sendBytes (bytes : ByteArray) : LeanIn.Task.EAsync IO.Error Bool := do
                  try
                    let _ ← LeanIn.Runtime.Conn.send conn hooks bytes
                    pure true
                  catch _ => pure false
                let headOpened ← sendBytes (h1ResponseHeadBytes script)
                if headOpened then
                  for token in script.tokens do
                    let _ ← sendBytes (chunkFrameBytes token)
                    pure ()
                  let _ ← sendBytes (h1TerminalBytes script.trailers)
                  pure ()
                ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                ioAsync (shared.recordClose)
  catch error => do
    ioAsync (shared.recordFailure s!"h1 origin connection {connId} failed: {error}")
    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
    ioAsync (shared.recordClose)

partial def h1OriginAcceptLoop (shared : OriginShared) (config : H1OriginConfig)
    (listener : LeanIn.Runtime.Listener) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ← try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn => do
      let _ ← ioAsync (shared.recordAccept)
      let connId ← ioAsync (shared.nextConnection)
      let _ ← LeanIn.Task.MonadAsync.spawn
        (h1OriginConnMain shared config connId conn hooks)
      h1OriginAcceptLoop shared config listener hooks

def h1OriginProgram (shared : OriginShared) (config : H1OriginConfig)
    (stopCell : LeanIn.Task.Join Unit) : LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  ioAsync (config.announce.publish address)
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let _ ← LeanIn.Task.MonadAsync.spawn
    (h1OriginAcceptLoop shared config listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  ioAsync (try LeanIn.Runtime.Listener.close listener catch _ => pure ())

def startH1OriginWith (defaultScript : H1Script)
    (scripts : Array (String × H1Script)) : IO H1OriginPeer := do
  let shared ← OriginShared.new
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let announce ← Announce.new
  let config : H1OriginConfig := {
    announce := announce, defaultScript := defaultScript, scripts := scripts }
  let thread ← IO.asTask
    (originThreadMain announce shared (h1OriginProgram shared config) stopCell)
    _root_.Task.Priority.dedicated
  match ← Announce.wait announce with
  | .ok address =>
      pure { port := portOfAddress address, shared := shared, stopCell := stopCell,
             thread := thread, stopped := ← Std.Mutex.new (false : Bool) }
  | .error error =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the h1 origin peer failed to start: {error}")

def H1OriginPeer.stop (peer : H1OriginPeer) : IO Unit :=
  stopOriginPeer peer.shared peer.stopCell peer.thread peer.stopped

def H1OriginPeer.snapshot (peer : H1OriginPeer) : IO OriginState :=
  peer.shared.snapshot

/-! ## Origin observation helpers -/

structure BodyObs where
  bytes : ByteArray
  endStream : Bool
deriving Repr, BEq

def piecesForPath (state : OriginState) (path : String) : Array OriginPiece :=
  state.pieces.filter fun piece => piece.path == path

def nonEmptyObs (pieces : Array OriginPiece) : Array BodyObs :=
  (pieces.filter fun piece => !piece.bytes.isEmpty).map fun piece =>
    { bytes := piece.bytes, endStream := piece.endStream }

def concatPieces (pieces : Array OriginPiece) : ByteArray :=
  pieces.foldl (fun acc piece => acc ++ piece.bytes) ByteArray.empty

def endStreamCount (pieces : Array OriginPiece) : Nat :=
  pieces.foldl (fun count piece => if piece.endStream then count + 1 else count) 0

def lastEndsStream (pieces : Array OriginPiece) : Bool :=
  match pieces.toList.getLast? with
  | some piece => piece.endStream
  | none => false

def checkBodyRelation (label : String) (expectedPieces : Array ByteArray)
    (pieces : Array OriginPiece) : IO Bool := do
  let expectedObs := expectedPieces.map fun bytes =>
    ({ bytes := bytes, endStream := false } : BodyObs)
  let expectedConcat := expectedPieces.foldl (fun acc bytes => acc ++ bytes) ByteArray.empty
  let mut ok := true
  ok := (← verifyEq s!"{label}: ordered non-empty body observations" expectedObs
    (nonEmptyObs pieces)) && ok
  ok := (← verifyBytes s!"{label}: concatenated body octets" expectedConcat
    (concatPieces pieces)) && ok
  ok := (← verifyTrueL s!"{label}: the final body observation ends the stream"
    (lastEndsStream pieces)) && ok
  ok := (← verifyEq s!"{label}: exactly one body observation ends the stream"
    1 (endStreamCount pieces)) && ok
  pure ok

def checkMidBodyRelation (label : String) (expectedPieces : Array ByteArray)
    (pieces : Array OriginPiece) : IO Bool := do
  let expectedObs := expectedPieces.map fun bytes =>
    ({ bytes := bytes, endStream := false } : BodyObs)
  let expectedConcat := expectedPieces.foldl (fun acc bytes => acc ++ bytes) ByteArray.empty
  let mut ok := true
  ok := (← verifyEq s!"{label}: ordered non-empty body observations" expectedObs
    (nonEmptyObs pieces)) && ok
  ok := (← verifyBytes s!"{label}: concatenated body octets" expectedConcat
    (concatPieces pieces)) && ok
  ok := (← verifyEq s!"{label}: no body observation ends the stream"
    0 (endStreamCount pieces)) && ok
  pure ok

/-! ## Handler forwarding over the live body source -/

structure HandlerConfig where
  executor : CheckExecutor
  controls : IO TransportLeanin.Controls
  originPort : Nat
  originHost : String := "127.0.0.1"
  protocol : Http.Protocol.Preference := .http2
  trailersFor : String → Array Http.Header := fun _ => #[]
  register : Std.Mutex (Array HandlerEntry)
  rethrowUpstreamFailure : Bool := false
  wrapSource : Option (UInt32 → String → Http.BodySource → IO Http.BodySource) := none
  clientExecutor? : Option CheckExecutor := none

def onClient {α : Type} (cfg : HandlerConfig) (action : LeanIn.Task.Async α) :
    LeanIn.Task.EAsync IO.Error α :=
  match cfg.clientExecutor? with
  | some executor => runOnClientExecutor executor action
  | none => LeanIn.Task.EAsync.ofAsync action

def cleanupUpstream (cfg : HandlerConfig) (handle? : Option StreamHandle)
    (standalone : Standalone) : LeanIn.Task.EAsync IO.Error Unit := do
  match handle? with
  | some handle =>
      let _ ← captureE (onClient cfg (StreamHandle.cancel handle))
      pure ()
  | none => pure ()
  let _ ← captureE (onClient cfg (Standalone.close standalone))
  pure ()

def streamingProducer (cfg : HandlerConfig) (streamId : UInt32) (path : String)
    (handle : StreamHandle) (standalone : Standalone)
    (expectedTrailers : Array Http.Header) :
    H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit :=
  fun sink => do
    let mut seenTrailers := false
    let mut done := false
    let mut failed := false
    let mut detail := ""
    while !done do
      let nextOutcome ← onClient cfg (StreamHandle.next? handle)
      match nextOutcome with
      | .error failure => do
          ioAsync (recordProducerFailure cfg.register streamId path failure)
          failed := true
          detail := describePolicyFailure failure
          done := true
      | .ok (some (.data bytes)) => do
          let status ← sink.write bytes
          match status with
          | .ok => pure ()
          | .closed => done := true
      | .ok (some (.trailers fields)) =>
          if fields == expectedTrailers then
            seenTrailers := true
          else
            failed := true
            detail := s!"the upstream trailers {reprStr fields} differ from the declared {reprStr expectedTrailers}"
            done := true
      | .ok (some .end) =>
          if expectedTrailers.isEmpty || seenTrailers then do
            let _ ← H2ResponseSink.«end» sink
            done := true
          else
            failed := true
            detail := "the upstream stream ended without its declared trailers"
            done := true
      | .ok (some (.head _)) =>
          failed := true
          detail := "the upstream stream delivered a second response head"
          done := true
      | .ok (some (.piece _)) =>
          failed := true
          detail := "the upstream streaming handle delivered a raw piece event"
          done := true
      | .ok (some (.message _)) =>
          failed := true
          detail := "the upstream streaming handle delivered a message event"
          done := true
      | .ok none =>
          failed := true
          detail := "the upstream stream completed without an end event"
          done := true
    if failed then
      ioAsync (recordProducerDetail cfg.register streamId path detail)
    let _ ← cleanupUpstream cfg (some handle) standalone
    if failed then do
      let status? ← try
          let status ← H2ResponseSink.status sink
          pure (some status)
        catch _ => pure none
      match status? with
      | some .closed => pure ()
      | _ => throw (.userError detail)
    else
      pure ()

def upstreamRequestOf (cfg : HandlerConfig) (request : H2Request)
    (source : Http.BodySource) : Request :=
  { method := request.head.method
    url := { scheme := "http", host := cfg.originHost,
             port := some cfg.originPort, path := request.head.path }
    headers := request.head.headers
    bodySource := some source }

def forwardThroughOrigin (cfg : HandlerConfig) (request : H2Request) :
    LeanIn.Task.EAsync IO.Error H2ResponsePlanResult := do
  let path := request.head.path
  let rawSource ← ioAsync (request.body.toBodySource)
  let source ← match cfg.wrapSource with
    | some wrap => ioAsync (wrap request.streamId request.head.path rawSource)
    | none => pure rawSource
  match standaloneConfig cfg.originHost cfg.originPort cfg.protocol with
  | .error detail => do
      ioAsync (markFinite cfg.register request.streamId path 502)
      pure (failureResult 502 detail)
  | .ok config => do
      let newOutcome ← onClient cfg
        (Standalone.new cfg.executor config cfg.controls)
      match newOutcome with
      | .error error => do
          ioAsync (recordClientError cfg.register request.streamId path error)
          ioAsync (markFinite cfg.register request.streamId path 502)
          pure (failureResult 502 (toString error))
      | .ok standalone => do
          let upstreamReq := upstreamRequestOf cfg request source
          let openOutcome ← onClient cfg
            (Standalone.openStream standalone upstreamReq .streaming)
          match openOutcome with
          | .error failure => do
              ioAsync (recordUpstreamFailure cfg.register request.streamId path failure)
              cleanupUpstream cfg none standalone
              ioAsync (markFinite cfg.register request.streamId path 502)
              pure (failureResult 502 (describePolicyFailure failure))
          | .ok handle => do
              let headOutcome ← onClient cfg
                (StreamHandle.next? handle)
              match headOutcome with
              | .ok (some (.head response)) => do
                  ioAsync (markStreaming cfg.register request.streamId path)
                  let trailers := cfg.trailersFor path
                  let head : Http.Server.StreamingResponseHead := {
                    version := Http.Version.http11
                    status := response.status
                    headers := response.headers }
                  pure (.streaming head {
                    trailers := trailers
                    produce := streamingProducer cfg request.streamId path handle
                      standalone trailers })
              | .ok (some event) => do
                  cleanupUpstream cfg (some handle) standalone
                  ioAsync (markFinite cfg.register request.streamId path 502)
                  let detail :=
                    match event with
                    | .data bytes => s!"the upstream stream delivered data({bytes.size}) before a head"
                    | .trailers fields => s!"the upstream stream delivered trailers({fields.size} fields) before a head"
                    | .end => "the upstream stream delivered an end event before a head"
                    | .head response => s!"the upstream stream delivered a head({response.status.code}) twice"
                    | .piece _ => "the upstream stream delivered a raw piece before a head"
                    | .message _ => "the upstream stream delivered a message before a head"
                  pure (failureResult 502 detail)
              | .ok none => do
                  cleanupUpstream cfg (some handle) standalone
                  ioAsync (markFinite cfg.register request.streamId path 502)
                  pure (failureResult 502 "the upstream stream completed without a head")
              | .error failure => do
                  ioAsync (recordUpstreamFailure cfg.register request.streamId path failure)
                  cleanupUpstream cfg (some handle) standalone
                  if cfg.rethrowUpstreamFailure then
                    throw (.userError (describePolicyFailure failure))
                  else do
                    ioAsync (markFinite cfg.register request.streamId path 502)
                    pure (failureResult 502 (describePolicyFailure failure))

def forwardingHandler (cfg : HandlerConfig) : H2ResponsePlanHandler Unit :=
  fun () request => do
    ioAsync (markStarted cfg.register request.streamId request.head.path)
    forwardThroughOrigin cfg request

def gatedForwardingHandler (cfg : HandlerConfig) (latch : Latch)
    (gateEntered : Signal UInt32) : H2ResponsePlanHandler Unit :=
  fun () request => do
    ioAsync (markStarted cfg.register request.streamId request.head.path)
    Signal.send gateEntered request.streamId
    Latch.await latch
    forwardThroughOrigin cfg request

/-! ## Route harnesses -/

def withSinkRouteOn {α : Type} (executor : CheckExecutor) (connections : Nat)
    (handler : H2ResponsePlanHandler Unit)
    (failures : Std.Mutex (Array FailureObservation))
    (options : H2Options := {}) (ownerLaneHandler : Bool := true)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink executor () 1
          (LeanIn.Runtime.loopback 0) handler (H2Peer.recordFailure failures) options
          (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
          (ownerLaneHandler := ownerLaneHandler)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure (.error error)
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error error => do
          try executor.stop catch _ => pure ()
          let _ ← IO.wait server
          LeanIn.Runtime.Io.stop
          pure (.error error)
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          match served with
          | .ok () => pure (.ok value)
          | .error error => pure (.error error)

def withInlineSinkRouteOn {α : Type} (executor : CheckExecutor) (connections : Nat)
    (handler : H2ResponsePlanHandler Unit)
    (failures : Std.Mutex (Array FailureObservation))
    (options : H2InlineOptions := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineSink executor () 1
          (LeanIn.Runtime.loopback 0) handler (H2Peer.recordFailure failures) options
          (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure (.error error)
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error error => do
          try executor.stop catch _ => pure ()
          let _ ← IO.wait server
          LeanIn.Runtime.Io.stop
          pure (.error error)
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          match served with
          | .ok () => pure (.ok value)
          | .error error => pure (.error error)

/-! ## Loopback client helpers -/

def clientSettings : Array Http.H2.Codec.Settings.Setting :=
  #[{ id := .enablePush, value := 0 },
    { id := .initialWindowSize, value := 1024 }]

def peerHandshake (client : PeerClient) : LeanIn.Task.EAsync IO.Error (Frame × Frame) := do
  client.sendHandshake clientSettings
  let first ← client.nextFrame
  let second ← client.nextFrame
  client.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  pure (first, second)

def verifyHandshake (options : H2Options) (first second : Frame) : IO Bool := do
  let mut ok := true
  let settingsOk :=
    first.frameType == .settings && first.streamId == 0
      && !(Http.H2.Codec.Flags.has first.flags Http.H2.Codec.Flags.ack)
      && (match Http.H2.Codec.Settings.decode first with
          | .ok settings => settings == advertisedSettingsOf options
          | .error _ => false)
  ok := (← verifyTrue "the server SETTINGS frame carries exactly the advertised settings"
    s!"observed {describeFrame first}" settingsOk) && ok
  ok := (← verifyTrue "the server acknowledges the client SETTINGS"
    s!"observed {describeFrame second}"
    (second == Http.H2.Codec.Settings.ackFrame)) && ok
  pure ok

def updateBuilds (targets : Array UInt32) (builds : Array (UInt32 × ResponseBuild))
    (frame : Frame) : Except String (Array (UInt32 × ResponseBuild)) := do
  if targets.contains frame.streamId then
    updateBuild builds frame.streamId frame
  else pure builds

def buildFor (builds : Array (UInt32 × ResponseBuild)) (streamId : UInt32) : ResponseBuild :=
  match builds.findSome? fun entry =>
      if entry.1 == streamId then some entry.2 else none with
  | some build => build
  | none => {}

def initialBuilds (targets : Array UInt32) : Array (UInt32 × ResponseBuild) :=
  targets.map fun streamId => (streamId, ({} : ResponseBuild))

partial def pumpFrames {α : Type} (client : PeerClient) (state : α)
    (onFrame : α → Frame → LeanIn.Task.EAsync IO.Error (α × Bool)) :
    LeanIn.Task.EAsync IO.Error α := do
  match ← client.nextFrame? with
  | none => throw (.userError "the peer closed before the expected frame")
  | some frame => do
      let (next, stop) ← onFrame state frame
      if stop then pure next else pumpFrames client next onFrame

def pumpBuilds (client : PeerClient) (targets : Array UInt32)
    (builds : Array (UInt32 × ResponseBuild))
    (stop : Array (UInt32 × ResponseBuild) → Bool) :
    LeanIn.Task.EAsync IO.Error (Array (UInt32 × ResponseBuild)) :=
  pumpFrames client builds fun state frame => do
    match updateBuilds targets state frame with
    | .error detail => throw (.userError detail)
    | .ok next => pure (next, stop next)

partial def readUntilPingAck (client : PeerClient) (payload : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let frame ← client.nextFrame
  if frame.frameType == .ping
      && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack
      && frame.payload == payload then
    pure ()
  else
    readUntilPingAck client payload

def pingPayload : ByteArray := ByteArray.mk #[0x70, 0x69, 0x6e, 0x67, 0x30, 0x30, 0x30, 0x31]

def pingFrame : Frame := {
  frameType := .ping, flags := Http.H2.Codec.Flags.none, streamId := 0,
  payload := pingPayload }

def responseFramesFor (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  (streamFrames frames streamId).filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation
      || frame.frameType == .data

def dataPayloadsFor (frames : Array Frame) (streamId : UInt32) : Array ByteArray :=
  (streamFrames frames streamId).filterMap fun frame =>
    if frame.frameType == .data then some frame.payload else none

def rstErrorCode (frame : Frame) : Nat :=
  if frame.payload.size != 4 then 999
  else
    ((frame.payload.get! 0).toNat <<< 24)
      ||| ((frame.payload.get! 1).toNat <<< 16)
      ||| ((frame.payload.get! 2).toNat <<< 8)
      ||| (frame.payload.get! 3).toNat

def runRouteClient {α : Type} (executor : CheckExecutor)
    (handler : H2ResponsePlanHandler Unit)
    (failures : Std.Mutex (Array FailureObservation))
    (options : H2Options) (ownerLaneHandler : Bool) (connections : Nat)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (label : String) : IO (Except IO.Error α) := do
  let outcome ← withSinkRouteOn executor connections handler failures options
    ownerLaneHandler client
  match outcome with
  | .error error => do
      fail label s!"the route or client failed: {describeErrorText error}"
      pure (.error error)
  | .ok value => pure (.ok value)

/-! ## H2RD1 — incremental H2 request body forwarding -/

def runH2RD1 : IO Bool := do
  let pieceA : ByteArray := "alpha-".toUTF8
  let pieceB : ByteArray := "bravo".toUTF8
  let uploadScript : OriginScript := {
    status := 200
    headers := #[("x-origin", "h2rd1")]
    trailers := #[("x-trail", "done")]
    tokens := #[{ bytes := "origin-reply".toUTF8 }]
    headAfterFirstBody := true
    endAfterRequestBody := true }
  let bodylessScript : OriginScript := {
    status := 200
    headers := #[("x-origin", "bodyless")]
    tokens := #[{ bytes := "bodyless-ok".toUTF8 }]
    endAfterRequestBody := true }
  let defaultScript : OriginScript := {
    status := 200
    headers := #[("x-origin", "default")]
    tokens := #[{ bytes := "never".toUTF8 }] }
  let origin ← startH2OriginWith uploadScript
    #[("/bodyless", bodylessScript), ("/default", defaultScript)]
  let mut ok := true
  -- Main opted-in route (ownerLaneHandler := true).
  let register ← Std.Mutex.new (#[] : Array HandlerEntry)
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControls executor
  let uploadTrailers ← makeHeaders #[("x-trail", "done")]
  let cfg : HandlerConfig := {
    executor := executor, controls := controls, originPort := origin.port,
    register := register,
    trailersFor := fun path => if path == "/upload" then uploadTrailers else #[] }
  let handler := forwardingHandler cfg
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
    let mut ok := true
    let peer ← PeerClient.connect port
    let (first, second) ← peerHandshake peer
    ok := (← ioAsync (verifyHandshake {} first second)) && ok
    peer.sendFrames #[headersFrame 1 (requestFields "POST" "http" "h2.test" "/upload")
      false]
    peer.sendFrames #[dataFrame 1 pieceA false]
    let builds1 ← pumpBuilds peer #[1] (initialBuilds #[1])
      fun builds => (buildFor builds 1).status.isSome
    let headBuild := buildFor builds1 1
    let headWire := wireOfBuild headBuild
    ok := (← ioAsync (verifyStatus "H2RD1: response head status before downstream END_STREAM"
      200 headWire)) && ok
    ok := (← ioAsync (verifyFields "H2RD1: response head fields before downstream END_STREAM"
      uploadScript.headers headWire)) && ok
    let originAtHead ← ioAsync origin.snapshot
    ok := (← ioAsync (checkMidBodyRelation "H2RD1: origin received piece A before downstream END_STREAM"
      #[pieceA] (piecesForPath originAtHead "/upload"))) && ok
    let entryAtHead ← ioAsync (entryFor? register 1)
    let notFinite := match entryAtHead with
      | some entry => entry.started && entry.streaming && entry.finiteStatus?.isNone
      | none => false
    ok := (← ioAsync (verifyTrueL
      "H2RD1: the handler is streaming and did not return a finite refusal" notFinite)) && ok
    peer.sendFrames #[dataFrame 1 pieceB true]
    let buildsFinal ← pumpFrames peer builds1 fun state frame => do
        match updateBuilds #[1] state frame with
        | .error detail => throw (.userError detail)
        | .ok next => pure (next, (buildFor next 1).complete)
    let finalWire := wireOfBuild (buildFor buildsFinal 1)
    ok := (← ioAsync (verifyStatus "H2RD1: final response status" 200 finalWire)) && ok
    ok := (← ioAsync (verifyFields "H2RD1: final response fields" uploadScript.headers
      finalWire)) && ok
    ok := (← ioAsync (verifyBody "H2RD1: final response body" "origin-reply".toUTF8
      finalWire)) && ok
    ok := (← ioAsync (verifyTrailers "H2RD1: final response trailers" uploadScript.trailers
      finalWire)) && ok
    let originFinal ← ioAsync origin.snapshot
    ok := (← ioAsync (checkBodyRelation "H2RD1: origin received both pieces in order with end"
      #[pieceA, pieceB] (piecesForPath originFinal "/upload"))) && ok
    let reqUploadOk := originFinal.requests.any fun request =>
      request.path == "/upload" && request.method == "POST"
    ok := (← ioAsync (verifyTrueL "H2RD1: origin observed the POST /upload request"
      reqUploadOk)) && ok
    -- Bodyless GET control on the same live connection and server.
    peer.sendFrames #[headersFrame 3 (requestFields "GET" "http" "h2.test" "/bodyless") true]
    let buildsBodyless ← pumpBuilds peer #[3] (initialBuilds #[3])
      fun builds => (buildFor builds 3).complete
    let bodylessWire := wireOfBuild (buildFor buildsBodyless 3)
    ok := (← ioAsync (verifyStatus "H2RD1 control: bodyless GET status" 200 bodylessWire)) && ok
    ok := (← ioAsync (verifyFields "H2RD1 control: bodyless GET fields"
      bodylessScript.headers bodylessWire)) && ok
    ok := (← ioAsync (verifyBody "H2RD1 control: bodyless GET body"
      "bodyless-ok".toUTF8 bodylessWire)) && ok
    let originBodyless ← ioAsync origin.snapshot
    let bodylessPieces := piecesForPath originBodyless "/bodyless"
    let bodylessEmpty :=
      (nonEmptyObs bodylessPieces).isEmpty && endStreamCount bodylessPieces == 1
        && lastEndsStream bodylessPieces
    ok := (← ioAsync (verifyTrueL
      "H2RD1 control: bodyless GET reaches the origin with an empty body and end"
      bodylessEmpty)) && ok
    peer.close
    pure ok
  let mainOutcome ← runRouteClient executor handler failures {} true 1 client
    "H2RD1: the opted-in route serves the loopback peer"
  ok := (match mainOutcome with
    | .ok true => true
    | _ => false) && ok
  -- Default ownerLaneHandler := false bodyful refusal control.
  let defaultRegister ← Std.Mutex.new (#[] : Array HandlerEntry)
  let defaultFailures ← Std.Mutex.new (#[] : Array FailureObservation)
  let defaultExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let defaultControls ← freshControls defaultExecutor
  let defaultCfg : HandlerConfig := {
    executor := defaultExecutor, controls := defaultControls,
    originPort := origin.port, register := defaultRegister }
  let defaultHandler := forwardingHandler defaultCfg
  let defaultClient (port : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
    let mut ok := true
    let peer ← PeerClient.connect port
    let (first, second) ← peerHandshake peer
    ok := (← ioAsync (verifyHandshake {} first second)) && ok
    peer.sendFrames #[headersFrame 1 (requestFields "POST" "http" "h2.test" "/default")
      false]
    peer.sendFrames #[dataFrame 1 "refused".toUTF8 true]
    let responses ← readResponses peer #[1]
    let response := responses[0]!
    ok := (← ioAsync (verifyStatus "H2RD1 default control: finite 502 refusal" 502
      response)) && ok
    let originState ← ioAsync origin.snapshot
    let noDefaultRequest := originState.requests.all fun request =>
      request.path != "/default"
    ok := (← ioAsync (verifyTrueL
      "H2RD1 default control: no upstream request reached the origin"
      noDefaultRequest)) && ok
    let defaultEntry ← ioAsync (entryFor? defaultRegister 1)
    let unbound := match defaultEntry with
      | some entry =>
          entry.finiteStatus? == some 502
            && entry.clientError? == some TransportLeanin.Client.Error.unboundContext
      | none => false
    ok := (← ioAsync (verifyTrueL
      "H2RD1 default control: the ownerless bodyful handler observed unboundContext"
      unbound)) && ok
    peer.close
    pure ok
  let defaultOutcome ← runRouteClient defaultExecutor defaultHandler defaultFailures {}
    false 1 defaultClient "H2RD1 default control: the default route serves the loopback peer"
  ok := (match defaultOutcome with
    | .ok true => true
    | _ => false) && ok
  origin.stop
  pure ok

/-! ## H2RD2 — bidirectional head pass-through and concurrent body pumping -/

def runH2RD2 : IO Bool := do
  let piece1 : ByteArray := "req-one-".toUTF8
  let piece2 : ByteArray := "req-two".toUTF8
  let token1 : ByteArray := "token-one".toUTF8
  let token2 : ByteArray := "token-two".toUTF8
  let token1Gate ← Gate.new
  let token2Gate ← Gate.new
  let duplexScript : OriginScript := {
    status := 200
    headers := #[("x-origin", "h2rd2"), ("x-token", "two")]
    trailers := #[("x-trail", "duplex")]
    tokens := #[
      { bytes := token1, gate := some token1Gate },
      { bytes := token2, gate := some token2Gate }]
    headAfterFirstBody := true
    endAfterRequestBody := true }
  let h1Default : H1Script := {
    status := 200
    headers := #[("x-origin", "h1")]
    trailers := #[("x-trail", "h1")]
    tokens := #[ "h1-reply".toUTF8 ] }
  let h1Bodyless : H1Script := {
    status := 200
    headers := #[("x-origin", "h1-bodyless")]
    tokens := #[ "h1-none".toUTF8 ] }
  let h2origin ← startH2OriginWith duplexScript #[]
  let mut ok := true
  -- H2 origin row.
  let register ← Std.Mutex.new (#[] : Array HandlerEntry)
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControls executor
  let duplexTrailers ← makeHeaders #[("x-trail", "duplex")]
  let cfg : HandlerConfig := {
    executor := executor, controls := controls, originPort := h2origin.port,
    register := register,
    trailersFor := fun path => if path == "/duplex" then duplexTrailers else #[] }
  let handler := forwardingHandler cfg
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
    let mut ok := true
    let peer ← PeerClient.connect port
    let (first, second) ← peerHandshake peer
    ok := (← ioAsync (verifyHandshake {} first second)) && ok
    peer.sendFrames #[headersFrame 1 (requestFields "POST" "http" "h2.test" "/duplex")
      false]
    peer.sendFrames #[dataFrame 1 piece1 false]
    let buildsHead ← pumpFrames peer (initialBuilds #[1]) fun state frame => do
        match updateBuilds #[1] state frame with
        | .error detail => throw (.userError detail)
        | .ok next => pure (next, (buildFor next 1).status.isSome)
    let headWire := wireOfBuild (buildFor buildsHead 1)
    ok := (← ioAsync (verifyStatus "H2RD2: response head status while request open" 200
      headWire)) && ok
    ok := (← ioAsync (verifyFields "H2RD2: response head fields while request open"
      duplexScript.headers headWire)) && ok
    let originAtHead ← ioAsync h2origin.snapshot
    ok := (← ioAsync (checkMidBodyRelation
      "H2RD2: origin observed piece 1 before downstream END_STREAM"
      #[piece1] (piecesForPath originAtHead "/duplex"))) && ok
    ioAsync (Gate.release token1Gate)
    let buildsToken1 ← pumpFrames peer buildsHead fun state frame => do
        match updateBuilds #[1] state frame with
        | .error detail => throw (.userError detail)
        | .ok next =>
            let build := buildFor next 1
            pure (next, build.body.size >= token1.size)
    let atToken1 := buildFor buildsToken1 1
    ok := (← ioAsync (verifyBytes
      "H2RD2: first response token reaches downstream while request open"
      token1 atToken1.body)) && ok
    let originAtToken1 ← ioAsync h2origin.snapshot
    ok := (← ioAsync (checkMidBodyRelation
      "H2RD2: origin still holds only piece 1 with no end while token 1 observed"
      #[piece1] (piecesForPath originAtToken1 "/duplex"))) && ok
    peer.sendFrames #[dataFrame 1 piece2 true]
    ioAsync (Gate.release token2Gate)
    let buildsFinal ← pumpFrames peer buildsToken1 fun state frame => do
        match updateBuilds #[1] state frame with
        | .error detail => throw (.userError detail)
        | .ok next => pure (next, (buildFor next 1).complete)
    let finalWire := wireOfBuild (buildFor buildsFinal 1)
    ok := (← ioAsync (verifyStatus "H2RD2: final response status" 200 finalWire)) && ok
    ok := (← ioAsync (verifyFields "H2RD2: final response fields" duplexScript.headers
      finalWire)) && ok
    ok := (← ioAsync (verifyBody "H2RD2: final response body" (token1 ++ token2)
      finalWire)) && ok
    ok := (← ioAsync (verifyTrailers "H2RD2: final response trailers"
      duplexScript.trailers finalWire)) && ok
    let allFrames ← ioAsync peer.log.get
    let stream1Frames := responseFramesFor allFrames 1
    let kinds := stream1Frames.map fun frame => frameKindName frame
    ok := (← ioAsync (verifyEq
      "H2RD2: ordered response frame sequence is head, token 1, token 2, trailers"
      (#["HEADERS", "DATA", "DATA", "HEADERS"] : Array String) kinds)) && ok
    let payloads := stream1Frames.filterMap fun frame =>
      if frame.frameType == .data then some frame.payload else none
    ok := (← ioAsync (verifyEq "H2RD2: DATA payload order is exactly token 1 then token 2"
      #[token1, token2] payloads)) && ok
    let originFinal ← ioAsync h2origin.snapshot
    ok := (← ioAsync (checkBodyRelation
      "H2RD2: origin received both request pieces in order with end"
      #[piece1, piece2] (piecesForPath originFinal "/duplex"))) && ok
    peer.close
    pure ok
  let mainOutcome ← runRouteClient executor handler failures {} true 1 client
    "H2RD2: the opted-in H2 route serves the loopback peer"
  ok := (match mainOutcome with | .ok true => true | _ => false) && ok
  h2origin.stop
  -- H1 write-first control route row.
  let h1origin ← startH1OriginWith h1Default
    #[("/h1-bodyless", h1Bodyless), ("/h1", h1Default)]
  let h1Register ← Std.Mutex.new (#[] : Array HandlerEntry)
  let h1Failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let h1Executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let h1ClientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let h1Carriers ← LeanIn.Runtime.startCarriers h1ClientExecutor 1
  let h1Controls ← freshControls h1ClientExecutor
  let h1Trailers ← makeHeaders #[("x-trail", "h1")]
  let h1Cfg : HandlerConfig := {
    executor := h1ClientExecutor, controls := h1Controls, originPort := h1origin.port,
    protocol := .http1, register := h1Register,
    trailersFor := fun path => if path == "/h1" then h1Trailers else #[],
    clientExecutor? := some h1ClientExecutor }
  let h1Handler := forwardingHandler h1Cfg
  let h1Body : ByteArray := "h1-request-body".toUTF8
  let h1Client (port : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
    let mut ok := true
    let peer ← PeerClient.connect port
    let (first, second) ← peerHandshake peer
    ok := (← ioAsync (verifyHandshake {} first second)) && ok
    peer.sendFrames #[headersFrame 1 (requestFields "POST" "http" "h2.test" "/h1")
      false, dataFrame 1 h1Body true]
    let responses ← readResponses peer #[1]
    let response := responses[0]!
    ok := (← ioAsync (verifyStatus "H2RD2 H1 control: response status" 200 response)) && ok
    ok := (← ioAsync (verifyFields "H2RD2 H1 control: response fields"
      (h1Default.headers ++ #[("trailer", "x-trail")]) response)) && ok
    ok := (← ioAsync (verifyBody "H2RD2 H1 control: response body"
      "h1-reply".toUTF8 response)) && ok
    ok := (← ioAsync (verifyTrailers "H2RD2 H1 control: response trailers"
      h1Default.trailers response)) && ok
    let originState ← ioAsync h1origin.snapshot
    ok := (← ioAsync (checkBodyRelation
      "H2RD2 H1 control: the H1 origin received the exact chunked request body"
      #[h1Body] (piecesForPath originState "/h1"))) && ok
    peer.sendFrames #[headersFrame 3 (requestFields "GET" "http" "h2.test"
      "/h1-bodyless") true]
    let responses2 ← readResponses peer #[3]
    let bodyless := responses2[0]!
    ok := (← ioAsync (verifyStatus "H2RD2 H1 control: bodyless GET status" 200
      bodyless)) && ok
    ok := (← ioAsync (verifyFields "H2RD2 H1 control: bodyless GET fields"
      h1Bodyless.headers bodyless)) && ok
    ok := (← ioAsync (verifyBody "H2RD2 H1 control: bodyless GET body"
      "h1-none".toUTF8 bodyless)) && ok
    let originAfter ← ioAsync h1origin.snapshot
    let bodylessPieces := piecesForPath originAfter "/h1-bodyless"
    let emptyBody :=
      (nonEmptyObs bodylessPieces).isEmpty && endStreamCount bodylessPieces == 1
        && lastEndsStream bodylessPieces
    ok := (← ioAsync (verifyTrueL
      "H2RD2 H1 control: bodyless GET reaches the H1 origin with an empty body"
      emptyBody)) && ok
    peer.close
    pure ok
  let h1Outcome ← runRouteClient h1Executor h1Handler h1Failures {} true 1 h1Client
    "H2RD2 H1 control: the H1-upstream route serves the loopback peer"
  ok := (match h1Outcome with | .ok true => true | _ => false) && ok
  LeanIn.Runtime.Carriers.stop h1Carriers
  LeanIn.Runtime.Carriers.join h1Carriers
  h1origin.stop
  pure ok

/-! ## H2RD3 — live request-body flow control and bounded backpressure -/

structure CreditChunk where
  bytes : ByteArray
  last : Bool

structure CreditState where
  builds : Array (UInt32 × ResponseBuild)
  credit : Nat
  nextChunk : Nat
  chunks : Array CreditChunk

partial def sendCreditChunks (client : PeerClient) (state : CreditState) :
    LeanIn.Task.EAsync IO.Error CreditState := do
  if h : state.nextChunk < state.chunks.size then
    let chunk := state.chunks[state.nextChunk]
    if state.credit >= chunk.bytes.size then do
      client.sendFrames #[dataFrame 1 chunk.bytes chunk.last]
      sendCreditChunks client {
        state with
          credit := state.credit - chunk.bytes.size
          nextChunk := state.nextChunk + 1 }
    else pure state
  else pure state

def creditTotalUpdates (frames : Array Frame) (streamId : UInt32) : Nat :=
  totalWindowUpdateIncrement frames streamId

def runH2RD3Case (label : String) (initialWindow : Nat) (preReleased : Bool) :
    IO Bool := do
  let body : ByteArray := "0123456789ab".toUTF8
  let firstChunk : ByteArray := "0123".toUTF8
  let secondChunk : ByteArray := "4567".toUTF8
  let thirdChunk : ByteArray := "89ab".toUTF8
  let script : OriginScript := {
    status := 200
    headers := #[("x-origin", "credit")]
    tokens := #[{ bytes := "credit-ok".toUTF8 }]
    endAfterRequestBody := true }
  let origin ← startH2OriginWith script #[]
  let register ← Std.Mutex.new (#[] : Array HandlerEntry)
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControls executor
  let gate ← Latch.new executor
  let gateEntered ← Signal.new UInt32
  if preReleased then Latch.release gate
  let options : H2Options := {
    serverSettings := { initialWindowSize := initialWindow } }
  let cfg : HandlerConfig := {
    executor := executor, controls := controls, originPort := origin.port,
    register := register }
  let handler := gatedForwardingHandler cfg gate gateEntered
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
    let mut ok := true
    let peer ← PeerClient.connect port
    let (first, second) ← peerHandshake peer
    ok := (← ioAsync (verifyHandshake options first second)) && ok
    peer.sendFrames #[headersFrame 1 (requestFields "POST" "http" "h2.test" "/credit")
      false]
    peer.sendFrames #[dataFrame 1 firstChunk false]
    if !preReleased then do
      let entered ← Signal.await gateEntered
      ok := (← ioAsync (verifyEq s!"{label}: the gated handler started for stream 1"
        1 entered)) && ok
      peer.sendFrames #[pingFrame]
      readUntilPingAck peer pingPayload
      let framesWhileGated ← ioAsync peer.log.get
      let stream1Updates := windowUpdatesFor framesWhileGated 1
      ok := (← ioAsync (verifyEq s!"{label}: no stream-1 WINDOW_UPDATE while the handler is gated"
        0 stream1Updates.size)) && ok
      let originWhileGated ← ioAsync origin.snapshot
      let noUpstream := originWhileGated.requests.isEmpty
      ok := (← ioAsync (verifyTrueL
        s!"{label}: no upstream request exists while the handler is gated" noUpstream)) && ok
      let entry ← ioAsync (entryFor? register 1)
      let gatedState := match entry with
        | some _ => true
        | none => false
      ok := (← ioAsync (verifyTrueL
        s!"{label}: the handler is started but has not opened an upstream stream" gatedState)) && ok
      ioAsync (Latch.release gate)
      pure ()
    let state0 : CreditState := {
      builds := initialBuilds #[1], credit := 0, nextChunk := 0,
      chunks := #[⟨secondChunk, false⟩, ⟨thirdChunk, true⟩] }
    let stateFinal ← pumpFrames peer state0 fun state frame => do
        match frame.frameType with
        | .windowUpdate =>
            if frame.streamId == 1 then do
              let increment := windowUpdateIncrement frame
              let credited := { state with credit := state.credit + increment }
              let next ← sendCreditChunks peer credited
              let complete := (buildFor next.builds 1).complete
              pure (next, complete)
            else
              pure (state, (buildFor state.builds 1).complete)
        | _ =>
            match updateBuilds #[1] state.builds frame with
            | .error detail => throw (.userError detail)
            | .ok next =>
                pure ({ state with builds := next },
                  (buildFor next 1).complete)
    let finalWire := wireOfBuild (buildFor stateFinal.builds 1)
    ok := (← ioAsync (verifyStatus s!"{label}: response status" 200 finalWire)) && ok
    ok := (← ioAsync (verifyFields s!"{label}: response fields" script.headers
      finalWire)) && ok
    ok := (← ioAsync (verifyBody s!"{label}: response body" "credit-ok".toUTF8
      finalWire)) && ok
    let allFrames ← ioAsync peer.log.get
    let updates := creditTotalUpdates allFrames 1
    ok := (← ioAsync (verifyTrueL
      s!"{label}: granted credit includes the consumed body octets"
      (initialWindow + updates >= body.size))) && ok
    ok := (← ioAsync (verifyEq
      s!"{label}: stream WINDOW_UPDATE increments return the consumed body octets"
      body.size updates)) && ok
    let originState ← ioAsync origin.snapshot
    ok := (← ioAsync (checkBodyRelation
      s!"{label}: origin received the full body in order with end"
      #[firstChunk, secondChunk, thirdChunk]
      (piecesForPath originState "/credit"))) && ok
    peer.close
    pure ok
  let outcome ← runRouteClient executor handler failures options true 1 client
    s!"{label}: the credit route serves the loopback peer"
  origin.stop
  match outcome with
  | .ok value => pure value
  | .error _ => pure false

def runH2RD3 : IO Bool := do
  let mainOk ← runH2RD3Case "H2RD3" 4 false
  let controlOk ← runH2RD3Case "H2RD3 control (pre-released gate)" 4 true
  pure (mainOk && controlOk)

/-! ## H2RD4 — cancellation, reset and GOAWAY scoping -/

def resetDetailText : String := "the HTTP/2 stream was reset by the peer"

def armAResetClient (port : Nat) (origin : H2OriginPeer)
    (register : Std.Mutex (Array HandlerEntry))
    (originPieceGate secondPullGate sourceErrorGate originResetGate : Gate) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let mut ok := true
  let piece1 : ByteArray := "part".toUTF8
  let siblingBody : ByteArray := "sib".toUTF8
  let peer ← PeerClient.connect port
  let (first, second) ← peerHandshake peer
  ok := (← ioAsync (verifyHandshake {} first second)) && ok
  peer.sendFrames #[headersFrame 1 (requestFields "POST" "http" "h2.test" "/reset")
    false]
  peer.sendFrames #[dataFrame 1 piece1 false]
  peer.sendFrames #[headersFrame 3 (requestFields "POST" "http" "h2.test" "/sibling")
    false]
  peer.sendFrames #[dataFrame 3 siblingBody true]
  let buildsHead ← pumpFrames peer (initialBuilds #[1, 3]) fun state frame => do
      match updateBuilds #[1, 3] state frame with
      | .error detail => throw (.userError detail)
      | .ok next => pure (next, (buildFor next 1).status.isSome)
  let headWire := wireOfBuild (buildFor buildsHead 1)
  ok := (← ioAsync (verifyStatus "H2RD4 arm A: stream 1 response head committed" 200
    headWire)) && ok
  let entryHead ← ioAsync (entryFor? register 1)
  let streamingHead := match entryHead with
    | some entry => entry.started && entry.streaming
    | none => false
  ok := (← ioAsync (verifyTrueL
    "H2RD4 arm A: the bodyful stream 1 handler is streaming before reset" streamingHead)) && ok
  Gate.wait originPieceGate
  Gate.wait secondPullGate
  let indexBeforeReset ← peer.logSize
  peer.sendFrames #[rstStreamFrame 1 8]
  peer.sendFrames #[pingFrame]
  let pingState ← pumpFrames peer buildsHead fun state frame => do
      let isAck := frame.frameType == .ping
        && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack
        && frame.payload == pingPayload
      match updateBuilds #[1, 3] state frame with
      | .error detail => throw (.userError detail)
      | .ok next => pure (next, isAck)
  Gate.wait sourceErrorGate
  Gate.wait originResetGate
  let framesAfterReset ← peer.framesSentSince indexBeforeReset
  let stream1After := framesAfterReset.filter fun frame => frame.streamId == 1
  ok := (← ioAsync (verifyEq
    "H2RD4 arm A: no stream 1 response frame follows the downstream reset" 0
    stream1After.size)) && ok
  let buildsSibling ← pumpBuilds peer #[1, 3] pingState
    fun builds => (buildFor builds 3).complete
  let siblingWire := wireOfBuild (buildFor buildsSibling 3)
  ok := (← ioAsync (verifyStatus "H2RD4 arm A: sibling stream 3 status" 200
    siblingWire)) && ok
  ok := (← ioAsync (verifyFields "H2RD4 arm A: sibling stream 3 fields"
    #[("x-origin", "sibling")] siblingWire)) && ok
  ok := (← ioAsync (verifyBody "H2RD4 arm A: sibling stream 3 body"
    "sibling-ok".toUTF8 siblingWire)) && ok
  -- Subsequent bodyless control on the same downstream connection.
  peer.sendFrames #[headersFrame 5 (requestFields "GET" "http" "h2.test" "/control")
    true]
  let buildsControlStart := buildsSibling.push (5, ({} : ResponseBuild))
  let buildsControl ← pumpBuilds peer #[1, 3, 5] buildsControlStart
    fun builds => (buildFor builds 5).complete
  let controlWire := wireOfBuild (buildFor buildsControl 5)
  ok := (← ioAsync (verifyStatus "H2RD4 arm A: subsequent bodyless control status"
    200 controlWire)) && ok
  ok := (← ioAsync (verifyFields "H2RD4 arm A: subsequent bodyless control fields"
    #[("x-origin", "control")] controlWire)) && ok
  ok := (← ioAsync (verifyBody "H2RD4 arm A: subsequent bodyless control body"
    "control-ok".toUTF8 controlWire)) && ok
  let originState ← ioAsync origin.snapshot
  let resetPieces := piecesForPath originState "/reset"
  ok := (← ioAsync (checkMidBodyRelation
    "H2RD4 arm A: the upstream /reset stream received only the mid-body piece"
    #[piece1] resetPieces)) && ok
  let resetRequest? := originState.requests.findSome? fun request =>
    if request.path == "/reset" then some request else none
  let siblingRequest? := originState.requests.findSome? fun request =>
    if request.path == "/sibling" then some request else none
  let cancelledFor (request? : Option OriginRequest) : Bool :=
    match request? with
    | some request =>
        originState.cancelled.any fun entry =>
          entry.1 == request.connection && entry.2 == 1
    | none => false
  ok := (← ioAsync (verifyTrue
    "H2RD4 arm A: the /reset request connection is recorded"
    "the origin did not record a POST /reset request"
    (resetRequest?.isSome))) && ok
  let resetCancelled := cancelledFor resetRequest?
  let siblingCancelled := cancelledFor siblingRequest?
  ok := (← ioAsync (verifyTrueL
    "H2RD4 arm A: the upstream /reset stream 1 was reset by the client"
    resetCancelled)) && ok
  ok := (← ioAsync (verifyTrueL
    "H2RD4 arm A: the upstream /sibling stream was not reset"
    !siblingCancelled)) && ok
  let resetFrames := originState.frames.filter fun frame =>
    match resetRequest? with
    | some request => frame.connection == request.connection
    | none => false
  let rstFrames := resetFrames.filter fun frame =>
    frame.direction == "client" && frame.kind == "RST_STREAM" && frame.streamId == 1
  ok := (← ioAsync (verifyEq
    "H2RD4 arm A: exactly one upstream RST_STREAM names stream 1 on the /reset connection"
    1 rstFrames.size)) && ok
  let siblingPieces := piecesForPath originState "/sibling"
  ok := (← ioAsync (checkBodyRelation
    "H2RD4 arm A: sibling upstream received its exact body with end"
    #[siblingBody] siblingPieces)) && ok
  let controlPieces := piecesForPath originState "/control"
  let controlEmpty :=
    (nonEmptyObs controlPieces).isEmpty && endStreamCount controlPieces == 1
      && lastEndsStream controlPieces
  ok := (← ioAsync (verifyTrueL
    "H2RD4 arm A: control upstream received an empty body with end" controlEmpty)) && ok
  let entryReset ← ioAsync (entryFor? register 1)
  let sourceTyped := match entryReset with
    | some entry =>
        entry.sourceError? == some resetDetailText && !entry.sourceEnded
          && entry.sourcePieces == #[piece1]
    | none => false
  ok := (← ioAsync (verifyTrue
    "H2RD4 arm A: the live request body source observed the typed reset error detail"
    (match entryReset with
      | some entry =>
          s!"observed source error {reprStr entry.sourceError?}, ended={entry.sourceEnded}, pieces={reprStr entry.sourcePieces}, expected detail {reprStr resetDetailText}"
      | none => "no handler entry was recorded for stream 1")
    sourceTyped)) && ok
  peer.close
  pure ok

def runH2RD4ArmA : IO Bool := do
  let secondPullGate ← Gate.new
  let sourceErrorGate ← Gate.new
  let originResetGate ← Gate.new
  let originPieceGate ← Gate.new
  let resetScript : OriginScript := {
    status := 200
    headers := #[("x-origin", "reset")]
    endAfterRequestBody := true
    bodyPieceGate := some originPieceGate
    rstGate := some originResetGate }
  let siblingScript : OriginScript := {
    status := 200
    headers := #[("x-origin", "sibling")]
    tokens := #[{ bytes := "sibling-ok".toUTF8 }]
    endAfterRequestBody := false }
  let controlScript : OriginScript := {
    status := 200
    headers := #[("x-origin", "control")]
    tokens := #[{ bytes := "control-ok".toUTF8 }]
    endAfterRequestBody := true }
  let origin ← startH2OriginWith controlScript
    #[("/reset", resetScript), ("/sibling", siblingScript),
      ("/control", controlScript)]
  let register ← Std.Mutex.new (#[] : Array HandlerEntry)
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControls executor
  let wrapSource : UInt32 → String → Http.BodySource → IO Http.BodySource :=
    fun streamId path rawSource => do
      if path != "/reset" then pure rawSource
      else pure {
        length := rawSource.length
        openReader := do
          let reader ← rawSource.openReader
          let pulls ← IO.mkRef 0
          pure { next := do
            let pullIndex ← pulls.modifyGet fun count => (count, count + 1)
            if pullIndex == 1 then releaseGate secondPullGate
            let observation ← reader.next
            match observation with
            | .piece bytes =>
                if !bytes.isEmpty then
                  recordSourcePiece register streamId path bytes
                pure observation
            | .end => do
                recordSourceEnd register streamId path
                pure observation
            | .error detail => do
                recordSourceError register streamId path detail
                releaseGate sourceErrorGate
                pure observation } }
  let cfg : HandlerConfig := {
    executor := executor, controls := controls, originPort := origin.port,
    register := register, wrapSource := some wrapSource }
  let handler := forwardingHandler cfg
  let outcome ← runRouteClient executor handler failures {} true 1
    (fun port => armAResetClient port origin register originPieceGate
      secondPullGate sourceErrorGate originResetGate)
    "H2RD4 arm A: the reset route serves the loopback peer"
  origin.stop
  match outcome with
  | .ok value => pure value
  | .error _ => pure false

def armBOrCClient (port : Nat) (origin : H2OriginPeer)
    (register : Std.Mutex (Array HandlerEntry))
    (failures : Std.Mutex (Array FailureObservation))
    (targetPath : String) (siblingPath : String)
    (expectedSiblingFields : Array (String × String))
    (expectedSiblingBody : ByteArray)
    (expectedFailure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let mut ok := true
  let peer ← PeerClient.connect port
  let (first, second) ← peerHandshake peer
  ok := (← ioAsync (verifyHandshake {} first second)) && ok
  peer.sendFrames #[headersFrame 1 (requestFields "POST" "http" "h2.test" targetPath)
    false]
  peer.sendFrames #[dataFrame 1 "part1".toUTF8 false]
  peer.sendFrames #[headersFrame 3 (requestFields "GET" "http" "h2.test" siblingPath)
    true]
  let init := (initialBuilds #[1, 3], false)
  let (buildsFinal, sawRst) ← pumpFrames peer init fun state frame => do
      let (builds, rstSeen) := state
      let rstHere := frame.frameType == .rstStream && frame.streamId == 1
      match updateBuilds #[1, 3] builds frame with
      | .error detail => throw (.userError detail)
      | .ok next =>
          let stop := (rstSeen || rstHere) && (buildFor next 3).complete
          pure ((next, rstSeen || rstHere), stop)
  let framesToStream1 ← ioAsync do
    let frames ← peer.log.get
    pure (streamFrames frames 1)
  let rstFrames := framesToStream1.filter fun frame => frame.frameType == .rstStream
  let otherFrames := framesToStream1.filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation
      || frame.frameType == .data
  ok := (← ioAsync (verifyTrueL
    "H2RD4 arm B/C: stream 1 received a stream-local RST_STREAM"
    (sawRst && rstFrames.size == 1))) && ok
  ok := (← ioAsync (verifyEq
    "H2RD4 arm B/C: stream 1 carries no response head or body bytes"
    0 otherFrames.size)) && ok
  ok := (← ioAsync (verifyEq
    "H2RD4 arm B/C: stream 1 reset code is INTERNAL_ERROR" 2
    (match rstFrames[0]? with
     | some frame => rstErrorCode frame
     | none => 999))) && ok
  let siblingWire := wireOfBuild (buildFor buildsFinal 3)
  ok := (← ioAsync (verifyStatus "H2RD4 arm B/C: sibling response status" 200
    siblingWire)) && ok
  ok := (← ioAsync (verifyFields "H2RD4 arm B/C: sibling response fields"
    expectedSiblingFields siblingWire)) && ok
  ok := (← ioAsync (verifyBody "H2RD4 arm B/C: sibling response body"
    expectedSiblingBody siblingWire)) && ok
  let entry ← ioAsync (entryFor? register 1)
  let failureMatches := match entry with
    | some entry => entry.upstreamFailure? == some expectedFailure
    | none => false
  ok := (← ioAsync (verifyTrue
    "H2RD4 arm B/C: the handler observed the exact typed upstream stream failure"
    (match entry with
      | some entry =>
          s!"observed upstream failure {reprStr entry.upstreamFailure?}, expected {reprStr (some expectedFailure)}"
      | none => "no handler entry was recorded for stream 1")
    failureMatches)) && ok
  let entrySibling ← ioAsync (entryFor? register 3)
  let siblingStreamed := match entrySibling with
    | some entry => entry.started && entry.streaming && entry.upstreamFailure?.isNone
    | none => false
  ok := (← ioAsync (verifyTrueL
    "H2RD4 arm B/C: the sibling stream completed through the opted-in route"
    siblingStreamed)) && ok
  let failuresSnapshot ← ioAsync (snapshotFailures failures)
  let hasStreamFailure := failuresSnapshot.any fun failure =>
    match failure with
    | .stream streamId _ => streamId == 1
    | .connection _ => false
  ok := (← ioAsync (verifyTrueL
    "H2RD4 arm B/C: the route reported a stream-local failure for stream 1"
    hasStreamFailure)) && ok
  let originState ← ioAsync origin.snapshot
  let siblingPieces := piecesForPath originState siblingPath
  let siblingBodyExpected : Array ByteArray := #[]
  ok := (← ioAsync (checkBodyRelation
    "H2RD4 arm B/C: sibling upstream completed with an empty body and end"
    siblingBodyExpected siblingPieces)) && ok
  peer.close
  pure ok

def runH2RD4ArmB : IO Bool := do
  let resetScript : OriginScript := {
    status := 200
    failBeforeHead := some (.reset 8) }
  let siblingScript : OriginScript := {
    status := 200
    headers := #[("x-origin", "sibling-ok")]
    tokens := #[{ bytes := "sibling-ok".toUTF8 }]
    endAfterRequestBody := true }
  let origin ← startH2OriginWith resetScript #[("/sibling-ok", siblingScript)]
  let register ← Std.Mutex.new (#[] : Array HandlerEntry)
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControls executor
  let cfg : HandlerConfig := {
    executor := executor, controls := controls, originPort := origin.port,
    register := register, rethrowUpstreamFailure := true }
  let handler := forwardingHandler cfg
  let expectedDetail :=
    s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset 8)}"
  let expectedFailure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .stream (.transport (.transport (.receiveFailed expectedDetail)))
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Bool :=
    armBOrCClient port origin register failures "/upstream-reset" "/sibling-ok"
      siblingScript.headers "sibling-ok".toUTF8 expectedFailure
  let outcome ← runRouteClient executor handler failures {} true 1 client
    "H2RD4 arm B: the upstream-reset route serves the loopback peer"
  origin.stop
  match outcome with
  | .ok value => pure value
  | .error _ => pure false

def runH2RD4ArmC : IO Bool := do
  let mut ok := true
  -- GOAWAY mid-body.
  let goawayScript : OriginScript := {
    status := 200
    failBeforeHead := some (.goAway 0 0) }
  let siblingScript : OriginScript := {
    status := 200
    headers := #[("x-origin", "sibling-c")]
    tokens := #[{ bytes := "sibling-c".toUTF8 }]
    endAfterRequestBody := true }
  let origin ← startH2OriginWith goawayScript #[("/sibling-c", siblingScript)]
  let register ← Std.Mutex.new (#[] : Array HandlerEntry)
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControls executor
  let cfg : HandlerConfig := {
    executor := executor, controls := controls, originPort := origin.port,
    register := register, rethrowUpstreamFailure := true }
  let handler := forwardingHandler cfg
  let expectedGoAway : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .stream (.transport (.goAwayUnprocessed 0))
  let clientGoAway (port : Nat) : LeanIn.Task.EAsync IO.Error Bool :=
    armBOrCClient port origin register failures "/upstream-goaway" "/sibling-c"
      siblingScript.headers "sibling-c".toUTF8 expectedGoAway
  let outcome ← runRouteClient executor handler failures {} true 1 clientGoAway
    "H2RD4 arm C GOAWAY: the upstream-GOAWAY route serves the loopback peer"
  ok := (match outcome with | .ok true => true | _ => false) && ok
  origin.stop
  -- Connection close mid-body (typed failure class; no clean completion).
  let closeScript : OriginScript := {
    status := 200
    failBeforeHead := some .closeConnection }
  let siblingScript2 : OriginScript := {
    status := 200
    headers := #[("x-origin", "sibling-c2")]
    tokens := #[{ bytes := "sibling-c2".toUTF8 }]
    endAfterRequestBody := true }
  let origin2 ← startH2OriginWith closeScript
    #[("/sibling-c2", siblingScript2)]
  let register2 ← Std.Mutex.new (#[] : Array HandlerEntry)
  let failures2 ← Std.Mutex.new (#[] : Array FailureObservation)
  let executor2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls2 ← freshControls executor2
  let cfg2 : HandlerConfig := {
    executor := executor2, controls := controls2, originPort := origin2.port,
    register := register2, rethrowUpstreamFailure := true }
  let handler2 := forwardingHandler cfg2
  let clientClose (port : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
    let ok ← armBOrCClientCore port origin2 register2 failures2 "/upstream-close"
      "/sibling-c2" siblingScript2.headers "sibling-c2".toUTF8
    pure ok
  let outcome2 ← runRouteClient executor2 handler2 failures2 {} true 1 clientClose
    "H2RD4 arm C close: the upstream-close route serves the loopback peer"
  ok := (match outcome2 with | .ok true => true | _ => false) && ok
  origin2.stop
  pure ok
where
  armBOrCClientCore (port : Nat) (origin : H2OriginPeer)
      (register : Std.Mutex (Array HandlerEntry))
      (failures : Std.Mutex (Array FailureObservation))
      (targetPath siblingPath : String)
      (expectedSiblingFields : Array (String × String))
      (expectedSiblingBody : ByteArray) :
      LeanIn.Task.EAsync IO.Error Bool := do
    let mut ok := true
    let peer ← PeerClient.connect port
    let (first, second) ← peerHandshake peer
    ok := (← ioAsync (verifyHandshake {} first second)) && ok
    peer.sendFrames #[headersFrame 1 (requestFields "POST" "http" "h2.test" targetPath)
      false]
    peer.sendFrames #[dataFrame 1 "part1".toUTF8 false]
    peer.sendFrames #[headersFrame 3 (requestFields "GET" "http" "h2.test" siblingPath)
      true]
    let init := (initialBuilds #[1, 3], false)
    let (buildsFinal, sawRst) ← pumpFrames peer init fun state frame => do
        let (builds, rstSeen) := state
        let rstHere := frame.frameType == .rstStream && frame.streamId == 1
        match updateBuilds #[1, 3] builds frame with
        | .error detail => throw (.userError detail)
        | .ok next =>
            let stop := (rstSeen || rstHere) && (buildFor next 3).complete
            pure ((next, rstSeen || rstHere), stop)
    let framesToStream1 ← ioAsync do
      let frames ← peer.log.get
      pure (streamFrames frames 1)
    let rstFrames := framesToStream1.filter fun frame => frame.frameType == .rstStream
    let otherFrames := framesToStream1.filter fun frame =>
      frame.frameType == .headers || frame.frameType == .continuation
        || frame.frameType == .data
    ok := (← ioAsync (verifyTrueL
      "H2RD4 arm C close: stream 1 received a stream-local RST_STREAM"
      (sawRst && rstFrames.size == 1))) && ok
    ok := (← ioAsync (verifyEq
      "H2RD4 arm C close: stream 1 carries no response head or body bytes"
      0 otherFrames.size)) && ok
    ok := (← ioAsync (verifyEq
      "H2RD4 arm C close: stream 1 reset code is INTERNAL_ERROR" 2
      (match rstFrames[0]? with
       | some frame => rstErrorCode frame
       | none => 999))) && ok
    let siblingWire := wireOfBuild (buildFor buildsFinal 3)
    ok := (← ioAsync (verifyStatus "H2RD4 arm C close: sibling response status" 200
      siblingWire)) && ok
    ok := (← ioAsync (verifyFields "H2RD4 arm C close: sibling response fields"
      expectedSiblingFields siblingWire)) && ok
    ok := (← ioAsync (verifyBody "H2RD4 arm C close: sibling response body"
      expectedSiblingBody siblingWire)) && ok
    let entry ← ioAsync (entryFor? register 1)
    let typedFail := match entry with
      | some entry =>
          match entry.upstreamFailure? with
          | some (.stream (.transport _)) => true
          | _ => false
      | none => false
    ok := (← ioAsync (verifyTrue
      "H2RD4 arm C close: the handler observed a typed upstream transport failure"
      (match entry with
        | some entry =>
            s!"observed upstream failure {reprStr entry.upstreamFailure?}"
        | none => "no handler entry was recorded for stream 1")
      typedFail)) && ok
    let entrySibling ← ioAsync (entryFor? register 3)
    let siblingStreamed := match entrySibling with
      | some entry => entry.started && entry.streaming && entry.upstreamFailure?.isNone
      | none => false
    ok := (← ioAsync (verifyTrueL
      "H2RD4 arm C close: the sibling stream completed through the opted-in route"
      siblingStreamed)) && ok
    let failuresSnapshot ← ioAsync (snapshotFailures failures)
    let hasStreamFailure := failuresSnapshot.any fun failure =>
      match failure with
      | .stream streamId _ => streamId == 1
      | .connection _ => false
    ok := (← ioAsync (verifyTrueL
      "H2RD4 arm C close: the route reported a stream-local failure for stream 1"
      hasStreamFailure)) && ok
    let originState ← ioAsync origin.snapshot
    let siblingPieces := piecesForPath originState siblingPath
    ok := (← ioAsync (checkBodyRelation
      "H2RD4 arm C close: sibling upstream completed with an empty body and end"
      #[] siblingPieces)) && ok
    peer.close
    pure ok

def runH2RD4 : IO Bool := do
  let armA ← runH2RD4ArmA
  let armB ← runH2RD4ArmB
  let armC ← runH2RD4ArmC
  pure (armA && armB && armC)

/-! ## Non-selected regression control: default dispatch and inline buffering -/

def runDefaultDispatchControl : IO Bool := do
  let mut ok := true
  -- Default mailbox ownerLaneHandler := false bodyful refusal.
  let origin ← startH2OriginWith {
    status := 200
    headers := #[("x-origin", "control")] } #[]
  let register ← Std.Mutex.new (#[] : Array HandlerEntry)
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let controls ← freshControls executor
  let cfg : HandlerConfig := {
    executor := executor, controls := controls, originPort := origin.port,
    register := register }
  let handler := forwardingHandler cfg
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
    let mut ok := true
    let peer ← PeerClient.connect port
    let (first, second) ← peerHandshake peer
    ok := (← ioAsync (verifyHandshake {} first second)) && ok
    peer.sendFrames #[headersFrame 1 (requestFields "POST" "http" "h2.test" "/default")
      false]
    peer.sendFrames #[dataFrame 1 "body".toUTF8 true]
    let responses ← readResponses peer #[1]
    let response := responses[0]!
    ok := (← ioAsync (verifyStatus
      "H2RD-control: default bodyful mailbox request yields finite 502" 502
      response)) && ok
    let originState ← ioAsync origin.snapshot
    let noRequest := originState.requests.isEmpty
    ok := (← ioAsync (verifyTrueL
      "H2RD-control: default bodyful mailbox refusal makes no upstream request"
      noRequest)) && ok
    let entry ← ioAsync (entryFor? register 1)
    let unbound := match entry with
      | some entry =>
          entry.clientError? == some TransportLeanin.Client.Error.unboundContext
      | none => false
    ok := (← ioAsync (verifyTrueL
      "H2RD-control: default bodyful mailbox handler observes unboundContext"
      unbound)) && ok
    peer.close
    pure ok
  let outcome ← runRouteClient executor handler failures {} false 1 client
    "H2RD-control: the default mailbox route serves the loopback peer"
  ok := (match outcome with | .ok true => true | _ => false) && ok
  origin.stop
  -- Inline END_STREAM buffering control.
  let inlineRegister ← Std.Mutex.new (#[] : Array HandlerEntry)
  let inlineFailures ← Std.Mutex.new (#[] : Array FailureObservation)
  let inlineExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let expectedBody : ByteArray := "inline-body".toUTF8
  let inlineHandler : H2ResponsePlanHandler Unit := fun () request => do
    ioAsync (markStarted inlineRegister request.streamId request.head.path)
    let mut bytes := ByteArray.empty
    let mut done := false
    while !done do
      match ← request.body.next with
      | .piece _ chunk endStream => do
          bytes := bytes ++ chunk
          if endStream then done := true
      | .trailers _ => done := true
      | .end => done := true
      | .error _ => done := true
    ioAsync (updateEntry inlineRegister request.streamId request.head.path
      fun entry => { entry with sourcePieces := entry.sourcePieces.push bytes })
    let responseBytes := "got:".toUTF8 ++ bytes
    pure (.finite {
      head := { status := { code := 200 }, headers := #[],
                body := some (Http.BodySource.ofBytes responseBytes) }
      trailers := #[] })
  let inlineClient (port : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
    let mut ok := true
    let peer ← PeerClient.connect port
    let (first, second) ← peerHandshake peer
    ok := (← ioAsync (verifyHandshake {} first second)) && ok
    let pieceA : ByteArray := "inline-".toUTF8
    let pieceB : ByteArray := "body".toUTF8
    peer.sendFrames #[headersFrame 1 (requestFields "POST" "http" "h2.test" "/inline")
      false]
    peer.sendFrames #[dataFrame 1 pieceA false]
    peer.sendFrames #[pingFrame]
    readUntilPingAck peer pingPayload
    let entryGated ← ioAsync (entryFor? inlineRegister 1)
    ok := (← ioAsync (verifyTrueL
      "H2RD-control inline: the handler does not run before downstream END_STREAM"
      entryGated.isNone)) && ok
    peer.sendFrames #[dataFrame 1 pieceB true]
    let responses ← readResponses peer #[1]
    let response := responses[0]!
    ok := (← ioAsync (verifyStatus "H2RD-control inline: response status" 200
      response)) && ok
    ok := (← ioAsync (verifyBody "H2RD-control inline: response carries the buffered body"
      ("got:".toUTF8 ++ expectedBody) response)) && ok
    let entry ← ioAsync (entryFor? inlineRegister 1)
    let sawBody := match entry with
      | some entry =>
          entry.started && entry.sourcePieces.size == 1
            && entry.sourcePieces[0]! == expectedBody
      | none => false
    ok := (← ioAsync (verifyTrueL
      "H2RD-control inline: the handler observes the whole body only after END_STREAM"
      sawBody)) && ok
    peer.close
    pure ok
  let inlineOutcome ← withInlineSinkRouteOn inlineExecutor 1 inlineHandler
    inlineFailures {} inlineClient
  match inlineOutcome with
  | .error error => do
      fail "H2RD-control inline: the inline route serves the loopback peer"
        (describeErrorText error)
      ok := false
  | .ok value => ok := value && ok
  pure ok

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error => do
    fail label s!"the scenario raised {describeErrorText (error : IO.Error)}"
    pure false

def runAll : IO UInt32 := do
  let rd1 ← runSafe "H2RD1" runH2RD1
  let rd2 ← runSafe "H2RD2" runH2RD2
  let rd3 ← runSafe "H2RD3" runH2RD3
  let rd4 ← runSafe "H2RD4" runH2RD4
  let control ← runSafe "H2RD-control-default-dispatch"
    runDefaultDispatchControl
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  IO.println s!"H2 request duplex contract: {passes} PASS, {failures} FAIL"
  if rd1 && rd2 && rd3 && rd4 && control && failures == 0 then do
    IO.println "H2 request duplex contract: all assertions passed"
    pure 0
  else do
    IO.println "H2 request duplex contract: at least one assertion failed"
    pure 1

end H2RequestDuplexContract

def main : IO UInt32 := H2RequestDuplexContract.runAll

/-
  Application-shaped proxy streaming fixture.

  The fixture composes the public `HttpServerLeanin` streaming response-sink routes with the
  public `TransportLeanin.Client` streaming exchange directly. A downstream request is forwarded
  upstream with a fresh worker-bound `Standalone.openStream` (`kind := .streaming`); the upstream
  `.head` event is mapped to `Http.Server.StreamingResponseHead` (exact status and headers in
  order, with fixture-chosen hop-by-hop framing fields filtered), and the plan's trailers are
  declared on `PinnedResponsePlan` / `H2ResponsePlan`. The producer pulls one
  `StreamHandle.next?` event, writes each `.data` piece through `ResponseSink.write` /
  `H2ResponseSink.write` and only then pulls the next event, matching `.trailers` and `.end`
  before calling `sink.end`.

  Two downstream protocol shapes are served:

  * `DownstreamProtocol.h1` — `serveH1CarrierGroupPinnedStreamingSink` over an executor with one
    worker, whose connection owner lane runs both the pinned plan handler and its pinned producer.
  * `DownstreamProtocol.h2` — `serveH2CarrierGroupPinnedStreamingSink` over the same one-worker
    executor (mailbox dispatch), whose handler and off-owner producer both run on worker 0 of
    that executor, so the opening owner lane agrees with the producer lane.

  `UpstreamProtocol.h1` selects the public client's `.http1` preference and `.h2` selects
  cleartext `.http2` (h2c prior knowledge). No library code, route or policy is added: the
  mapping, framing filter, cell selection and error response are fixture application code.

  HTTP/1.1 downstream request bodies are forwarded as whole-body request bytes, which the
  public HTTP/1.1 client writes before reading the response head. HTTP/2 downstream requests
  keep the default bodyful `.mailbox` refusal (finite 502 before any upstream request) unless
  the fixture opts in with `h2OwnerLaneHandler := true` and the request carries the fixture-only
  header `x-proxy-forward-body: h2`; only then does the handler lift
  `H2BodyReader.toBodySource`, set `Request.bodySource`, and forward through upstream
  `Standalone.openStream` kind `.streaming`. Live upstream client operations run on a dedicated
  test-only upstream-client executor's worker-0 owner lane, never on the single-worker server
  route executor.
-/
import Http
import Http.Value
import Http.H1
import Http.H2
import Http.Protocol
import Http.Server
import Http.Session
import Http.Session.Transport
import Http.Wire
import Http.Client.Config
import HttpServerLeanin
import TransportLeanin.Client
import TransportLeanin.Config
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex

open Http
open TransportLeanin.Client

namespace ProxyFixture

/-! ## Protocol cells -/

inductive DownstreamProtocol where
  | h1
  | h2
deriving Repr, BEq

inductive UpstreamProtocol where
  | h1
  | h2
deriving Repr, BEq

/-- One downstream-server × upstream-client protocol cell. -/
structure Cell where
  downstream : DownstreamProtocol
  upstream : UpstreamProtocol
deriving Repr, BEq

def allCells : Array Cell := #[
  { downstream := .h1, upstream := .h1 },
  { downstream := .h1, upstream := .h2 },
  { downstream := .h2, upstream := .h1 },
  { downstream := .h2, upstream := .h2 }]

/-- The fixture's one-worker executor shape. -/
abbrev ProxyExecutor := LeanIn.Runtime.Executor 256

/-! ## Header and request mapping helpers -/

def ioAsync {α : Type} (action : IO α) :
    LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def isHopByHop (name : String) : Bool :=
  let lower := name.toLower
  lower == "connection" || lower == "keep-alive" || lower == "proxy-authenticate"
    || lower == "proxy-authorization" || lower == "proxy-connection" || lower == "te"
    || lower == "trailer" || lower == "transfer-encoding" || lower == "upgrade"
    || lower == "content-length" || lower.startsWith "proxy-"

def isRequestHopByHop (name : String) : Bool :=
  isHopByHop name || name.toLower == "host" || name.toLower == "x-proxy-forward-body"

def filterResponseHeaders (headers : Array Header) : Array Header :=
  headers.filter fun header => !isHopByHop header.name

def filterRequestHeaders (headers : Array Header) : Array Header :=
  headers.filter fun header => !isRequestHopByHop header.name

def headersOfPairs (pairs : Array (String × String)) : Except String (Array Header) := do
  pairs.mapM fun (name, value) =>
    match Header.of? name value with
    | .ok header => pure header
    | .error error =>
        throw s!"the header field {name}: {value} is invalid: {reprStr error}"

def splitTarget (target : String) : String × Query :=
  match target.splitOn "?" with
  | [path] => (if path.isEmpty then "/" else path, .empty)
  | path :: rest =>
      (if path.isEmpty then "/" else path,
       .raw (String.intercalate "?" rest))
  | [] => ("/", .empty)

def responseHeadOf (response : Http.StreamResponse) : Http.Server.StreamingResponseHead :=
  { version := Http.Version.http11
    status := response.status
    headers := filterResponseHeaders response.headers }

def failureResponse (status : Nat) (detail : String) : Http.Server.Response :=
  { version := Http.Version.http11
    status := { code := status }
    headers := #[]
    body := some (Http.BodySource.ofBytes detail.toUTF8) }

def h2FailureResult (status : Nat) (detail : String) :
    HttpServerLeanin.H2ResponsePlanResult :=
  .finite { head := failureResponse status detail, trailers := #[] }

/-! ## Client error mapping -/

def mapClientErrorAsync {α : Type} (action : LeanIn.Task.Async (Except TransportLeanin.Client.Error α)) :
    LeanIn.Task.Async (Except IO.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError error.toString)) ctx') ctx⟩

def mapPolicyErrorAsync {α : Type}
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    LeanIn.Task.Async (Except IO.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error failure => .error (.userError (reprStr failure))) ctx') ctx⟩

def awaitClientPinned {α : Type}
    (action : LeanIn.Task.Async (Except TransportLeanin.Client.Error α)) :
    LeanIn.Runtime.Pinned α := do
  match ← LeanIn.Runtime.Pinned.awaitTask (mapClientErrorAsync action) with
  | .ok value => pure value
  | .error error => throw error

def awaitPolicyPinned {α : Type}
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    LeanIn.Runtime.Pinned α := do
  match ← LeanIn.Runtime.Pinned.awaitTask (mapPolicyErrorAsync action) with
  | .ok value => pure value
  | .error error => throw error

def liftClientE {α : Type} (action : LeanIn.Task.Async (Except TransportLeanin.Client.Error α)) :
    LeanIn.Task.EAsync IO.Error α :=
  mapClientErrorAsync action

def liftPolicyE {α : Type}
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    LeanIn.Task.EAsync IO.Error α :=
  mapPolicyErrorAsync action

/-- Capture an `EAsync IO.Error` value as an `Except IO.Error` without failing the caller. -/
def captureE {α : Type} (action : LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error (Except IO.Error α) :=
  ⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩

def pinnedAction {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync (LeanIn.Task.EAsync.ofAsync action))

def callOnClientWorker {α : Type} (executor : ProxyExecutor)
    (body : LeanIn.Runtime.Pinned α) :
    LeanIn.Task.Async (Except String α) := do
  match ← LeanIn.Runtime.Pinned.startOn executor 0 body with
  | .error refusal => pure (.error s!"Pinned.startOn 0 refused: {reprStr refusal}")
  | .ok entry =>
      match ← LeanIn.Runtime.PinnedEntry.await entry with
      | .completed value => pure (.ok value)
      | .failed cause => pure (.error s!"the pinned entry failed: {cause}")
      | .cancelled cause => pure (.error s!"the pinned entry was cancelled: {cause}")
      | .laneStopped => pure (.error "the pinned entry settled laneStopped")

def runOnClientExecutor {α : Type} (executor : ProxyExecutor)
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
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def describeStreamEvent : Http.Session.StreamEvent → String
  | .head response => s!"head(status={response.status.code})"
  | .data bytes => s!"data({bytes.size} octets)"
  | .trailers fields => s!"trailers({fields.size} fields)"
  | .end => "end"
  | .piece _ => "piece"
  | .message _ => "message"

/-! ## Fixture context and upstream request construction -/

structure UpstreamClientSlot where
  lock : LeanIn.Task.Sync.Mutex
  state : Std.Mutex (Option Standalone)

def UpstreamClientSlot.new : IO UpstreamClientSlot := do
  pure { lock := ← LeanIn.Task.Sync.Mutex.new,
         state := ← Std.Mutex.new (none : Option Standalone) }

/-- The test-only upstream-client executor and worker-0 owner lane used by live H2 request-body
forwarding rows, separate from the single-worker server route executor. -/
structure UpstreamClientLane where
  executor : ProxyExecutor
  controls : IO TransportLeanin.Controls
  carriers : LeanIn.Runtime.Carriers 256
  slot : UpstreamClientSlot

structure FixtureContext where
  executor : ProxyExecutor
  upstream : UpstreamProtocol
  upstreamHost : String
  upstreamPort : Nat
  trailers : Array Header
  controls : IO TransportLeanin.Controls
  maxBodyBytes : Nat
  upstreamReuse : Bool := false
  upstreamMaxConnections : Nat := 1
  clientSlot : UpstreamClientSlot
  h2OwnerLaneHandler : Bool := false
  upstreamClient? : Option UpstreamClientLane := none

def freshControlsWithDeadline (executor : ProxyExecutor) (deadlineAt : Option Nat) :
    IO (LeanIn.Runtime.HarnessClock × IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let harnessClock ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake harnessClock
    (LeanIn.Runtime.sharedPush executor)
  let base ← TransportLeanin.Controls.withoutStop hooks clock
  pure (harnessClock, pure { base with deadlineAt := deadlineAt })

def freshControls (executor : ProxyExecutor) : IO (IO TransportLeanin.Controls) := do
  let (_clock, controls) ← freshControlsWithDeadline executor none
  pure controls

def upstreamRequest (context : FixtureContext) (method : Http.Method)
    (path : String) (query : Query) (headers : Array Header) : Request :=
  { method := method
    url := { scheme := "http", host := context.upstreamHost,
             port := some context.upstreamPort, path := path, query := query }
    headers := filterRequestHeaders headers }

def standaloneConfig (context : FixtureContext) (url : Url) :
    Except String TransportLeanin.Client.Standalone.Config := do
  let origin ← match Http.Client.Origin.ofUrl? url with
    | some origin => pure origin
    | none => throw "the upstream URL has no canonical origin"
  let protocol : Http.Protocol.Preference :=
    match context.upstream with
    | .h1 => .http1
    | .h2 => .http2
  let retry : Http.Policy.Retry.Policy Nat := { maxAttempts := 1 }
  pure {
    destination := {
      origin := origin
      protocol := protocol
      retry := retry
      maxBodyBytes := context.maxBodyBytes }
    maxConnections := context.upstreamMaxConnections
    pendingLimit := 64 }

/-! ## Shared upstream client and request-body bridge -/

def acquireStandalonePinned (context : FixtureContext)
    (config : TransportLeanin.Client.Standalone.Config) :
    LeanIn.Runtime.Pinned (Except IO.Error Standalone) := do
  if !context.upstreamReuse then
    LeanIn.Runtime.Pinned.awaitTask
      (mapClientErrorAsync (Standalone.new context.executor config context.controls))
  else do
    let _ ← LeanIn.Runtime.Pinned.awaitTask
      (LeanIn.Task.Sync.Mutex.lock context.clientSlot.lock)
    let existing? ← LeanIn.Runtime.Pinned.liftIO
      (context.clientSlot.state.atomically do pure (← get))
    let outcome ← match existing? with
      | some standalone => pure (.ok standalone)
      | none => do
          let made ← LeanIn.Runtime.Pinned.awaitTask
            (mapClientErrorAsync (Standalone.new context.executor config context.controls))
          match made with
          | .ok standalone => do
              LeanIn.Runtime.Pinned.liftIO
                (context.clientSlot.state.atomically do set (some standalone))
              pure (.ok standalone)
          | .error error => pure (.error error)
    LeanIn.Runtime.Pinned.liftIO
      (LeanIn.Task.Sync.Mutex.unlock context.clientSlot.lock
        (LeanIn.Runtime.sharedPush context.executor))
    pure outcome

def acquireStandaloneE (context : FixtureContext)
    (config : TransportLeanin.Client.Standalone.Config) :
    LeanIn.Task.EAsync IO.Error (Except IO.Error Standalone) := do
  if !context.upstreamReuse then
    captureE (liftClientE (Standalone.new context.executor config context.controls))
  else do
    let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Mutex.lock context.clientSlot.lock)
    let existing? ← ioAsync (context.clientSlot.state.atomically do pure (← get))
    let outcome ← match existing? with
      | some standalone => pure (.ok standalone)
      | none => do
          let made ← captureE (liftClientE
            (Standalone.new context.executor config context.controls))
          match made with
          | .ok standalone => do
              ioAsync (context.clientSlot.state.atomically do set (some standalone))
              pure (.ok standalone)
          | .error error => pure (.error error)
    ioAsync (LeanIn.Task.Sync.Mutex.unlock context.clientSlot.lock
      (LeanIn.Runtime.sharedPush context.executor))
    pure outcome

def dropSharedStandalonePinned (context : FixtureContext) : LeanIn.Runtime.Pinned Unit := do
  let old? ← LeanIn.Runtime.Pinned.liftIO
    (context.clientSlot.state.atomically do
      let current ← get
      set (none : Option Standalone)
      pure current)
  match old? with
  | some standalone => do
      let _ ← LeanIn.Runtime.Pinned.awaitTask
        (mapClientErrorAsync (Standalone.close standalone))
      pure ()
  | none => pure ()

def dropSharedStandaloneE (context : FixtureContext) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let old? ← ioAsync (context.clientSlot.state.atomically do
    let current ← get
    set (none : Option Standalone)
    pure current)
  match old? with
  | some standalone => do
      let _ ← captureE (liftClientE (Standalone.close standalone))
      pure ()
  | none => pure ()

def cancelHandlePinned (handle : StreamHandle) : LeanIn.Runtime.Pinned Unit := do
  try
    let _ ← awaitPolicyPinned (StreamHandle.cancel handle)
    pure ()
  catch _ => pure ()

def cancelHandleE (handle : StreamHandle) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← captureE (liftPolicyE (StreamHandle.cancel handle))
  pure ()

def closeStandalonePinned (standalone : Standalone) : LeanIn.Runtime.Pinned Unit := do
  let _ ← LeanIn.Runtime.Pinned.awaitTask
    (mapClientErrorAsync (Standalone.close standalone))
  pure ()

def closeStandaloneE (standalone : Standalone) : LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← captureE (liftClientE (Standalone.close standalone))
  pure ()

def cleanupUpstreamFailurePinned (context : FixtureContext)
    (handle? : Option StreamHandle) (standalone : Standalone) :
    LeanIn.Runtime.Pinned Unit := do
  match handle? with
  | some handle => cancelHandlePinned handle
  | none => pure ()
  if context.upstreamReuse then dropSharedStandalonePinned context
  else closeStandalonePinned standalone

def cleanupUpstreamFailureE (context : FixtureContext)
    (handle? : Option StreamHandle) (standalone : Standalone) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match handle? with
  | some handle => cancelHandleE handle
  | none => pure ()
  if context.upstreamReuse then dropSharedStandaloneE context
  else closeStandaloneE standalone

def cancelDownstreamUpstreamPinned (context : FixtureContext)
    (handle : StreamHandle) (standalone : Standalone) :
    LeanIn.Runtime.Pinned Unit := do
  cancelHandlePinned handle
  if context.upstreamReuse then pure () else closeStandalonePinned standalone

def cancelDownstreamUpstreamE (context : FixtureContext)
    (handle : StreamHandle) (standalone : Standalone) :
    LeanIn.Task.EAsync IO.Error Unit := do
  cancelHandleE handle
  if context.upstreamReuse then pure () else closeStandaloneE standalone

/-! ## Live upstream client lane operations -/

def liveCallClient {α : Type} (lane : UpstreamClientLane)
    (action : LeanIn.Task.Async (Except TransportLeanin.Client.Error α)) :
    LeanIn.Task.EAsync IO.Error α := do
  match ← runOnClientExecutor lane.executor action with
  | .ok value => pure value
  | .error error => throw (.userError error.toString)

def liveCallPolicy {α : Type} (lane : UpstreamClientLane)
    (action : LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α)) :
    LeanIn.Task.EAsync IO.Error α := do
  match ← runOnClientExecutor lane.executor action with
  | .ok value => pure value
  | .error failure => throw (.userError (reprStr failure))

def liveAcquireStandaloneE (lane : UpstreamClientLane) (context : FixtureContext)
    (config : TransportLeanin.Client.Standalone.Config) :
    LeanIn.Task.EAsync IO.Error (Except IO.Error Standalone) := do
  if !context.upstreamReuse then
    captureE (liveCallClient lane (Standalone.new lane.executor config lane.controls))
  else do
    let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Mutex.lock lane.slot.lock)
    let existing? ← ioAsync (lane.slot.state.atomically do pure (← get))
    let outcome ← match existing? with
      | some standalone => pure (.ok standalone)
      | none => do
          let made ← captureE
            (liveCallClient lane (Standalone.new lane.executor config lane.controls))
          match made with
          | .ok standalone => do
              ioAsync (lane.slot.state.atomically do set (some standalone))
              pure (.ok standalone)
          | .error error => pure (.error error)
    ioAsync (LeanIn.Task.Sync.Mutex.unlock lane.slot.lock
      (LeanIn.Runtime.sharedPush lane.executor))
    pure outcome

def liveCancelHandleE (lane : UpstreamClientLane) (handle : StreamHandle) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← captureE (liveCallPolicy lane (StreamHandle.cancel handle))
  pure ()

def liveCloseStandaloneE (lane : UpstreamClientLane) (standalone : Standalone) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← captureE (liveCallClient lane (Standalone.close standalone))
  pure ()

def liveDropSharedStandaloneE (lane : UpstreamClientLane) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let old? ← ioAsync (lane.slot.state.atomically do
    let current ← get
    set (none : Option Standalone)
    pure current)
  match old? with
  | some standalone => liveCloseStandaloneE lane standalone
  | none => pure ()

def liveCleanupUpstreamFailureE (lane : UpstreamClientLane) (context : FixtureContext)
    (handle? : Option StreamHandle) (standalone : Standalone) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match handle? with
  | some handle => liveCancelHandleE lane handle
  | none => pure ()
  if context.upstreamReuse then liveDropSharedStandaloneE lane
  else liveCloseStandaloneE lane standalone

def liveCancelDownstreamUpstreamE (lane : UpstreamClientLane) (context : FixtureContext)
    (handle : StreamHandle) (standalone : Standalone) :
    LeanIn.Task.EAsync IO.Error Unit := do
  liveCancelHandleE lane handle
  if context.upstreamReuse then pure () else liveCloseStandaloneE lane standalone

partial def readH1RequestBody (reader : HttpServerLeanin.PinnedStreamingBodyReader)
    (acc : ByteArray) : LeanIn.Runtime.Pinned (Except IO.Error ByteArray) := do
  match ← reader.next with
  | .piece bytes => readH1RequestBody reader (acc ++ bytes)
  | .trailers _ => readH1RequestBody reader acc
  | .end => pure (.ok acc)
  | .error detail => pure (.error (.userError
      s!"the downstream request body failed: {detail}"))

/-! ## Pass-through pumps -/

def h1SinkWatcher (sink : HttpServerLeanin.ResponseSink) (handle : StreamHandle)
    (downstreamClosed : IO.Ref Bool) (done : IO.Ref Bool) :
    LeanIn.Runtime.Pinned Unit := do
  let _ ← HttpServerLeanin.ResponseSink.waitClosed sink
  let finished ← LeanIn.Runtime.Pinned.liftIO done.get
  if finished then pure ()
  else do
    LeanIn.Runtime.Pinned.liftIO (downstreamClosed.set true)
    cancelHandlePinned handle

def handlePumpErrorPinned (context : FixtureContext)
    (sink : HttpServerLeanin.ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (done downstreamClosed : IO.Ref Bool) (error : IO.Error) :
    LeanIn.Runtime.Pinned Unit := do
  let closed ← LeanIn.Runtime.Pinned.liftIO downstreamClosed.get
  let status? ← try
      let status ← HttpServerLeanin.ResponseSink.status sink
      pure (some status)
    catch _ => pure none
  let sinkClosed := closed ||
    (match status? with
     | some .closed => true
     | _ => false)
  LeanIn.Runtime.Pinned.liftIO (done.set true)
  if sinkClosed then do
    cancelDownstreamUpstreamPinned context handle standalone
    pure ()
  else do
    cleanupUpstreamFailurePinned context (some handle) standalone
    throw error

partial def pumpH1Loop (context : FixtureContext)
    (sink : HttpServerLeanin.ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header))
    (done downstreamClosed : IO.Ref Bool) : LeanIn.Runtime.Pinned Unit := do
  let outcome : Except IO.Error (Option Http.Session.StreamEvent) ←
    try
      pure (.ok (← awaitPolicyPinned (StreamHandle.next? handle)))
    catch error => pure (.error error)
  match outcome with
  | .error error => handlePumpErrorPinned context sink handle standalone done downstreamClosed error
  | .ok (some (.data bytes)) => do
      match ← HttpServerLeanin.ResponseSink.write sink bytes with
      | .ok => pumpH1Loop context sink handle standalone expectedTrailers seenTrailers done downstreamClosed
      | .closed => do
          LeanIn.Runtime.Pinned.liftIO (done.set true)
          cancelDownstreamUpstreamPinned context handle standalone
  | .ok (some (.trailers fields)) =>
      if fields != expectedTrailers then
        handlePumpErrorPinned context sink handle standalone done downstreamClosed
          (.userError s!"the upstream trailers {reprStr fields} differ from the declared downstream trailers {reprStr expectedTrailers}")
      else
        pumpH1Loop context sink handle standalone expectedTrailers (some fields) done downstreamClosed
  | .ok (some .end) => do
      let trailersOk :=
        match seenTrailers, expectedTrailers with
        | none, expected => expected.isEmpty
        | some fields, expected => fields == expected
      if !trailersOk then
        handlePumpErrorPinned context sink handle standalone done downstreamClosed
          (.userError s!"the upstream response ended without the declared trailers {reprStr expectedTrailers}")
      else do
        LeanIn.Runtime.Pinned.liftIO (done.set true)
        if !context.upstreamReuse then do
          let closeOutcome ← awaitClientPinned (Standalone.close standalone)
          match closeOutcome with
          | some note =>
              throw (.userError s!"closing the upstream client reported {note.toString}")
          | none => pure ()
        let status ← HttpServerLeanin.ResponseSink.«end» sink
        match status with
        | .ok => pure ()
        | .closed => pure ()
  | .ok (some (.head response)) =>
      handlePumpErrorPinned context sink handle standalone done downstreamClosed
        (.userError s!"the upstream stream delivered a second response head with status {response.status.code}")
  | .ok (some (.piece _)) =>
      handlePumpErrorPinned context sink handle standalone done downstreamClosed
        (.userError "the upstream streaming handle delivered a raw .piece event")
  | .ok (some (.message _)) =>
      handlePumpErrorPinned context sink handle standalone done downstreamClosed
        (.userError "the upstream streaming handle delivered a .message event")
  | .ok none =>
      handlePumpErrorPinned context sink handle standalone done downstreamClosed
        (.userError "the upstream streaming handle completed without an .end event")

def pumpH1 (context : FixtureContext) (sink : HttpServerLeanin.ResponseSink)
    (handle : StreamHandle) (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header)) : LeanIn.Runtime.Pinned Unit := do
  let done ← LeanIn.Runtime.Pinned.liftIO (IO.mkRef false)
  let downstreamClosed ← LeanIn.Runtime.Pinned.liftIO (IO.mkRef false)
  let _ ← LeanIn.Runtime.Pinned.spawn
    (h1SinkWatcher sink handle downstreamClosed done)
  let cleanup : LeanIn.Runtime.Pinned Unit := do
    let finished ← LeanIn.Runtime.Pinned.liftIO done.get
    if finished then pure ()
    else do
      LeanIn.Runtime.Pinned.liftIO (done.set true)
      cancelDownstreamUpstreamPinned context handle standalone
  LeanIn.Runtime.Pinned.finally
    (pumpH1Loop context sink handle standalone expectedTrailers seenTrailers
      done downstreamClosed)
    cleanup

def handlePumpErrorE (context : FixtureContext)
    (sink : HttpServerLeanin.H2ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (done : IO.Ref Bool) (error : IO.Error) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let status? ← try
      let status ← HttpServerLeanin.H2ResponseSink.status sink
      pure (some status)
    catch _ => pure none
  let sinkClosed :=
    match status? with
    | some .closed => true
    | _ => false
  ioAsync (done.set true)
  if sinkClosed then do
    let _ ← HttpServerLeanin.H2ResponseSink.waitClosed sink
    cancelDownstreamUpstreamE context handle standalone
    pure ()
  else do
    cleanupUpstreamFailureE context (some handle) standalone
    throw error

partial def pumpH2Loop (context : FixtureContext)
    (sink : HttpServerLeanin.H2ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header))
    (done : IO.Ref Bool) : LeanIn.Task.EAsync IO.Error Unit := do
  let outcome : Except IO.Error (Option Http.Session.StreamEvent) ←
    try
      pure (.ok (← liftPolicyE (StreamHandle.next? handle)))
    catch error => pure (.error error)
  match outcome with
  | .error error => handlePumpErrorE context sink handle standalone done error
  | .ok (some (.data bytes)) => do
      let status ← HttpServerLeanin.H2ResponseSink.write sink bytes
      match status with
      | .ok => pumpH2Loop context sink handle standalone expectedTrailers seenTrailers done
      | .closed => do
          ioAsync (done.set true)
          cancelDownstreamUpstreamE context handle standalone
  | .ok (some (.trailers fields)) =>
      if fields != expectedTrailers then
        handlePumpErrorE context sink handle standalone done
          (.userError s!"the upstream trailers {reprStr fields} differ from the declared downstream trailers {reprStr expectedTrailers}")
      else
        pumpH2Loop context sink handle standalone expectedTrailers (some fields) done
  | .ok (some .end) => do
      let trailersOk :=
        match seenTrailers, expectedTrailers with
        | none, expected => expected.isEmpty
        | some fields, expected => fields == expected
      if !trailersOk then
        handlePumpErrorE context sink handle standalone done
          (.userError s!"the upstream response ended without the declared trailers {reprStr expectedTrailers}")
      else do
        ioAsync (done.set true)
        if !context.upstreamReuse then do
          let closeOutcome ← liftClientE (Standalone.close standalone)
          match closeOutcome with
          | some note =>
              throw (.userError s!"closing the upstream client reported {note.toString}")
          | none => pure ()
        let status ← HttpServerLeanin.H2ResponseSink.«end» sink
        match status with
        | .ok => pure ()
        | .closed => pure ()
  | .ok (some (.head response)) =>
      handlePumpErrorE context sink handle standalone done
        (.userError s!"the upstream stream delivered a second response head with status {response.status.code}")
  | .ok (some (.piece _)) =>
      handlePumpErrorE context sink handle standalone done
        (.userError "the upstream streaming handle delivered a raw .piece event")
  | .ok (some (.message _)) =>
      handlePumpErrorE context sink handle standalone done
        (.userError "the upstream streaming handle delivered a .message event")
  | .ok none =>
      handlePumpErrorE context sink handle standalone done
        (.userError "the upstream streaming handle completed without an .end event")

def ignoreErrorsAsync (action : LeanIn.Task.EAsync IO.Error Unit) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => action.step (fun _ ctx' => k () ctx') ctx⟩

def pumpH2 (context : FixtureContext) (sink : HttpServerLeanin.H2ResponseSink)
    (handle : StreamHandle) (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header)) : LeanIn.Task.EAsync IO.Error Unit := do
  let done ← ioAsync (IO.mkRef false)
  let cleanup : LeanIn.Task.EAsync IO.Error Unit := do
    let finished ← ioAsync done.get
    if finished then pure ()
    else do
      ioAsync (done.set true)
      let status? ← try
          let status ← HttpServerLeanin.H2ResponseSink.status sink
          pure (some status)
        catch _ => pure none
      match status? with
      | some .closed =>
          let _ ← HttpServerLeanin.H2ResponseSink.waitClosed sink
          pure ()
      | _ => pure ()
      cancelDownstreamUpstreamE context handle standalone
  LeanIn.Task.Async.finally
    (pumpH2Loop context sink handle standalone expectedTrailers seenTrailers done)
    (ignoreErrorsAsync cleanup)

/-! ## Live P2 H2 pump -/

def liveHandlePumpErrorE (lane : UpstreamClientLane) (context : FixtureContext)
    (sink : HttpServerLeanin.H2ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (done : IO.Ref Bool) (error : IO.Error) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let status? ← try
      let status ← HttpServerLeanin.H2ResponseSink.status sink
      pure (some status)
    catch _ => pure none
  let sinkClosed :=
    match status? with
    | some .closed => true
    | _ => false
  ioAsync (done.set true)
  if sinkClosed then do
    let _ ← HttpServerLeanin.H2ResponseSink.waitClosed sink
    liveCancelDownstreamUpstreamE lane context handle standalone
    pure ()
  else do
    liveCleanupUpstreamFailureE lane context (some handle) standalone
    throw error

partial def pumpH2LiveLoop (lane : UpstreamClientLane) (context : FixtureContext)
    (sink : HttpServerLeanin.H2ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header))
    (done : IO.Ref Bool) : LeanIn.Task.EAsync IO.Error Unit := do
  let outcome : Except IO.Error (Option Http.Session.StreamEvent) ←
    captureE (liveCallPolicy lane (StreamHandle.next? handle))
  match outcome with
  | .error error => liveHandlePumpErrorE lane context sink handle standalone done error
  | .ok (some (.data bytes)) => do
      let status ← HttpServerLeanin.H2ResponseSink.write sink bytes
      match status with
      | .ok => pumpH2LiveLoop lane context sink handle standalone expectedTrailers seenTrailers done
      | .closed => do
          ioAsync (done.set true)
          liveCancelDownstreamUpstreamE lane context handle standalone
  | .ok (some (.trailers fields)) =>
      if fields != expectedTrailers then
        liveHandlePumpErrorE lane context sink handle standalone done
          (.userError s!"the upstream trailers {reprStr fields} differ from the declared downstream trailers {reprStr expectedTrailers}")
      else
        pumpH2LiveLoop lane context sink handle standalone expectedTrailers (some fields) done
  | .ok (some .end) => do
      let trailersOk :=
        match seenTrailers, expectedTrailers with
        | none, expected => expected.isEmpty
        | some fields, expected => fields == expected
      if !trailersOk then
        liveHandlePumpErrorE lane context sink handle standalone done
          (.userError s!"the upstream response ended without the declared trailers {reprStr expectedTrailers}")
      else do
        ioAsync (done.set true)
        if !context.upstreamReuse then do
          let closeOutcome ← liveCallClient lane (Standalone.close standalone)
          match closeOutcome with
          | some note =>
              throw (.userError s!"closing the upstream client reported {note.toString}")
          | none => pure ()
        let status ← HttpServerLeanin.H2ResponseSink.«end» sink
        match status with
        | .ok => pure ()
        | .closed => pure ()
  | .ok (some (.head response)) =>
      liveHandlePumpErrorE lane context sink handle standalone done
        (.userError s!"the upstream stream delivered a second response head with status {response.status.code}")
  | .ok (some (.piece _)) =>
      liveHandlePumpErrorE lane context sink handle standalone done
        (.userError "the upstream streaming handle delivered a raw .piece event")
  | .ok (some (.message _)) =>
      liveHandlePumpErrorE lane context sink handle standalone done
        (.userError "the upstream streaming handle delivered a .message event")
  | .ok none =>
      liveHandlePumpErrorE lane context sink handle standalone done
        (.userError "the upstream streaming handle completed without an .end event")

def pumpH2Live (lane : UpstreamClientLane) (context : FixtureContext)
    (sink : HttpServerLeanin.H2ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header)) : LeanIn.Task.EAsync IO.Error Unit := do
  let done ← ioAsync (IO.mkRef false)
  let cleanup : LeanIn.Task.EAsync IO.Error Unit := do
    let finished ← ioAsync done.get
    if finished then pure ()
    else do
      ioAsync (done.set true)
      let status? ← try
          let status ← HttpServerLeanin.H2ResponseSink.status sink
          pure (some status)
        catch _ => pure none
      match status? with
      | some .closed =>
          let _ ← HttpServerLeanin.H2ResponseSink.waitClosed sink
          pure ()
      | _ => pure ()
      liveCancelDownstreamUpstreamE lane context handle standalone
  LeanIn.Task.Async.finally
    (pumpH2LiveLoop lane context sink handle standalone expectedTrailers seenTrailers done)
    (ignoreErrorsAsync cleanup)

/-! ## P2 H1 route handler -/

def h1Handler (context : FixtureContext) :
    HttpServerLeanin.PinnedResponsePlanHandler FixtureContext :=
  fun ctx request => do
    let (path, query) := splitTarget request.head.target
    let baseRequest := upstreamRequest ctx request.head.method path query request.head.headers
    match ← readH1RequestBody request.body ByteArray.empty with
    | .error error =>
        pure (.finite (failureResponse 400 (toString error)))
    | .ok body => do
        let upstreamReq := { baseRequest with body := body }
        match standaloneConfig ctx upstreamReq.url with
        | .error detail =>
            pure (.finite (failureResponse 502 detail))
        | .ok config => do
            let newOutcome ← acquireStandalonePinned ctx config
            match newOutcome with
            | .error error =>
                pure (.finite (failureResponse 502 (toString error)))
            | .ok standalone => do
                let openOutcome : Except IO.Error StreamHandle ←
                  LeanIn.Runtime.Pinned.awaitTask
                    (mapPolicyErrorAsync
                      (Standalone.openStream standalone upstreamReq .streaming))
                match openOutcome with
                | .error error => do
                    cleanupUpstreamFailurePinned ctx none standalone
                    pure (.finite (failureResponse 502 (toString error)))
                | .ok handle => do
                    let headOutcome : Except IO.Error (Option Http.Session.StreamEvent) ←
                      LeanIn.Runtime.Pinned.awaitTask
                        (mapPolicyErrorAsync (StreamHandle.next? handle))
                    match headOutcome with
                    | .ok (some (.head response)) =>
                        pure (.streaming (responseHeadOf response) {
                          trailers := ctx.trailers
                          produce := fun sink =>
                            pumpH1 ctx sink handle standalone ctx.trailers none })
                    | outcome => do
                        cleanupUpstreamFailurePinned ctx (some handle) standalone
                        let detail :=
                          match outcome with
                          | .error error => error.toString
                          | .ok (some event) => s!"the upstream stream delivered {describeStreamEvent event} before a head"
                          | .ok none => "the upstream stream completed before a head"
                        pure (.finite (failureResponse 502 detail))

/-! ## P2 H2 route handler -/

def hasForwardBodyHeader (headers : Array Header) : Bool :=
  headers.any fun header =>
    header.name.toLower == "x-proxy-forward-body" && header.value == "h2"

/-- The opt-in live H2 bodyful path: lift the live request body source, set it on the upstream
request, and open the upstream `.streaming` exchange on the dedicated upstream-client lane. -/
def h2LiveForward (ctx : FixtureContext) (request : HttpServerLeanin.H2Request) :
    LeanIn.Task.EAsync IO.Error HttpServerLeanin.H2ResponsePlanResult := do
  match ctx.upstreamClient? with
  | none =>
      pure (h2FailureResult 502 "the live upstream client lane is unavailable")
  | some lane => do
      let source ← ioAsync (request.body.toBodySource)
      let (path, query) := splitTarget request.head.path
      let baseRequest :=
        upstreamRequest ctx request.head.method path query request.head.headers
      let upstreamReq := { baseRequest with bodySource := some source }
      match standaloneConfig ctx upstreamReq.url with
      | .error detail =>
          pure (h2FailureResult 502 detail)
      | .ok config => do
          let newOutcome ← liveAcquireStandaloneE lane ctx config
          match newOutcome with
          | .error error =>
              pure (h2FailureResult 502 (toString error))
          | .ok standalone => do
              let openOutcome ← captureE
                (liveCallPolicy lane
                  (Standalone.openStream standalone upstreamReq .streaming))
              match openOutcome with
              | .error error => do
                  liveCleanupUpstreamFailureE lane ctx none standalone
                  pure (h2FailureResult 502 (toString error))
              | .ok handle => do
                  let headOutcome ← captureE
                    (liveCallPolicy lane (StreamHandle.next? handle))
                  match headOutcome with
                  | .ok (some (.head response)) =>
                      pure (.streaming (responseHeadOf response) {
                        trailers := ctx.trailers
                        produce := fun sink =>
                          pumpH2Live lane ctx sink handle standalone ctx.trailers none })
                  | outcome => do
                      liveCleanupUpstreamFailureE lane ctx (some handle) standalone
                      let detail :=
                        match outcome with
                        | .error error => error.toString
                        | .ok (some event) => s!"the upstream stream delivered {describeStreamEvent event} before a head"
                        | .ok none => "the upstream stream completed without a head"
                      pure (h2FailureResult 502 detail)

/-- H2 pass-through maps an owner-unbound P3 refusal in a bodyful handler to a finite 502
before any upstream request by default; the opt-in live bodyful path is selected only when
`h2OwnerLaneHandler` is true and the request carries the fixture-only header
`x-proxy-forward-body: h2`. -/
def h2Handler (context : FixtureContext) :
    HttpServerLeanin.H2ResponsePlanHandler FixtureContext :=
  fun ctx request => do
    if ctx.h2OwnerLaneHandler && hasForwardBodyHeader request.head.headers then
      h2LiveForward ctx request
    else do
      let (path, query) := splitTarget request.head.path
      let upstreamReq := upstreamRequest ctx request.head.method path query request.head.headers
      match standaloneConfig ctx upstreamReq.url with
      | .error detail =>
          pure (h2FailureResult 502 detail)
      | .ok config => do
          let newOutcome ← acquireStandaloneE ctx config
          match newOutcome with
          | .error error =>
              pure (h2FailureResult 502 (toString error))
          | .ok standalone => do
              let openOutcome ← captureE
                (liftPolicyE (Standalone.openStream standalone upstreamReq .streaming))
              match openOutcome with
              | .error error => do
                  cleanupUpstreamFailureE ctx none standalone
                  pure (h2FailureResult 502 (toString error))
              | .ok handle => do
                  let headOutcome ← captureE (liftPolicyE (StreamHandle.next? handle))
                  match headOutcome with
                  | .ok (some (.head response)) =>
                      pure (.streaming (responseHeadOf response) {
                        trailers := ctx.trailers
                        produce := fun sink =>
                          pumpH2 ctx sink handle standalone ctx.trailers none })
                  | outcome => do
                      cleanupUpstreamFailureE ctx (some handle) standalone
                      let detail :=
                        match outcome with
                        | .error error => error.toString
                        | .ok (some event) => s!"the upstream stream delivered {describeStreamEvent event} before a head"
                        | .ok none => "the upstream stream completed without a head"
                      pure (h2FailureResult 502 detail)

/-! ## Server startup, announcement and stop -/

structure ProxyServerConfig where
  downstream : DownstreamProtocol
  upstream : UpstreamProtocol
  upstreamPort : Nat
  upstreamHost : String := "127.0.0.1"
  trailers : Array (String × String) := #[]
  /-- Number of accepts the serving route bounds; `some 1` by default. `none` leaves the
  route's listener unbounded. -/
  connections : Option Nat := some 1
  carriers : Nat := 1
  h2Options : HttpServerLeanin.H2Options := {}
  maxBodyBytes : Nat := 1 <<< 20
  /-- The serving H1 route's request limits; H1 over-limit requests are refused by the route
  before the handler is entered. -/
  requestLimits : HttpServerLeanin.RequestLimits := {}
  /-- Share one upstream standalone client across requests so completed H1 carriers and the
  HTTP/2 connection are reused until a terminal upstream failure drops the client. -/
  upstreamReuse : Bool := false
  /-- The HTTP/1.1 carrier count the shared upstream client may grow to. -/
  upstreamMaxConnections : Nat := 1
  /-- Absolute deadline on the server's injected harness clock for upstream exchange reads;
  advance the clock with `ProxyServer.advanceClock` to make a withheld upstream fail. -/
  upstreamDeadlineAt : Option Nat := none
  /-- Opt in to the live H2 bodyful path: owner-lane handler execution and a dedicated
  upstream-client executor for requests carrying `x-proxy-forward-body: h2`. -/
  h2OwnerLaneHandler : Bool := false

structure ProxyServer where
  port : Nat
  executor : ProxyExecutor
  task : _root_.Task (Except IO.Error Unit)
  /-- The configured accept bound; `some n` is a bounded route and `none` is unbounded. -/
  connections : Option Nat
  harnessClock : LeanIn.Runtime.HarnessClock
  failures : Std.Mutex (Array String)
  stopped : Std.Mutex Bool
  upstreamClient? : Option UpstreamClientLane

structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def Announce.new : IO Announce := do
  pure { state := ← Std.Mutex.new none, cv := ← Std.Condvar.new }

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
      | .ok () =>
          Announce.fail announce
            (IO.userError "the proxy fixture route terminated before publishing its bound address")
      | .error error => Announce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

def Announce.wait (announce : Announce) :
    IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
          return (Except.error (.userError "the route startup wait woke without a state")))

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

def startProxyServer (config : ProxyServerConfig) : IO ProxyServer := do
  let trailers ← match headersOfPairs config.trailers with
    | .ok trailers => pure trailers
    | .error detail => throw (IO.userError detail)
  let executor : ProxyExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let (harnessClock, controls) ←
    freshControlsWithDeadline executor config.upstreamDeadlineAt
  let clientSlot ← UpstreamClientSlot.new
  let upstreamClient? ← if config.h2OwnerLaneHandler then do
      let clientExecutor : ProxyExecutor ←
        LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let carriers ← LeanIn.Runtime.startCarriers clientExecutor 1
      let clientControls ← freshControls clientExecutor
      let slot ← UpstreamClientSlot.new
      pure (some {
        executor := clientExecutor
        controls := clientControls
        carriers := carriers
        slot := slot } : Option UpstreamClientLane)
    else pure none
  let context : FixtureContext := {
    executor := executor
    upstream := config.upstream
    upstreamHost := config.upstreamHost
    upstreamPort := config.upstreamPort
    trailers := trailers
    controls := controls
    maxBodyBytes := config.maxBodyBytes
    upstreamReuse := config.upstreamReuse
    upstreamMaxConnections := config.upstreamMaxConnections
    clientSlot := clientSlot
    h2OwnerLaneHandler := config.h2OwnerLaneHandler
    upstreamClient? := upstreamClient? }
  let announce ← Announce.new
  let failures ← Std.Mutex.new (#[] : Array String)
  let task : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        match config.downstream with
        | .h1 => do
            let (_carriers, outcome) ←
              HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink
                executor context config.carriers (LeanIn.Runtime.loopback 0)
                (h1Handler context)
                (requestLimits := config.requestLimits)
                (count? := config.connections)
                (announce := fun address _ => Announce.publish announce address)
            match outcome with
            | .ok () => pure ()
            | .error error => throw error
        | .h2 => do
            let (_carriers, outcome) ←
              HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink
                executor context config.carriers (LeanIn.Runtime.loopback 0)
                (h2Handler context)
                (fun failure =>
                  failures.atomically do
                    set ((← get).push (reprStr failure)))
                (options := config.h2Options)
                (count? := config.connections)
                (announce := fun address _ => Announce.publish announce address)
                (ownerLaneHandler := config.h2OwnerLaneHandler)
            match outcome with
            | .ok () => pure ()
            | .error error => throw error
      catch error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce task
  match ← Announce.wait announce with
  | .error error => do
      match upstreamClient? with
      | some lane => do
          try
            LeanIn.Runtime.Carriers.stop lane.carriers
            LeanIn.Runtime.Carriers.join lane.carriers
          catch _ => pure ()
          try lane.executor.stop catch _ => pure ()
      | none => pure ()
      try executor.stop catch _ => pure ()
      let _ ← IO.wait task
      throw error
  | .ok address =>
      pure {
        port := portOfAddress address
        executor := executor
        task := task
        connections := config.connections
        harnessClock := harnessClock
        failures := failures
        stopped := ← Std.Mutex.new (false : Bool)
        upstreamClient? := upstreamClient? }

def ProxyServer.failureTexts (server : ProxyServer) : IO (Array String) :=
  server.failures.atomically do pure (← get)

/-- Advance the server's injected harness clock to its next scheduled timer or deadline. -/
def ProxyServer.advanceClock (server : ProxyServer) : IO Bool :=
  LeanIn.Runtime.HarnessClock.advance server.harnessClock

/-- The server's injected harness clock instant, in monotone nanoseconds. -/
def ProxyServer.clockNow (server : ProxyServer) : IO Nat :=
  LeanIn.Runtime.HarnessClock.now server.harnessClock

def ProxyServer.stop (server : ProxyServer) : IO Unit := do
  let first ← server.stopped.atomically do
    let already ← get
    if already then pure false else do
      set true
      pure true
  if first then do
    let mut routeError? : Option String := none
    match server.connections with
    | some _ =>
        -- Bounded route: downstream clients have closed and the configured accept count is
        -- exact, so wait for the route to finish before stopping its executor.
        let outcome ← IO.wait server.task
        match outcome with
        | .ok () => pure ()
        | .error error =>
            routeError? := some (toString error)
        try server.executor.stop
        catch error =>
          if routeError?.isNone then
            routeError? := some (toString error)
    | none =>
        -- Unbounded route: stop the executor first to end the unbounded listener, then wait
        -- for the route task to drain.
        try server.executor.stop
        catch error =>
          routeError? := some (toString error)
        let outcome ← IO.wait server.task
        match outcome with
        | .ok () => pure ()
        | .error error =>
            routeError? := some (toString error)
    match server.upstreamClient? with
    | some lane => do
        try
          LeanIn.Runtime.Carriers.stop lane.carriers
          LeanIn.Runtime.Carriers.join lane.carriers
        catch error =>
          if routeError?.isNone then routeError? := some (toString error)
        try lane.executor.stop catch error =>
          if routeError?.isNone then routeError? := some (toString error)
    | none => pure ()
    match routeError? with
    | some detail =>
        server.failures.atomically do set ((← get).push detail)
        throw (IO.userError
          s!"the proxy fixture server route failed: {detail}")
    | none => pure ()

end ProxyFixture

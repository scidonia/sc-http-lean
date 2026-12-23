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

def isHopByHop (name : String) : Bool :=
  let lower := name.toLower
  lower == "connection" || lower == "keep-alive" || lower == "proxy-authenticate"
    || lower == "proxy-authorization" || lower == "proxy-connection" || lower == "te"
    || lower == "trailer" || lower == "transfer-encoding" || lower == "upgrade"
    || lower == "content-length" || lower.startsWith "proxy-"

def isRequestHopByHop (name : String) : Bool :=
  isHopByHop name || name.toLower == "host"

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

def describeStreamEvent : Http.Session.StreamEvent → String
  | .head response => s!"head(status={response.status.code})"
  | .data bytes => s!"data({bytes.size} octets)"
  | .trailers fields => s!"trailers({fields.size} fields)"
  | .end => "end"
  | .piece _ => "piece"
  | .message _ => "message"

/-! ## Fixture context and upstream request construction -/

structure FixtureContext where
  executor : ProxyExecutor
  upstream : UpstreamProtocol
  upstreamHost : String
  upstreamPort : Nat
  trailers : Array Header
  controls : IO TransportLeanin.Controls
  maxBodyBytes : Nat

def freshControls (executor : ProxyExecutor) : IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let harnessClock ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake harnessClock
    (LeanIn.Runtime.sharedPush executor)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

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
  pure {
    destination := {
      origin := origin
      protocol := protocol
      maxBodyBytes := context.maxBodyBytes }
    maxConnections := 1
    pendingLimit := 64 }

/-! ## Pass-through pumps -/

def closeUpstreamPinned (handle : StreamHandle) (standalone : Standalone) :
    LeanIn.Runtime.Pinned Unit := do
  let _ ← LeanIn.Runtime.Pinned.awaitTask
    (mapPolicyErrorAsync (StreamHandle.cancel handle))
  let _ ← LeanIn.Runtime.Pinned.awaitTask
    (mapClientErrorAsync (Standalone.close standalone))
  pure ()

def closeUpstreamE (handle : StreamHandle) (standalone : Standalone) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← captureE (liftPolicyE (StreamHandle.cancel handle))
  let _ ← captureE (liftClientE (Standalone.close standalone))
  pure ()

partial def pumpH1 (sink : HttpServerLeanin.ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header)) : LeanIn.Runtime.Pinned Unit := do
  let event ← awaitPolicyPinned (StreamHandle.next? handle)
  match event with
  | some (.data bytes) => do
      match ← HttpServerLeanin.ResponseSink.write sink bytes with
      | .ok => pumpH1 sink handle standalone expectedTrailers seenTrailers
      | .closed => closeUpstreamPinned handle standalone
  | some (.trailers fields) =>
      if fields != expectedTrailers then
        throw (.userError
          s!"the upstream trailers {reprStr fields} differ from the declared downstream trailers {reprStr expectedTrailers}")
      else
        pumpH1 sink handle standalone expectedTrailers (some fields)
  | some .end => do
      let trailersOk :=
        match seenTrailers, expectedTrailers with
        | none, expected => expected.isEmpty
        | some fields, expected => fields == expected
      if !trailersOk then
        throw (.userError
          s!"the upstream response ended without the declared trailers {reprStr expectedTrailers}")
      else do
        let closeOutcome ← awaitClientPinned (Standalone.close standalone)
        match closeOutcome with
        | some note =>
            throw (.userError s!"closing the upstream client reported {note.toString}")
        | none =>
            let status ← HttpServerLeanin.ResponseSink.«end» sink
            match status with
            | .ok => pure ()
            | .closed => pure ()
  | some (.head response) =>
      throw (.userError
        s!"the upstream stream delivered a second response head with status {response.status.code}")
  | some (.piece _) =>
      throw (.userError "the upstream streaming handle delivered a raw .piece event")
  | some (.message _) =>
      throw (.userError "the upstream streaming handle delivered a .message event")
  | none =>
      throw (.userError "the upstream streaming handle completed without an .end event")

partial def pumpH2 (sink : HttpServerLeanin.H2ResponseSink) (handle : StreamHandle)
    (standalone : Standalone) (expectedTrailers : Array Header)
    (seenTrailers : Option (Array Header)) : LeanIn.Task.EAsync IO.Error Unit := do
  let event ← liftPolicyE (StreamHandle.next? handle)
  match event with
  | some (.data bytes) => do
      let status ← HttpServerLeanin.H2ResponseSink.write sink bytes
      match status with
      | .ok => pumpH2 sink handle standalone expectedTrailers seenTrailers
      | .closed => closeUpstreamE handle standalone
  | some (.trailers fields) =>
      if fields != expectedTrailers then
        throw (.userError
          s!"the upstream trailers {reprStr fields} differ from the declared downstream trailers {reprStr expectedTrailers}")
      else
        pumpH2 sink handle standalone expectedTrailers (some fields)
  | some .end => do
      let trailersOk :=
        match seenTrailers, expectedTrailers with
        | none, expected => expected.isEmpty
        | some fields, expected => fields == expected
      if !trailersOk then
        throw (.userError
          s!"the upstream response ended without the declared trailers {reprStr expectedTrailers}")
      else do
        let closeOutcome ← liftClientE (Standalone.close standalone)
        match closeOutcome with
        | some note =>
            throw (.userError s!"closing the upstream client reported {note.toString}")
        | none =>
            let status ← HttpServerLeanin.H2ResponseSink.«end» sink
            match status with
            | .ok => pure ()
            | .closed => pure ()
  | some (.head response) =>
      throw (.userError
        s!"the upstream stream delivered a second response head with status {response.status.code}")
  | some (.piece _) =>
      throw (.userError "the upstream streaming handle delivered a raw .piece event")
  | some (.message _) =>
      throw (.userError "the upstream streaming handle delivered a .message event")
  | none =>
      throw (.userError "the upstream streaming handle completed without an .end event")

/-! ## P2 H1 route handler -/

def h1Handler (context : FixtureContext) :
    HttpServerLeanin.PinnedResponsePlanHandler FixtureContext :=
  fun ctx request => do
    let (path, query) := splitTarget request.head.target
    let upstreamRequest := upstreamRequest ctx request.head.method path query request.head.headers
    match standaloneConfig ctx upstreamRequest.url with
    | .error detail =>
        pure (.finite (failureResponse 502 detail))
    | .ok config =>
        let newOutcome : Except IO.Error Standalone ←
          LeanIn.Runtime.Pinned.awaitTask
            (mapClientErrorAsync (Standalone.new ctx.executor config ctx.controls))
        match newOutcome with
        | .error error =>
            pure (.finite (failureResponse 502 (toString error)))
        | .ok standalone => do
            let openOutcome : Except IO.Error StreamHandle ←
              LeanIn.Runtime.Pinned.awaitTask
                (mapPolicyErrorAsync (Standalone.openStream standalone upstreamRequest .streaming))
            match openOutcome with
            | .error error => do
                let _ ← LeanIn.Runtime.Pinned.awaitTask
                  (mapClientErrorAsync (Standalone.close standalone))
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
                        pumpH1 sink handle standalone ctx.trailers none })
                | outcome => do
                    closeUpstreamPinned handle standalone
                    let detail :=
                      match outcome with
                      | .error error => error.toString
                      | .ok (some event) => s!"the upstream stream delivered {describeStreamEvent event} before a head"
                      | .ok none => "the upstream stream completed before a head"
                    pure (.finite (failureResponse 502 detail))

/-! ## P2 H2 route handler -/

def h2Handler (context : FixtureContext) :
    HttpServerLeanin.H2ResponsePlanHandler FixtureContext :=
  fun ctx request => do
    let (path, query) := splitTarget request.head.path
    let upstreamRequest := upstreamRequest ctx request.head.method path query request.head.headers
    match standaloneConfig ctx upstreamRequest.url with
    | .error detail =>
        pure (h2FailureResult 502 detail)
    | .ok config => do
        let newOutcome ← captureE (liftClientE (Standalone.new ctx.executor config ctx.controls))
        match newOutcome with
        | .error error =>
            pure (h2FailureResult 502 (toString error))
        | .ok standalone => do
            let openOutcome ← captureE
              (liftPolicyE (Standalone.openStream standalone upstreamRequest .streaming))
            match openOutcome with
            | .error error => do
                let _ ← captureE (liftClientE (Standalone.close standalone))
                pure (h2FailureResult 502 (toString error))
            | .ok handle => do
                let headOutcome ← captureE (liftPolicyE (StreamHandle.next? handle))
                match headOutcome with
                | .ok (some (.head response)) =>
                    pure (.streaming (responseHeadOf response) {
                      trailers := ctx.trailers
                      produce := fun sink =>
                        pumpH2 sink handle standalone ctx.trailers none })
                | outcome => do
                    closeUpstreamE handle standalone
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

structure ProxyServer where
  port : Nat
  executor : ProxyExecutor
  task : _root_.Task (Except IO.Error Unit)
  /-- The configured accept bound; `some n` is a bounded route and `none` is unbounded. -/
  connections : Option Nat
  failures : Std.Mutex (Array String)
  stopped : Std.Mutex Bool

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
  let controls ← freshControls executor
  let context : FixtureContext := {
    executor := executor
    upstream := config.upstream
    upstreamHost := config.upstreamHost
    upstreamPort := config.upstreamPort
    trailers := trailers
    controls := controls
    maxBodyBytes := config.maxBodyBytes }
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
            match outcome with
            | .ok () => pure ()
            | .error error => throw error
      catch error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce task
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait task
      throw error
  | .ok address =>
      pure {
        port := portOfAddress address
        executor := executor
        task := task
        connections := config.connections
        failures := failures
        stopped := ← Std.Mutex.new (false : Bool) }

def ProxyServer.failureTexts (server : ProxyServer) : IO (Array String) :=
  server.failures.atomically do pure (← get)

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
    match routeError? with
    | some detail =>
        server.failures.atomically do set ((← get).push detail)
        throw (IO.userError
          s!"the proxy fixture server route failed: {detail}")
    | none => pure ()

end ProxyFixture

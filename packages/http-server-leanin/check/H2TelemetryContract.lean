/-
  H2T: HTTP/2 server telemetry lifecycle and handler-local observations.

  Actor: a check-owned raw HTTP/2 loopback peer driving the public
  `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming`,
  `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline`, and
  `HttpServerLeanin.serveH2SinglePinnedStreaming` routes in process, with check-owned observers,
  route-template resolvers, stream-local factories, handlers, body sources, gates, signals, and
  registers.

  Boundary: the public route entry points, the announced loopback `127.0.0.1` address, the raw
  h2c wire exchange, the route-required `onFailure` callback, and the handler-visible
  `LeanIn.Task.Local`. Nothing inside the routes, the runtime, or the peer harness is reached.
  No external network, model, clock, or file is used.

  Given: each scenario starts one route on its own executor with an ephemeral loopback listener
  and a check-owned telemetry observer; request frames, response bodies, sources, gates, and
  expected lifecycle values are constructed by the check.

  When:
  1. H2T1 sends `GET /items/42` to the group mailbox route with an observer and a route-template
     resolver.
  2. H2T2 sends `POST /items/1` with a padded DATA frame carrying five application octets to the
     group mailbox route and a handler that reads the body to its end.
  3. H2T3 sends `GET /items/7` to the inline group route with a gated two-piece response source.
  4. H2T4 sends `GET /items/9` to the single-pinned route.
  5. H2T5 sends `POST /items/2` with a partial body to a gated handler, `GET /items/4` on sibling
     stream 3, then `RST_STREAM(8)` for stream 1.
  6. H2T6 sends a malformed request-head block without `:method` on stream 1.
  7. H2T7 sends `GET /items/3` to a handler that raises before any response byte.
  8. H2T8 sends `GET /items/42` to the mailbox and inline routes with a `streamLocal` factory
     returning a marker local, and to both routes with `streamLocal := none`.
  9. H2T9 sends `GET /items/8` to a gated handler and then sends a peer GOAWAY while stream 1 is
     active.

  Then:
  1. H2T1 receives status 200 body `ok` and exactly one lifecycle: method `GET`, template
     `/items/{id}`, response 200, zero request bytes, two response bytes, present nonnegative
     duration, and no raw path.
  2. H2T2 receives status 200 body `ok`, the handler observes the five application octets, and
     the one lifecycle reports five request bytes and two response bytes.
  3. H2T3 receives status 200 body `abcdef`; while the source gate holds, no lifecycle is
     reported; after release the one lifecycle reports six response bytes and zero request bytes.
  4. H2T4 receives status 200 body `ok` and one lifecycle with the same option fields as inline
     routes.
  5. H2T5 reports exactly two lifecycles: stream 1 POST as `.failure .reset` with the four
     pre-reset request octets and zero response bytes, and stream 3 GET as response 200 with two
     response bytes; no late frame or second lifecycle follows gate release.
  6. H2T6 writes one GOAWAY, invokes no handler, and reports one lifecycle with method none,
     template none, `.failure .parse`, zero bytes, and present duration.
  7. H2T7 writes only `RST_STREAM(INTERNAL_ERROR)` for stream 1, keeps the existing stream
     failure callback, and reports one `.failure .handler` lifecycle with zero bytes.
  8. H2T8 calls the repository-supplied `streamLocal` factory once with the exact stream id,
     method, and template; the handler observes the marker `traceContext`; with
     `streamLocal := none` the handler observes no marker and the response is unchanged.
  9. H2T9 reports one `.failure .protocol` lifecycle for the active stream with zero response
     bytes and writes the unchanged single GOAWAY before closing; releasing the gate produces no
     second lifecycle.

  Why: the public HTTP/2 routes must report one exact lifecycle per stream with application
  payload bytes and route-measured duration, never expose the raw path, install the caller's
  stream local on mailbox and inline handler execution, and preserve the existing wire and
  callback behavior across normal, bodyful, streamed, refused, reset, handler-failed, and GOAWAY
  exchanges.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-telemetry-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-h2-telemetry-contract'
-/
import Http.H2
import Http.Server
import Http.Telemetry
import HttpServerLeanin
import H2Peer
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Async.TCP
import Std.Sync.Mutex

open Http
open HttpServerLeanin
open H2Peer

namespace H2TelemetryContract

/-! ## Check-owned observation registers -/

/-- The telemetry observer's lifecycle register, safe for mailbox workers and owner-lane calls. -/
structure LifecycleRegister where
  state : Std.Mutex (Array Http.Telemetry.ServerLifecycle)
  cv : Std.Condvar

def LifecycleRegister.new : IO LifecycleRegister := do
  let state ← Std.Mutex.new (#[] : Array Http.Telemetry.ServerLifecycle)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def LifecycleRegister.observer (register : LifecycleRegister) : Http.Telemetry.Observer :=
  { Http.Telemetry.Observer.inert with
    onServerComplete := fun lifecycle => do
      register.state.atomically do
        set ((← get).push lifecycle)
        register.cv.notifyAll }

def LifecycleRegister.snapshot (register : LifecycleRegister) :
    IO (Array Http.Telemetry.ServerLifecycle) :=
  register.state.atomically do pure (← get)

def LifecycleRegister.waitUntil (register : LifecycleRegister)
    (predicate : Array Http.Telemetry.ServerLifecycle → Bool) :
    IO (Array Http.Telemetry.ServerLifecycle) :=
  register.state.atomicallyOnce register.cv
    (pred := do pure (predicate (← get)))
    (k := do pure (← get))

/-- The application route template used by every matching path in this check. -/
def itemsTemplate : Http.Telemetry.RouteTemplate := { text := "/items/{id}" }

def telemetryAuthority : String := "h2.telemetry"

/-- A resolver that returns the application template only for a head matching one of the expected
(method, path) pairs with the check's parsed scheme, authority, and no regular fields. -/
def matchingResolver (expected : Array (Http.Method × String)) :
    Option (Http.H2.Server.RequestHead → Option Http.Telemetry.RouteTemplate) :=
  some fun head =>
    if head.scheme == "http" && head.authority == telemetryAuthority
        && head.headers.isEmpty
        && expected.any (fun pair => head.method == pair.1 && head.path == pair.2) then
      some itemsTemplate
    else none

/-! ## Common lifecycle assertions -/

def checkNoRawPath (label rawPath : String)
    (lifecycle : Http.Telemetry.ServerLifecycle) : IO Bool := do
  let templateNoRaw :=
    match lifecycle.routeTemplate with
    | some template => !(template.text.contains rawPath)
    | none => true
  let reprNoRaw := !(reprStr lifecycle).contains rawPath
  let templateNotRaw :=
    lifecycle.routeTemplate != some ({ text := rawPath } : Http.Telemetry.RouteTemplate)
  if templateNoRaw && reprNoRaw && templateNotRaw then do
    reportPass s!"{label}: the lifecycle and template carry no raw request path"
    pure true
  else do
    reportFailure s!"{label}: the lifecycle and template carry no raw request path"
      s!"raw path {reprStr rawPath} appeared in lifecycle {reprStr lifecycle}"
    pure false

def checkLifecycle (label : String)
    (expectedMethod : Option Http.Method)
    (expectedTemplate : Option Http.Telemetry.RouteTemplate)
    (expectedOutcome : Http.Telemetry.Outcome)
    (expectedBytes : Http.Telemetry.PayloadBytes)
    (lifecycle : Http.Telemetry.ServerLifecycle) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: method" expectedMethod lifecycle.method) && ok
  ok := (← checkEq s!"{label}: route template" expectedTemplate
    lifecycle.routeTemplate) && ok
  ok := (← checkEq s!"{label}: outcome" expectedOutcome lifecycle.outcome) && ok
  ok := (← checkEq s!"{label}: payload bytes" expectedBytes lifecycle.bytes) && ok
  let durationOk : Bool :=
    match lifecycle.durationMs with
    | some value => value >= 0
    | none => false
  ok := (← checkTrue s!"{label}: durationMs is a present nonnegative measurement"
    durationOk) && ok
  pure ok

def checkResponse (label : String) (expectedStatus : Nat) (expectedBody : ByteArray)
    (response : WireResponse) : IO Bool := do
  let mut ok := true
  ok := (← checkStatus s!"{label}: response status {expectedStatus}"
    expectedStatus response) && ok
  ok := (← checkBody s!"{label}: response body" expectedBody response) && ok
  pure ok

def checkFramesEq (label : String) (expected actual : Array Frame) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

def checkSingleLifecycle (label : String)
    (lifecycles : Array Http.Telemetry.ServerLifecycle)
    (expectedMethod : Option Http.Method)
    (expectedTemplate : Option Http.Telemetry.RouteTemplate)
    (expectedOutcome : Http.Telemetry.Outcome)
    (expectedBytes : Http.Telemetry.PayloadBytes)
    (rawPath : String) : IO Bool := do
  let countOk ← checkEq s!"{label}: exactly one lifecycle is reported"
    1 lifecycles.size
  match lifecycles[0]? with
  | some lifecycle =>
      if lifecycles.size == 1 then do
        let mut ok := countOk
        ok := (← checkLifecycle label expectedMethod expectedTemplate expectedOutcome
          expectedBytes lifecycle) && ok
        ok := (← checkNoRawPath label rawPath lifecycle) && ok
        pure ok
      else
        pure false
  | none => pure false

/-! ## Error and route outcome helpers -/

def describeErrorText : IO.Error → String
  | .userError message => message
  | other => toString other

def describePinnedFailure : LeanIn.Runtime.PinnedServeFailure → String
  | .refused refusal =>
      match refusal with
      | .nonOwner => ".refused .nonOwner"
      | .unregisteredThread => ".refused .unregisteredThread"
      | .stoppedLane => ".refused .stoppedLane"
  | .failed cause => s!".failed ({describeErrorText cause})"

def checkRouteOutcomeOk (label : String)
    (outcome? : Option (Except IO.Error Unit)) : IO Bool :=
  match outcome? with
  | some (.ok ()) => do
      reportPass label
      pure true
  | some (.error error) => do
      reportFailure label s!"observed .error ({describeErrorText error})"
      pure false
  | none => do
      reportFailure label "no route outcome was recorded"
      pure false

def checkPinnedRouteOk (label : String)
    (outcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)) : IO Bool :=
  match outcome? with
  | some (.ok ()) => do
      reportPass label
      pure true
  | some (.error failure) => do
      reportFailure label s!"observed .error ({describePinnedFailure failure})"
      pure false
  | none => do
      reportFailure label "no route outcome was recorded"
      pure false

/-! ## Public route runners for the inline and single-pinned shapes -/

structure InlineRouteRun (α : Type) where
  clientResult : Except IO.Error α
  announced? : Option Std.Net.SocketAddress
  routeOutcome? : Option (Except IO.Error Unit)

def withH2InlineRoute {α : Type} (connections : Nat)
    (handler : H2StreamingHandler Unit)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (InlineRouteRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        try
          serveH2CarrierGroupPinnedStreamingInline executor () 1 (LeanIn.Runtime.loopback 0)
            handler onFailure options
            (count? := some connections)
            (announce := fun address _ => do
              announcedRef.set (some address)
              Announce.publish announce address)
        catch error =>
          routeOutcomeRef.set (some (.error error))
          throw error
      routeOutcomeRef.set (some outcome)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      let announced? ← announcedRef.get
      let routeOutcome? ← routeOutcomeRef.get
      pure { clientResult := .error error, announced? := announced?,
             routeOutcome? := routeOutcome? }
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
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      let routeOutcome? ← match ← routeOutcomeRef.get with
        | some recorded => pure (some recorded)
        | none => pure (some (.error
            (.userError "the H2 inline route task ended without publishing an outcome")))
      LeanIn.Runtime.Io.stop
      let announced? ← announcedRef.get
      pure { clientResult := outcome, announced? := announced?,
             routeOutcome? := routeOutcome? }

structure SingleRouteRun (α : Type) where
  clientResult : Except IO.Error α
  routeOutcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)
  announced? : Option Std.Net.SocketAddress

def withH2SinglePinnedRoute {α : Type} (connections : Nat)
    (handler : H2StreamingHandler Unit)
    (options : H2InlineOptions := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (SingleRouteRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let result ← LeanIn.Runtime.withCarrierLoop fun loop =>
          serveH2SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0) handler
            (fun _ => pure ()) options
            (count? := some connections)
            (announce := fun address _ => do
              announcedRef.set (some address)
              Announce.publish announce address)
        routeOutcomeRef.set (some result)
        match result with
        | .ok () => pure ()
        | .error failure => throw (IO.userError (describePinnedFailure failure))
      catch error =>
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      let announced? ← announcedRef.get
      let routeOutcome? ← routeOutcomeRef.get
      pure { clientResult := .error error, routeOutcome? := routeOutcome?,
             announced? := announced? }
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
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      LeanIn.Runtime.Io.stop
      let announced? ← announcedRef.get
      let routeOutcome? ← routeOutcomeRef.get
      pure { clientResult := outcome, routeOutcome? := routeOutcome?,
             announced? := announced? }

/-! ## Wire helpers -/

partial def drainAllFrames (peer : PeerClient) (acc : Array Frame := #[]) :
    LeanIn.Task.EAsync IO.Error (Array Frame) := do
  match ← PeerClient.nextFrame? peer with
  | none => pure acc
  | some frame => drainAllFrames peer (acc.push frame)

partial def readBodyBytes (body : H2BodyReader) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut out := ByteArray.empty
  let mut done := false
  while !done do
    match ← body.next with
    | .piece _ bytes endStream => do
        out := out ++ bytes
        if endStream then done := true
    | .trailers _ => done := true
    | .end => done := true
    | .error detail => throw (IO.userError detail)
  pure out

def responseWithSource (status : Nat) (source : Http.BodySource) : Http.Server.Response :=
  { status := { code := status }, headers := #[], body := some source }

/-! ## H2T1 — normal GET on the group mailbox route -/

def s1Request : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/42" }

def s1Client (port : Nat) : LeanIn.Task.EAsync IO.Error WireResponse := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s1Request.frame true]
  let response ← readResponse peer 1
  peer.close
  pure response

def runS1 : IO Bool := do
  let lifecycleReg ← LifecycleRegister.new
  let options : H2Options :=
    { telemetry := LifecycleRegister.observer lifecycleReg
      routeTemplate := matchingResolver #[ (.get, "/items/42") ] }
  let handler : H2StreamingHandler Unit :=
    fun _ _ => pure (responseOf 200 "ok".toUTF8)
  match ← withH2Route 1 handler options s1Client with
  | .error error => do
      reportFailure "H2T1 normal GET: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok response => do
      let lifecycles ← lifecycleReg.snapshot
      let mut ok := true
      ok := (← checkResponse "H2T1 normal GET" 200 "ok".toUTF8 response) && ok
      ok := (← checkSingleLifecycle "H2T1 normal GET" lifecycles
        (some .get) (some itemsTemplate) (.response { code := 200 })
        { requestBytes := 0, responseBytes := 2 } "/items/42") && ok
      pure ok

/-! ## H2T2 — bodyful POST with padded DATA on the group mailbox route -/

def s2Request : RequestSpec :=
  { streamId := 1, method := "POST", scheme := "http", authority := telemetryAuthority,
    path := "/items/1" }

def s2ApplicationBody : ByteArray := "12345".toUTF8

structure ReadBodyRecord where
  streamId : UInt32 := 0
  body : ByteArray := ByteArray.empty
  seen : Bool := false

def s2Handler (register : Std.Mutex ReadBodyRecord) : H2StreamingHandler Unit :=
  fun _ request => do
    let body ← readBodyBytes request.body
    eio (register.atomically do
      set ({ streamId := request.streamId, body := body, seen := true } :
        ReadBodyRecord))
    pure (responseOf 200 "ok".toUTF8)

def s2Client (port : Nat) : LeanIn.Task.EAsync IO.Error WireResponse := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames
    #[s2Request.frame false, dataFrame 1 s2ApplicationBody true (some 3)]
  let response ← readResponse peer 1
  peer.close
  pure response

def runS2 : IO Bool := do
  let lifecycleReg ← LifecycleRegister.new
  let bodyRegister ← Std.Mutex.new ({} : ReadBodyRecord)
  let options : H2Options :=
    { telemetry := LifecycleRegister.observer lifecycleReg
      routeTemplate := matchingResolver #[ (.post, "/items/1") ] }
  match ← withH2Route 1 (s2Handler bodyRegister) options s2Client with
  | .error error => do
      reportFailure "H2T2 bodyful POST: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok response => do
      let lifecycles ← lifecycleReg.snapshot
      let bodyRecord ← bodyRegister.atomically do pure (← get)
      let mut ok := true
      ok := (← checkResponse "H2T2 bodyful POST" 200 "ok".toUTF8 response) && ok
      ok := (← checkTrue "H2T2 bodyful POST: the handler read the request body"
        (bodyRecord.seen && bodyRecord.streamId == 1)) && ok
      ok := (← checkEqBytes "H2T2 bodyful POST: the handler read only application octets, excluding padding"
        s2ApplicationBody bodyRecord.body) && ok
      ok := (← checkSingleLifecycle "H2T2 bodyful POST" lifecycles
        (some .post) (some itemsTemplate) (.response { code := 200 })
        { requestBytes := 5, responseBytes := 2 } "/items/1") && ok
      pure ok

/-! ## H2T3 — gated streamed inline response with no early lifecycle -/

structure SourceGate where
  state : Std.Mutex Bool
  cv : Std.Condvar
  entered : Gate

def SourceGate.new : IO SourceGate := do
  pure { state := ← Std.Mutex.new false, cv := ← Std.Condvar.new,
         entered := ← Gate.new }

def SourceGate.release (gate : SourceGate) : IO Unit := do
  gate.state.atomically do
    set true
    gate.cv.notifyAll

def SourceGate.wait (gate : SourceGate) : IO Unit := do
  Gate.release gate.entered
  gate.state.atomicallyOnce gate.cv
    (pred := do pure (← get))
    (k := pure ())

def s3Request : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/7" }

def s3Source (gate : SourceGate) : Http.BodySource :=
  { length := none
    openReader := do
      let step ← IO.mkRef (0 : Nat)
      pure
        { next := do
            let index ← step.get
            step.set (index + 1)
            match index with
            | 0 => do
                SourceGate.wait gate
                pure (.piece "abc".toUTF8)
            | 1 => pure (.piece "def".toUTF8)
            | _ => pure .end } }

structure S3Observations where
  earlyLifecycleCount : Nat
  response : WireResponse

def s3Client (gate : SourceGate) (lifecycleReg : LifecycleRegister) (port : Nat) :
    LeanIn.Task.EAsync IO.Error S3Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s3Request.frame true]
  Gate.wait gate.entered
  let earlyLifecycles ← eio (LifecycleRegister.snapshot lifecycleReg)
  eio (SourceGate.release gate)
  let response ← readResponse peer 1
  peer.close
  pure { earlyLifecycleCount := earlyLifecycles.size, response := response }

def runS3 : IO Bool := do
  let lifecycleReg ← LifecycleRegister.new
  let gate ← SourceGate.new
  let options : H2InlineOptions :=
    { telemetry := LifecycleRegister.observer lifecycleReg
      routeTemplate := matchingResolver #[ (.get, "/items/7") ] }
  let handler : H2StreamingHandler Unit :=
    fun _ _ => pure (responseWithSource 200 (s3Source gate))
  match ← withH2InlineRoute 1 handler (fun _ => pure ()) options
      (s3Client gate lifecycleReg) with
  | { clientResult := .error error, .. } => do
      reportFailure "H2T3 streamed inline response: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | { clientResult := .ok observed, routeOutcome? := outcome?, .. } => do
      let lifecycles ← lifecycleReg.snapshot
      let mut ok := true
      ok := (← checkRouteOutcomeOk "H2T3 streamed inline response: route outcome"
        outcome?) && ok
      ok := (← checkEq "H2T3 streamed inline response: no lifecycle before the source completes"
        0 observed.earlyLifecycleCount) && ok
      ok := (← checkResponse "H2T3 streamed inline response" 200 "abcdef".toUTF8
        observed.response) && ok
      ok := (← checkSingleLifecycle "H2T3 streamed inline response" lifecycles
        (some .get) (some itemsTemplate) (.response { code := 200 })
        { requestBytes := 0, responseBytes := 6 } "/items/7") && ok
      pure ok

/-! ## H2T4 — normal GET on the single-pinned route -/

def s4Request : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/9" }

def s4Client (port : Nat) : LeanIn.Task.EAsync IO.Error WireResponse := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s4Request.frame true]
  let response ← readResponse peer 1
  peer.close
  pure response

def runS4 : IO Bool := do
  let lifecycleReg ← LifecycleRegister.new
  let options : H2InlineOptions :=
    { telemetry := LifecycleRegister.observer lifecycleReg
      routeTemplate := matchingResolver #[ (.get, "/items/9") ] }
  let handler : H2StreamingHandler Unit :=
    fun _ _ => pure (responseOf 200 "ok".toUTF8)
  let run ← withH2SinglePinnedRoute 1 handler options s4Client
  match run.clientResult with
  | .error error => do
      reportFailure "H2T4 single-pinned GET: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok response => do
      let lifecycles ← lifecycleReg.snapshot
      let mut ok := true
      ok := (← checkPinnedRouteOk "H2T4 single-pinned GET: route outcome"
        run.routeOutcome?) && ok
      ok := (← checkResponse "H2T4 single-pinned GET" 200 "ok".toUTF8 response) && ok
      ok := (← checkSingleLifecycle "H2T4 single-pinned GET" lifecycles
        (some .get) (some itemsTemplate) (.response { code := 200 })
        { requestBytes := 0, responseBytes := 2 } "/items/9") && ok
      pure ok

/-! ## H2T5 — peer reset of a gated bodyful stream with a sibling -/

def s5Request1 : RequestSpec :=
  { streamId := 1, method := "POST", scheme := "http", authority := telemetryAuthority,
    path := "/items/2" }

def s5Request3 : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/4" }

def s5PartialBody : ByteArray := "abcd".toUTF8

def s5Handler (gate : Gate) (entered : Signal UInt32) (done : Signal UInt32) :
    H2StreamingHandler Unit :=
  fun _ request => do
    if request.streamId == 1 then do
      Signal.send entered 1
      Gate.wait gate
      Signal.send done 1
      pure (responseOf 200 "late".toUTF8)
    else
      pure (responseOf 200 "ok".toUTF8)

structure S5Observations where
  siblingResponse : WireResponse

def s5Client (gate : Gate) (entered : Signal UInt32) (done : Signal UInt32)
    (lifecycleReg : LifecycleRegister) (port : Nat) :
    LeanIn.Task.EAsync IO.Error S5Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames
    #[s5Request1.frame false, dataFrame 1 s5PartialBody false]
  let _ ← Signal.await entered
  peer.sendFrames #[s5Request3.frame true]
  let siblingResponse ← readResponse peer 3
  peer.sendFrames #[rstStreamFrame 1 8]
  let _ ← eio (LifecycleRegister.waitUntil lifecycleReg fun lifecycles =>
    lifecycles.any fun lifecycle =>
      lifecycle.method == some .post && lifecycle.outcome == .failure .reset)
  eio (Gate.release gate)
  let _ ← Signal.await done
  peer.close
  pure { siblingResponse := siblingResponse }

def runS5 : IO Bool := do
  let lifecycleReg ← LifecycleRegister.new
  let gate ← Gate.new
  let entered ← Signal.new UInt32
  let done ← Signal.new UInt32
  let options : H2Options :=
    { telemetry := LifecycleRegister.observer lifecycleReg
      routeTemplate := matchingResolver
        #[ (.post, "/items/2"), (.get, "/items/4") ] }
  match ← withH2Route 1 (s5Handler gate entered done) options
      (s5Client gate entered done lifecycleReg) with
  | .error error => do
      reportFailure "H2T5 peer reset with sibling: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let lifecycles ← lifecycleReg.snapshot
      let mut ok := true
      ok := (← checkResponse "H2T5 peer reset with sibling: sibling stream"
        200 "ok".toUTF8 observed.siblingResponse) && ok
      ok := (← checkEq "H2T5 peer reset with sibling: exactly two lifecycles are reported"
        2 lifecycles.size) && ok
      let postLifecycles := lifecycles.filter fun lifecycle =>
        lifecycle.method == some .post
      let getLifecycles := lifecycles.filter fun lifecycle =>
        lifecycle.method == some .get
      ok := (← checkSingleLifecycle "H2T5 peer reset with sibling: stream 1 POST"
        postLifecycles (some .post) (some itemsTemplate) (.failure .reset)
        { requestBytes := 4, responseBytes := 0 } "/items/2") && ok
      ok := (← checkSingleLifecycle "H2T5 peer reset with sibling: stream 3 GET"
        getLifecycles (some .get) (some itemsTemplate) (.response { code := 200 })
        { requestBytes := 0, responseBytes := 2 } "/items/4") && ok
      pure ok

/-! ## H2T6 — malformed request head parse refusal -/

def s6MalformedFields : Array Http.H2.Codec.Hpack.HeaderField :=
  #[headerField ":scheme" "http", headerField ":authority" telemetryAuthority,
    headerField ":path" "/items/6"]

def s6MalformedFrame : Frame := headersFrame 1 s6MalformedFields true

structure S6Observations where
  frames : Array Frame

def s6Client (port : Nat) : LeanIn.Task.EAsync IO.Error S6Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s6MalformedFrame]
  let frames ← drainAllFrames peer #[]
  try peer.close catch _ => pure ()
  pure { frames := frames }

def s6Handler (calls : Std.Mutex Nat) : H2StreamingHandler Unit :=
  fun _ _ => do
    eio (calls.atomically do set ((← get) + 1))
    pure (responseOf 200 "ok".toUTF8)

def runS6 : IO Bool := do
  let lifecycleReg ← LifecycleRegister.new
  let calls ← Std.Mutex.new (0 : Nat)
  let options : H2Options :=
    { telemetry := LifecycleRegister.observer lifecycleReg
      routeTemplate := some fun _ => some itemsTemplate }
  match ← withH2Route 1 (s6Handler calls) options s6Client with
  | .error error => do
      reportFailure "H2T6 parse refusal: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let lifecycles ← lifecycleReg.snapshot
      let callCount ← calls.atomically do pure (← get)
      let mut ok := true
      ok := (← checkEq "H2T6 parse refusal: the handler is never invoked"
        0 callCount) && ok
      let goAways := observed.frames.filter fun frame =>
        frame.frameType == .goAway
      ok := (← checkEq "H2T6 parse refusal: the server writes one GOAWAY"
        1 goAways.size) && ok
      let lastType := observed.frames.toList.getLast?.map fun frame => frame.frameType
      ok := (← checkTrue "H2T6 parse refusal: the GOAWAY is the last frame before close"
        (goAways.size == 1 && lastType == some .goAway)) && ok
      let stream1Frames := streamFramesFor observed.frames 1
      let responseFrames := stream1Frames.filter fun frame =>
        frame.frameType == .headers || frame.frameType == .data
      ok := (← checkEq
        "H2T6 parse refusal: no HEADERS or DATA response bytes are written for stream 1"
        0 responseFrames.size) && ok
      ok := (← checkEq "H2T6 parse refusal: exactly one lifecycle is reported"
        1 lifecycles.size) && ok
      match lifecycles[0]? with
      | some lifecycle =>
          if lifecycles.size == 1 then do
            ok := (← checkLifecycle "H2T6 parse refusal" none none
              (.failure .parse) { requestBytes := 0, responseBytes := 0 } lifecycle) && ok
          else
            ok := false
      | none => ok := false
      pure ok

/-! ## H2T7 — handler failure before any response byte -/

def s7Request : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/3" }

def s7FailureMessage : String := "scripted handler failure before any response byte"

def s7FailureError : IO.Error := IO.userError s7FailureMessage

structure S7Observations where
  frames : Array Frame

def s7Client (port : Nat) : LeanIn.Task.EAsync IO.Error S7Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s7Request.frame true]
  let _failureFrame ← peer.nextFrame
  let frames ← eio peer.log.get
  peer.close
  pure { frames := frames }

def s7Handler : H2StreamingHandler Unit :=
  fun _ _ => do
    throw s7FailureError

def runS7 : IO Bool := do
  let lifecycleReg ← LifecycleRegister.new
  let failuresRegister ← Std.Mutex.new (#[] : Array FailureObservation)
  let options : H2Options :=
    { telemetry := LifecycleRegister.observer lifecycleReg
      routeTemplate := matchingResolver #[ (.get, "/items/3") ] }
  match ← withH2RouteObservingFailures 1 s7Handler failuresRegister options s7Client with
  | .error error => do
      reportFailure "H2T7 handler failure: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let lifecycles ← lifecycleReg.snapshot
      let failures ← snapshotFailures failuresRegister
      let mut ok := true
      let stream1Frames := streamFramesFor observed.frames 1
      ok := (← checkFramesEq
        "H2T7 handler failure: stream 1's only wire frame is RST_STREAM(INTERNAL_ERROR)"
        #[rstStreamFrame 1 2] stream1Frames) && ok
      let responseFrames := stream1Frames.filter fun frame =>
        frame.frameType == .headers || frame.frameType == .data
      ok := (← checkEq
        "H2T7 handler failure: no response HEADERS or DATA is written for stream 1"
        0 responseFrames.size) && ok
      let streamFailures := failures.filterMap fun failure =>
        match failure with
        | .stream streamId detail => some (FailureObservation.stream streamId detail)
        | .connection _ => none
      ok := (← checkEq
        "H2T7 handler failure: onFailure still reports the stream failure"
        #[FailureObservation.stream 1 (toString s7FailureError)]
        streamFailures) && ok
      ok := (← checkSingleLifecycle "H2T7 handler failure" lifecycles
        (some .get) (some itemsTemplate) (.failure .handler)
        { requestBytes := 0, responseBytes := 0 } "/items/3") && ok
      pure ok

/-! ## H2T8 — handler-visible stream local on mailbox and inline routes -/

def markerTraceContext : LeanIn.TraceContext :=
  { traceIdHi := 0x1122334455667788
    traceIdLo := 0x99aabbccddeeff00
    spanId := 0x0102030405060708
    flags := 1
    traceState := "h2-telemetry" }

def markerLocal : LeanIn.Task.Local :=
  { requestId := 4242, trace := "h2-telemetry-marker",
    traceContext := markerTraceContext }

structure FactoryRegister where
  state : Std.Mutex (Array H2StreamTelemetry)

def FactoryRegister.new : IO FactoryRegister := do
  let state ← Std.Mutex.new (#[] : Array H2StreamTelemetry)
  pure { state := state }

def FactoryRegister.record (register : FactoryRegister)
    (telemetry : H2StreamTelemetry) : IO Unit :=
  register.state.atomically do
    set ((← get).push telemetry)

def FactoryRegister.snapshot (register : FactoryRegister) :
    IO (Array H2StreamTelemetry) :=
  register.state.atomically do pure (← get)

def recordingLocalFactory (register : FactoryRegister) :
    H2StreamTelemetry → IO (Option LeanIn.Task.Local) :=
  fun telemetry => do
    FactoryRegister.record register telemetry
    pure (some markerLocal)

structure LocalObservation where
  streamId : UInt32
  requestId : Nat
  trace : String
  traceContext : LeanIn.TraceContext
  deriving Repr, BEq

def s8Handler (register : Std.Mutex (Array LocalObservation)) :
    H2StreamingHandler Unit :=
  fun _ request => do
    let localContext ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    eio (register.atomically do
      set ((← get).push
        { streamId := request.streamId, requestId := localContext.requestId,
          trace := localContext.trace, traceContext := localContext.traceContext }))
    pure (responseOf 200 "ok".toUTF8)

def s8Request : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/42" }

def s8Client (port : Nat) : LeanIn.Task.EAsync IO.Error WireResponse := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s8Request.frame true]
  let response ← readResponse peer 1
  peer.close
  pure response

def checkLocalObservation (label : String)
    (observations : Array LocalObservation) (expectMarker : Bool) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: one handler local observation" 1 observations.size) && ok
  match observations[0]? with
  | some observation =>
      if observations.size == 1 then do
        ok := (← checkEq s!"{label}: handler stream id" 1 observation.streamId) && ok
        if expectMarker then do
          ok := (← checkEq s!"{label}: handler requestId equals the installed local"
            markerLocal.requestId observation.requestId) && ok
          ok := (← checkEq s!"{label}: handler trace equals the installed local"
            markerLocal.trace observation.trace) && ok
          ok := (← checkEq s!"{label}: handler Task.Local.traceContext equals the marker"
            markerTraceContext observation.traceContext) && ok
        else do
          ok := (← checkTrue s!"{label}: handler observes no check marker"
            (observation.traceContext != markerTraceContext
              && observation.traceContext.spanId != markerTraceContext.spanId)) && ok
      else
        ok := false
  | none => ok := false
  pure ok

def runS8Mailbox (supplyFactory : Bool) : IO Bool := do
  let label :=
    if supplyFactory then "H2T8 mailbox handler-local"
    else "H2T8 mailbox streamLocal-none control"
  let lifecycleReg ← LifecycleRegister.new
  let localRegister ← Std.Mutex.new (#[] : Array LocalObservation)
  let factoryRegister ← FactoryRegister.new
  let options : H2Options :=
    { telemetry := LifecycleRegister.observer lifecycleReg
      routeTemplate := matchingResolver #[ (.get, "/items/42") ]
      streamLocal :=
        if supplyFactory then some (recordingLocalFactory factoryRegister) else none }
  match ← withH2Route 1 (s8Handler localRegister) options s8Client with
  | .error error => do
      reportFailure s!"{label}: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok response => do
      let lifecycles ← lifecycleReg.snapshot
      let observations ← localRegister.atomically do pure (← get)
      let factoryCalls ← factoryRegister.snapshot
      let mut ok := true
      ok := (← checkResponse label 200 "ok".toUTF8 response) && ok
      ok := (← checkLocalObservation label observations supplyFactory) && ok
      if supplyFactory then do
        ok := (← checkEq s!"{label}: streamLocal factory is called once with the stream telemetry"
          #[{ streamId := 1, method := .get, routeTemplate := some itemsTemplate }]
          factoryCalls) && ok
      ok := (← checkSingleLifecycle label lifecycles
        (some .get) (some itemsTemplate) (.response { code := 200 })
        { requestBytes := 0, responseBytes := 2 } "/items/42") && ok
      pure ok

def runS8Inline (supplyFactory : Bool) : IO Bool := do
  let label :=
    if supplyFactory then "H2T8 inline handler-local"
    else "H2T8 inline streamLocal-none control"
  let lifecycleReg ← LifecycleRegister.new
  let localRegister ← Std.Mutex.new (#[] : Array LocalObservation)
  let factoryRegister ← FactoryRegister.new
  let options : H2InlineOptions :=
    { telemetry := LifecycleRegister.observer lifecycleReg
      routeTemplate := matchingResolver #[ (.get, "/items/42") ]
      streamLocal :=
        if supplyFactory then some (recordingLocalFactory factoryRegister) else none }
  match ← withH2InlineRoute 1 (s8Handler localRegister) (fun _ => pure ()) options s8Client with
  | { clientResult := .error error, .. } => do
      reportFailure s!"{label}: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | { clientResult := .ok response, routeOutcome? := outcome?, .. } => do
      let lifecycles ← lifecycleReg.snapshot
      let observations ← localRegister.atomically do pure (← get)
      let factoryCalls ← factoryRegister.snapshot
      let mut ok := true
      ok := (← checkRouteOutcomeOk s!"{label}: route outcome" outcome?) && ok
      ok := (← checkResponse label 200 "ok".toUTF8 response) && ok
      ok := (← checkLocalObservation label observations supplyFactory) && ok
      if supplyFactory then do
        ok := (← checkEq s!"{label}: streamLocal factory is called once with the stream telemetry"
          #[{ streamId := 1, method := .get, routeTemplate := some itemsTemplate }]
          factoryCalls) && ok
      ok := (← checkSingleLifecycle label lifecycles
        (some .get) (some itemsTemplate) (.response { code := 200 })
        { requestBytes := 0, responseBytes := 2 } "/items/42") && ok
      pure ok

def runS8 : IO Bool := do
  let mailboxLocal ← runS8Mailbox true
  let inlineLocal ← runS8Inline true
  let mailboxControl ← runS8Mailbox false
  let inlineControl ← runS8Inline false
  pure (mailboxLocal && inlineLocal && mailboxControl && inlineControl)

/-! ## H2T9 — peer GOAWAY while a stream is active -/

def s9Request : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/8" }

def s9GoAwayFrame : Frame :=
  { frameType := .goAway, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := u32Bytes 1 ++ u32Bytes 0 }

def s9Handler (gate : Gate) (entered : Signal UInt32) (done : Signal UInt32) :
    H2StreamingHandler Unit :=
  fun _ _ => do
    Signal.send entered 1
    Gate.wait gate
    Signal.send done 1
    pure (responseOf 200 "late".toUTF8)

structure S9Observations where
  framesAfterGoAway : Array Frame

def s9Client (gate : Gate) (entered : Signal UInt32) (done : Signal UInt32)
    (lifecycleReg : LifecycleRegister) (port : Nat) :
    LeanIn.Task.EAsync IO.Error S9Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s9Request.frame true]
  let _ ← Signal.await entered
  let goAwayIndex ← PeerClient.logSize peer
  peer.sendFrames #[s9GoAwayFrame]
  let _ ← drainAllFrames peer #[]
  let framesAfterGoAway ← PeerClient.framesSentSince peer goAwayIndex
  let _ ← eio (LifecycleRegister.waitUntil lifecycleReg fun lifecycles =>
    lifecycles.any fun lifecycle =>
      lifecycle.outcome == .failure .protocol)
  eio (Gate.release gate)
  let _ ← Signal.await done
  try peer.close catch _ => pure ()
  pure { framesAfterGoAway := framesAfterGoAway }

def runS9 : IO Bool := do
  let lifecycleReg ← LifecycleRegister.new
  let gate ← Gate.new
  let entered ← Signal.new UInt32
  let done ← Signal.new UInt32
  let options : H2Options :=
    { telemetry := LifecycleRegister.observer lifecycleReg
      routeTemplate := matchingResolver #[ (.get, "/items/8") ] }
  match ← withH2Route 1 (s9Handler gate entered done) options
      (s9Client gate entered done lifecycleReg) with
  | .error error => do
      reportFailure "H2T9 peer GOAWAY: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let lifecycles ← lifecycleReg.snapshot
      let mut ok := true
      ok := (← checkSingleLifecycle "H2T9 peer GOAWAY" lifecycles
        (some .get) (some itemsTemplate) (.failure .protocol)
        { requestBytes := 0, responseBytes := 0 } "/items/8") && ok
      ok := (← checkEq "H2T9 peer GOAWAY: one server GOAWAY is written"
        1 (observed.framesAfterGoAway.filter fun frame =>
          frame.frameType == .goAway).size) && ok
      ok := (← checkFramesEq "H2T9 peer GOAWAY: the server GOAWAY carries the existing zero code and last stream 1"
        #[s9GoAwayFrame]
        (observed.framesAfterGoAway.filter fun frame =>
          frame.frameType == .goAway)) && ok
      let postGoAwayStreamFrames := (observed.framesAfterGoAway.filter fun frame =>
        frame.streamId == 1 && (frame.frameType == .headers || frame.frameType == .data))
      ok := (← checkEq "H2T9 peer GOAWAY: no late response frame for stream 1"
        0 postGoAwayStreamFrames.size) && ok
      pure ok

/-! ## Entry point -/

def run : IO Bool := do
  let h2t1 ← runS1
  let h2t2 ← runS2
  let h2t3 ← runS3
  let h2t4 ← runS4
  let h2t5 ← runS5
  let h2t6 ← runS6
  let h2t7 ← runS7
  let h2t8 ← runS8
  let h2t9 ← runS9
  pure (h2t1 && h2t2 && h2t3 && h2t4 && h2t5 && h2t6 && h2t7 && h2t8 && h2t9)

end H2TelemetryContract

open H2TelemetryContract

def main : IO UInt32 := do
  let passed ← run
  if passed then do
    IO.println "H2 telemetry check: all assertions passed"
    pure 0
  else do
    IO.println "H2 telemetry check: at least one assertion failed"
    pure 1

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

/-! ## H2S — start/complete telemetry seam (Slice 1) -/

structure StartRegister where
  state : Std.Mutex (Array H2ServerStart)

def StartRegister.new : IO StartRegister := do
  pure { state := ← Std.Mutex.new (#[] : Array H2ServerStart) }

def StartRegister.record (register : StartRegister) (start : H2ServerStart) : IO Unit :=
  register.state.atomically do set ((← get).push start)

def StartRegister.snapshot (register : StartRegister) : IO (Array H2ServerStart) :=
  register.state.atomically do pure (← get)

structure CompleteRegister where
  state : Std.Mutex (Array H2ServerComplete)
  cv : Std.Condvar

def CompleteRegister.new : IO CompleteRegister := do
  pure { state := ← Std.Mutex.new (#[] : Array H2ServerComplete),
         cv := ← Std.Condvar.new }

def CompleteRegister.record (register : CompleteRegister)
    (complete : H2ServerComplete) : IO Unit :=
  register.state.atomically do
    set ((← get).push complete)
    register.cv.notifyAll

def CompleteRegister.snapshot (register : CompleteRegister) :
    IO (Array H2ServerComplete) :=
  register.state.atomically do pure (← get)

def CompleteRegister.waitUntil (register : CompleteRegister)
    (predicate : Array H2ServerComplete → Bool) : IO (Array H2ServerComplete) :=
  register.state.atomicallyOnce register.cv
    (pred := do pure (predicate (← get)))
    (k := do pure (← get))

structure EventLog where
  state : Std.Mutex (Array String)

def EventLog.new : IO EventLog := do
  pure { state := ← Std.Mutex.new (#[] : Array String) }

def EventLog.record (log : EventLog) (event : String) : IO Unit :=
  log.state.atomically do set ((← get).push event)

def EventLog.snapshot (log : EventLog) : IO (Array String) :=
  log.state.atomically do pure (← get)

def eventsForStream (events : Array String) (streamId : UInt32) : Array String :=
  events.filter fun event => event.endsWith s!":{streamId}"

def makeLocal (salt : Nat) (label : String) : LeanIn.Task.Local :=
  { requestId := salt
    trace := label
    traceContext :=
      { traceIdHi := 0x1111000000000000
        traceIdLo := 0x2222000000000000 + UInt64.ofNat salt
        spanId := 0x3333000000000000 + UInt64.ofNat salt
        flags := 1
        traceState := label } }

def localForStart (base : Nat) (start : H2ServerStart) : LeanIn.Task.Local :=
  makeLocal (base + start.streamId.toNat) s!"h2s-{base}-{start.streamId}"

def localEq (a b : LeanIn.Task.Local) : Bool :=
  a.requestId == b.requestId && a.trace == b.trace
    && a.traceContext == b.traceContext

def checkLocalEquals (label : String) (expected actual : LeanIn.Task.Local) : IO Bool :=
  checkTrue label (localEq expected actual)

def checkLocalObservationMatches (label : String) (expected : LeanIn.Task.Local)
    (observation : LocalObservation) : IO Bool :=
  let actual : LeanIn.Task.Local :=
    { requestId := observation.requestId, trace := observation.trace,
      traceContext := observation.traceContext }
  checkLocalEquals label expected actual

def newResolver (expected : Array (Http.Method × String)) :
    Option (Http.H2.Server.RequestHead → Option Http.Telemetry.RouteTemplate) :=
  some fun head =>
    if head.scheme == "http" && head.authority == telemetryAuthority
        && expected.any (fun pair => head.method == pair.1 && head.path == pair.2) then
      some itemsTemplate
    else none

def simpleRequestClient (request : RequestSpec) (port : Nat) :
    LeanIn.Task.EAsync IO.Error WireResponse := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[request.frame true]
  let response ← readResponse peer request.streamId
  peer.close
  pure response

def twoRequestClient (first second : RequestSpec) (port : Nat) :
    LeanIn.Task.EAsync IO.Error (WireResponse × WireResponse) := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[first.frame true]
  let response1 ← readResponse peer first.streamId
  peer.sendFrames #[second.frame true]
  let response2 ← readResponse peer second.streamId
  peer.close
  pure (response1, response2)

def checkStartNoRaw (label raw : String) (start : H2ServerStart)
    (complete : H2ServerComplete) : IO Bool := do
  let startNoRaw := !(reprStr start).contains raw
  let completeNoRaw := !(reprStr complete).contains raw
  let lifecycleNoRaw := !(reprStr complete.lifecycle).contains raw
  let templateNoRaw :=
    match start.routeTemplate? with
    | some template => !(template.text.contains raw)
    | none => true
  checkTrue label (startNoRaw && completeNoRaw && lifecycleNoRaw && templateNoRaw)

def findStart? (starts : Array H2ServerStart) (streamId : UInt32) :
    Option H2ServerStart :=
  starts.findSome? fun start => if start.streamId == streamId then some start else none

def findComplete? (completes : Array H2ServerComplete) (streamId : UInt32) :
    Option H2ServerComplete :=
  completes.findSome? fun complete =>
    if complete.start.streamId == streamId then some complete else none

def outcomeIsFailure : Http.Telemetry.Outcome → Bool
  | .failure _ => true
  | _ => false

def failureDetailTexts (failures : Array FailureObservation) : Array String :=
  failures.map fun failure =>
    match failure with
    | .stream _ detail => detail
    | .connection detail => detail

def errorsContain (needle : String) (failures : Array FailureObservation)
    (routeError? : Option String) : Bool :=
  (failureDetailTexts failures).any (fun detail => detail.contains needle)
    || match routeError? with
       | some detail => detail.contains needle
       | none => false

def withH2RouteTask {α : Type} (connections : Nat)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (serve : LeanIn.Runtime.Executor 256 → Std.Net.SocketAddress →
      (Std.Net.SocketAddress → IO Unit) → IO (Except IO.Error Unit)) :
    IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let outcome ← serve executor (LeanIn.Runtime.loopback 0)
        (fun address => Announce.publish announce address)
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

def withH2InlineRouteExposed {α : Type} (connections : Nat)
    (handlerFor : LeanIn.Runtime.Executor 256 → H2StreamingHandler Unit)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (InlineRouteRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let handler := handlerFor executor
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        try
          serveH2CarrierGroupPinnedStreamingInline executor () 1
            (LeanIn.Runtime.loopback 0) handler onFailure options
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

/-! ## H2S1 — group mailbox normal stream, decoded headers, no raw path -/

def s1NewRegular : Array (String × String) :=
  #[("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    ("tracestate", "vendor=value"), ("x-custom", "hello")]

def s1NewRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/42", regular := s1NewRegular }

def runNewS1 : IO Bool := do
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let eventLog ← EventLog.new
  let config : H2ServerTelemetry :=
    { onStart := fun start => do
        StartRegister.record startReg start
        EventLog.record eventLog s!"onStart:{start.streamId}"
      onComplete := fun complete => do
        CompleteRegister.record completeReg complete
        EventLog.record eventLog s!"onComplete:{complete.start.streamId}"
      localContext := fun start => do
        EventLog.record eventLog s!"localContext:{start.streamId}"
        pure (some (localForStart 100 start)) }
  let options : H2Options :=
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.get, "/items/42") ] }
  let handler : H2StreamingHandler Unit := fun _ request => do
      eio (EventLog.record eventLog s!"handler:{request.streamId}")
      pure (responseOf 200 "ok".toUTF8)
  match ← withH2Route 1 handler options (simpleRequestClient s1NewRequest) with
  | .error error => do
      reportFailure "H2S1 group mailbox normal stream: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok response => do
      let starts ← StartRegister.snapshot startReg
      let completes ← CompleteRegister.snapshot completeReg
      let events ← EventLog.snapshot eventLog
      let expectedStart : H2ServerStart :=
        { streamId := 1, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := s1NewRegular }
      let mut ok := true
      ok := (← checkResponse "H2S1 group mailbox normal stream" 200 "ok".toUTF8 response) && ok
      ok := (← checkEq "H2S1: exactly one start is reported" 1 starts.size) && ok
      match starts[0]? with
      | some start => do
          ok := (← checkEq "H2S1: start carries streamId, parsed method, template, and decoded regular headers in received order"
            expectedStart start) && ok
      | none => ok := false
      ok := (← checkEq "H2S1: exactly one complete is reported" 1 completes.size) && ok
      match completes[0]? with
      | some complete => do
          ok := (← checkEq "H2S1: complete pairs the recorded start" expectedStart complete.start) && ok
          ok := (← checkLifecycle "H2S1 completion" (some .get) (some itemsTemplate)
            (.response { code := 200 }) { requestBytes := 0, responseBytes := 2 }
            complete.lifecycle) && ok
          ok := (← checkStartNoRaw "H2S1: start, complete, and lifecycle carry no raw path"
            "/items/42" complete.start complete) && ok
      | none => ok := false
      ok := (← checkEq "H2S1: onStart runs before localContext and handler, and completion follows the handler"
        #["onStart:1", "localContext:1", "handler:1", "onComplete:1"] events) && ok
      pure ok

/-! ## H2S2 — inline handler local and lexical restore -/

def s2NestedLocal : LeanIn.Task.Local := makeLocal 999 "h2s-nested"

def s2HeaderValue? (start : H2ServerStart) (name : String) : Option String :=
  start.headers.findSome? fun pair =>
    if pair.1 == name then some pair.2 else none

def s2LocalForStart (start : H2ServerStart) : LeanIn.Task.Local :=
  let marker := (s2HeaderValue? start "x-marker").getD (toString start.streamId)
  let salt := 200 + (if marker == "one" then 1 else if marker == "two" then 2 else 300)
  makeLocal salt s!"h2s-{marker}"

def s2Request1 : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/42", regular := #[("x-marker", "one")] }

def s2Request3 : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/43", regular := #[("x-marker", "two")] }

structure S2Observation where
  streamId : UInt32
  before : LeanIn.Task.Local
  nested? : Option LeanIn.Task.Local
  after : LeanIn.Task.Local

def liftPinnedEntryRefusal {α : Type}
    (action : LeanIn.Task.EAsync LeanIn.Runtime.PinnedEntryRefusal α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error refusal => .error (.userError (reprStr refusal))) ctx') ctx⟩

def s2LocalHandler (executor : LeanIn.Runtime.Executor 256)
    (observations : Std.Mutex (Array S2Observation)) (eventLog : EventLog) :
    H2StreamingHandler Unit :=
  fun _ request => do
    let before ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    eio (EventLog.record eventLog s!"handler:{request.streamId}")
    let nested? ←
      if request.streamId == 1 then do
        let entry ← liftPinnedEntryRefusal
          (LeanIn.Runtime.Pinned.start executor
            (LeanIn.Runtime.Pinned.withLocal s2NestedLocal
              LeanIn.Runtime.Pinned.«local»))
        match ← LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.PinnedEntry.await entry) with
        | .completed localCtx => pure (some localCtx)
        | .failed error => throw error
        | .cancelled error => throw error
        | .laneStopped => throw (.userError "the pinned lane stopped")
      else pure none
    let after ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    eio (observations.atomically do
      set ((← get).push { streamId := request.streamId, before := before,
                           nested? := nested?, after := after }))
    pure (responseOf 200 "ok".toUTF8)

def s2ControlHandler (observations : Std.Mutex (Array S2Observation))
    (eventLog : EventLog) : H2StreamingHandler Unit :=
  fun _ request => do
    let before ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    eio (EventLog.record eventLog s!"handler:{request.streamId}")
    let after ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    eio (observations.atomically do
      set ((← get).push { streamId := request.streamId, before := before,
                           nested? := none, after := after }))
    pure (responseOf 200 "ok".toUTF8)

def s2LocalClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (WireResponse × WireResponse) :=
  twoRequestClient s2Request1 s2Request3 port

def checkS2Observation (label : String) (expected : LeanIn.Task.Local)
    (observation : S2Observation) (expectNested : Bool) : IO Bool := do
  let mut ok := true
  ok := (← checkLocalEquals s!"{label}: handler observes its installed local"
    expected observation.before) && ok
  ok := (← checkLocalEquals s!"{label}: the local is restored after handler body"
    expected observation.after) && ok
  if expectNested then do
    match observation.nested? with
    | some nested =>
        ok := (← checkLocalEquals s!"{label}: nested Pinned.withLocal observes the nested local"
          s2NestedLocal nested) && ok
    | none => do
        reportFailure s!"{label}: nested Pinned.withLocal observes the nested local"
          "the nested scope returned no local"
        ok := false
  else
    ok := (← checkTrue s!"{label}: no nested scope runs for the second stream"
      observation.nested?.isNone) && ok
  pure ok

def runNewS2 : IO Bool := do
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let observations ← Std.Mutex.new (#[] : Array S2Observation)
  let localCount ← Std.Mutex.new (0 : Nat)
  let eventLog ← EventLog.new
  let config : H2ServerTelemetry :=
    { onStart := fun start => do
        StartRegister.record startReg start
        EventLog.record eventLog s!"onStart:{start.streamId}"
      onComplete := fun complete => do
        CompleteRegister.record completeReg complete
        EventLog.record eventLog s!"onComplete:{complete.start.streamId}"
      localContext := fun start => do
        localCount.atomically do set ((← get) + 1)
        EventLog.record eventLog s!"localContext:{start.streamId}"
        pure (some (s2LocalForStart start)) }
  let options : H2InlineOptions :=
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.get, "/items/42"), (.get, "/items/43") ] }
  let run ← withH2InlineRouteExposed 1
    (fun executor => s2LocalHandler executor observations eventLog)
    (fun _ => pure ()) options s2LocalClient
  let controlObservations ← Std.Mutex.new (#[] : Array S2Observation)
  let controlEvents ← EventLog.new
  let controlConfig : H2ServerTelemetry :=
    { onStart := fun start => EventLog.record controlEvents s!"onStart:{start.streamId}"
      onComplete := fun complete =>
        EventLog.record controlEvents s!"onComplete:{complete.start.streamId}"
      localContext := fun start => do
        EventLog.record controlEvents s!"localContext:{start.streamId}"
        pure none }
  let controlStarts ← StartRegister.new
  let controlCompletes ← CompleteRegister.new
  let controlConfig :=
    { controlConfig with
      onStart := fun start => do
        StartRegister.record controlStarts start
        EventLog.record controlEvents s!"onStart:{start.streamId}"
      onComplete := fun complete => do
        CompleteRegister.record controlCompletes complete
        EventLog.record controlEvents s!"onComplete:{complete.start.streamId}" }
  let controlOptions : H2InlineOptions :=
    { serverTelemetry := some controlConfig
      routeTemplate := newResolver #[ (.get, "/items/42"), (.get, "/items/43") ] }
  let controlRun ← withH2InlineRouteExposed 1
    (fun _ => s2ControlHandler controlObservations controlEvents)
    (fun _ => pure ()) controlOptions s2LocalClient
  let mut ok := true
  match run with
  | { clientResult := .error error, .. } => do
      reportFailure "H2S2 inline local: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      ok := false
  | { clientResult := .ok (response1, response3), routeOutcome? := outcome?, .. } => do
      let starts ← StartRegister.snapshot startReg
      let completes ← CompleteRegister.snapshot completeReg
      let obs ← observations.atomically do pure (← get)
      let events ← EventLog.snapshot eventLog
      let count ← localCount.atomically do pure (← get)
      ok := (← checkRouteOutcomeOk "H2S2 inline local: route outcome" outcome?) && ok
      ok := (← checkResponse "H2S2 stream 1 response" 200 "ok".toUTF8 response1) && ok
      ok := (← checkResponse "H2S2 stream 3 response" 200 "ok".toUTF8 response3) && ok
      ok := (← checkEq "H2S2: localContext runs once per stream" 2 count) && ok
      ok := (← checkEq "H2S2: exactly two starts" 2 starts.size) && ok
      let expectedStart1 : H2ServerStart :=
        { streamId := 1, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := s2Request1.regular }
      let expectedStart3 : H2ServerStart :=
        { streamId := 3, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := s2Request3.regular }
      ok := (← checkEq "H2S2: stream 1 start record"
        (some expectedStart1) (findStart? starts 1)) && ok
      ok := (← checkEq "H2S2: stream 3 start record"
        (some expectedStart3) (findStart? starts 3)) && ok
      ok := (← checkEq "H2S2: exactly two completes" 2 completes.size) && ok
      match findComplete? completes 1, findComplete? completes 3 with
      | some c1, some c3 => do
          ok := (← checkEq "H2S2: stream 1 complete pairs its start" expectedStart1 c1.start) && ok
          ok := (← checkEq "H2S2: stream 3 complete pairs its start" expectedStart3 c3.start) && ok
          ok := (← checkLifecycle "H2S2 stream 1 lifecycle" (some .get)
            (some itemsTemplate) (.response { code := 200 })
            { requestBytes := 0, responseBytes := 2 } c1.lifecycle) && ok
          ok := (← checkLifecycle "H2S2 stream 3 lifecycle" (some .get)
            (some itemsTemplate) (.response { code := 200 })
            { requestBytes := 0, responseBytes := 2 } c3.lifecycle) && ok
      | _, _ => do
          reportFailure "H2S2: both stream completes are recorded"
            s!"observed starts {starts.size}, completes {completes.size}"
          ok := false
      let local1 := s2LocalForStart expectedStart1
      let local3 := s2LocalForStart expectedStart3
      ok := (← checkTrue "H2S2: the two supplied locals are distinct and non-absent"
        (!localEq local1 local3 && !local1.traceContext.isAbsent)) && ok
      ok := (← checkEq "H2S2: two handler observations are recorded" 2 obs.size) && ok
      match obs.findSome? (fun o => if o.streamId == 1 then some o else none),
          obs.findSome? (fun o => if o.streamId == 3 then some o else none) with
      | some o1, some o3 => do
          ok := (← checkS2Observation "H2S2 stream 1" local1 o1 true) && ok
          ok := (← checkS2Observation "H2S2 stream 3" local3 o3 false) && ok
      | _, _ => do
          reportFailure "H2S2: both handler observations are present"
            s!"observed {reprStr (obs.map fun o => o.streamId)}"
          ok := false
      ok := (← checkEq "H2S2: stream 1 runs onStart, localContext, handler, onComplete in order"
        #["onStart:1", "localContext:1", "handler:1", "onComplete:1"]
        (eventsForStream events 1)) && ok
      ok := (← checkEq "H2S2: stream 3 runs onStart, localContext, handler, onComplete in order"
        #["onStart:3", "localContext:3", "handler:3", "onComplete:3"]
        (eventsForStream events 3)) && ok
  match controlRun with
  | { clientResult := .error error, .. } => do
      reportFailure "H2S2 localContext-none control: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      ok := false
  | { clientResult := .ok (response1, response3), routeOutcome? := outcome?, .. } => do
      let cas ← controlObservations.atomically do pure (← get)
      let starts ← StartRegister.snapshot controlStarts
      let completes ← CompleteRegister.snapshot controlCompletes
      let cevents ← EventLog.snapshot controlEvents
      ok := (← checkRouteOutcomeOk "H2S2 localContext-none control: route outcome" outcome?) && ok
      ok := (← checkResponse "H2S2 control stream 1 response" 200 "ok".toUTF8 response1) && ok
      ok := (← checkResponse "H2S2 control stream 3 response" 200 "ok".toUTF8 response3) && ok
      ok := (← checkEq "H2S2 control: exactly two starts" 2 starts.size) && ok
      ok := (← checkEq "H2S2 control: exactly two completes" 2 completes.size) && ok
      ok := (← checkEq "H2S2 control: two handler observations" 2 cas.size) && ok
      let allNoMarker := cas.all fun observation =>
        let marker := s2LocalForStart (if observation.streamId == 1
            then { streamId := 1, parseRefusal := false, headers := s2Request1.regular }
            else { streamId := 3, parseRefusal := false, headers := s2Request3.regular })
        !localEq observation.before marker
          && !localEq observation.after marker
          && !localEq observation.before s2NestedLocal
          && !localEq observation.after s2NestedLocal
      ok := (← checkTrue "H2S2 control: localContext none installs no marker local"
        allNoMarker) && ok
      ok := (← checkEq "H2S2 control: events run start, localContext, handler, complete in order for stream 1"
        #["onStart:1", "localContext:1", "handler:1", "onComplete:1"]
        (eventsForStream cevents 1)) && ok
      ok := (← checkEq "H2S2 control: events run start, localContext, handler, complete in order for stream 3"
        #["onStart:3", "localContext:3", "handler:3", "onComplete:3"]
        (eventsForStream cevents 3)) && ok
  pure ok

/-! ## H2S3 — mailbox handler local and off-owner response-producer local -/

def s3Body : ByteArray := "streamed".toUTF8

def s3Handler (observations : Std.Mutex (Array LocalObservation))
    (eventLog : EventLog) : H2StreamingHandler Unit :=
  fun _ request => do
    let localCtx ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    eio (EventLog.record eventLog s!"handler:{request.streamId}")
    eio (observations.atomically do
      set ((← get).push
        { streamId := request.streamId, requestId := localCtx.requestId,
          trace := localCtx.trace, traceContext := localCtx.traceContext }))
    pure (responseOf 200 "ok".toUTF8)

def s3SinkHandler (producerObservations : Std.Mutex (Array LocalObservation)) :
    H2ResponsePlanHandler Unit :=
  fun _ request => do
    let head : Http.Server.StreamingResponseHead :=
      { version := Version.http11, status := { code := 200 }, headers := #[] }
    let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
      let localCtx ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
      eio (producerObservations.atomically do
        set ((← get).push
          { streamId := request.streamId, requestId := localCtx.requestId,
            trace := localCtx.trace, traceContext := localCtx.traceContext }))
      let _ ← H2ResponseSink.write sink s3Body
      let _ ← H2ResponseSink.end sink
      pure ()
    pure (.streaming head { trailers := #[], produce := producer })

def runNewS3 : IO Bool := do
  let mut ok := true
  -- Mailbox handler local and legacy streamLocal suppression.
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let observations ← Std.Mutex.new (#[] : Array LocalObservation)
  let localCount ← Std.Mutex.new (0 : Nat)
  let legacyFactoryReg ← FactoryRegister.new
  let eventLog ← EventLog.new
  let config : H2ServerTelemetry :=
    { onStart := fun start => do
        StartRegister.record startReg start
        EventLog.record eventLog s!"onStart:{start.streamId}"
      onComplete := fun complete => do
        CompleteRegister.record completeReg complete
        EventLog.record eventLog s!"onComplete:{complete.start.streamId}"
      localContext := fun start => do
        localCount.atomically do set ((← get) + 1)
        EventLog.record eventLog s!"localContext:{start.streamId}"
        pure (some (localForStart 300 start)) }
  let mailboxOptions : H2Options :=
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.get, "/items/42") ]
      streamLocal := some (recordingLocalFactory legacyFactoryReg) }
  match ← withH2Route 1 (s3Handler observations eventLog) mailboxOptions
      (simpleRequestClient s1NewRequest) with
  | .error error => do
      reportFailure "H2S3 mailbox handler local: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      ok := false
  | .ok response => do
      let starts ← StartRegister.snapshot startReg
      let completes ← CompleteRegister.snapshot completeReg
      let obs ← observations.atomically do pure (← get)
      let count ← localCount.atomically do pure (← get)
      let factoryCalls ← FactoryRegister.snapshot legacyFactoryReg
      let events ← EventLog.snapshot eventLog
      let expectedStart : H2ServerStart :=
        { streamId := 1, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := s1NewRegular }
      ok := (← checkResponse "H2S3 mailbox handler local" 200 "ok".toUTF8 response) && ok
      ok := (← checkEq "H2S3 mailbox: exactly one start" 1 starts.size) && ok
      ok := (← checkEq "H2S3 mailbox: start carries decoded headers"
        (some expectedStart) (findStart? starts 1)) && ok
      ok := (← checkEq "H2S3 mailbox: exactly one complete" 1 completes.size) && ok
      match findComplete? completes 1 with
      | some complete => do
          ok := (← checkEq "H2S3 mailbox: complete pairs start" expectedStart complete.start) && ok
          ok := (← checkLifecycle "H2S3 mailbox lifecycle" (some .get)
            (some itemsTemplate) (.response { code := 200 })
            { requestBytes := 0, responseBytes := 2 } complete.lifecycle) && ok
      | none => ok := false
      ok := (← checkEq "H2S3 mailbox: localContext called once" 1 count) && ok
      ok := (← checkEq "H2S3 mailbox: one handler observation" 1 obs.size) && ok
      match obs[0]? with
      | some observation =>
          ok := (← checkLocalObservationMatches "H2S3 mailbox: handler observes its stream local"
            (localForStart 300 expectedStart) observation) && ok
      | none => ok := false
      ok := (← checkEq "H2S3 mailbox: legacy streamLocal count is 0 when serverTelemetry is present"
        0 factoryCalls.size) && ok
      ok := (← checkEq "H2S3 mailbox: onStart, localContext, handler, complete order"
        #["onStart:1", "localContext:1", "handler:1", "onComplete:1"] events) && ok
  -- Sink route off-owner response-producer local and legacy streamLocal suppression.
  let sinkStartReg ← StartRegister.new
  let sinkCompleteReg ← CompleteRegister.new
  let producerObs ← Std.Mutex.new (#[] : Array LocalObservation)
  let sinkLocalCount ← Std.Mutex.new (0 : Nat)
  let sinkLegacyFactory ← FactoryRegister.new
  let sinkConfig : H2ServerTelemetry :=
    { onStart := fun start => StartRegister.record sinkStartReg start
      onComplete := fun complete => CompleteRegister.record sinkCompleteReg complete
      localContext := fun start => do
        sinkLocalCount.atomically do set ((← get) + 1)
        pure (some (localForStart 400 start)) }
  let sinkOptions : H2Options :=
    { serverTelemetry := some sinkConfig
      routeTemplate := newResolver #[ (.get, "/items/42") ]
      streamLocal := some (recordingLocalFactory sinkLegacyFactory) }
  let sinkOutcome ← withH2RouteTask 1 (simpleRequestClient s1NewRequest)
    (fun executor address announce => do
      let (_carriers, outcome) ←
        serveH2CarrierGroupPinnedStreamingSink executor () 1 address
          (s3SinkHandler producerObs) (fun _ => pure ()) sinkOptions
          (count? := some 1)
          (announce := fun bound _ => announce bound)
      pure outcome)
  match sinkOutcome with
  | .error error => do
      reportFailure "H2S3 sink producer local: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      ok := false
  | .ok response => do
      let starts ← StartRegister.snapshot sinkStartReg
      let completes ← CompleteRegister.snapshot sinkCompleteReg
      let obs ← producerObs.atomically do pure (← get)
      let count ← sinkLocalCount.atomically do pure (← get)
      let factoryCalls ← FactoryRegister.snapshot sinkLegacyFactory
      let expectedStart : H2ServerStart :=
        { streamId := 1, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := s1NewRegular }
      ok := (← checkResponse "H2S3 sink producer local" 200 s3Body response) && ok
      ok := (← checkEq "H2S3 sink: exactly one start" 1 starts.size) && ok
      ok := (← checkEq "H2S3 sink: start carries decoded headers"
        (some expectedStart) (findStart? starts 1)) && ok
      ok := (← checkEq "H2S3 sink: exactly one complete" 1 completes.size) && ok
      match findComplete? completes 1 with
      | some complete => do
          ok := (← checkEq "H2S3 sink: complete pairs start" expectedStart complete.start) && ok
          ok := (← checkLifecycle "H2S3 sink lifecycle" (some .get)
            (some itemsTemplate) (.response { code := 200 })
            { requestBytes := 0, responseBytes := s3Body.size } complete.lifecycle) && ok
      | none => ok := false
      ok := (← checkEq "H2S3 sink: localContext called once" 1 count) && ok
      ok := (← checkEq "H2S3 sink: one producer observation" 1 obs.size) && ok
      match obs[0]? with
      | some observation =>
          ok := (← checkLocalObservationMatches "H2S3 sink: off-owner producer observes the stream local"
            (localForStart 400 expectedStart) observation) && ok
      | none => ok := false
      ok := (← checkEq "H2S3 sink: legacy streamLocal count is 0 when serverTelemetry is present"
        0 factoryCalls.size) && ok
  pure ok

/-! ## H2S4 — route template result and unknown path never raw -/

def s4KnownRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/42" }

def s4UnknownRequest : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/unknown/secret" }

def s4Resolver : Http.H2.Server.RequestHead → Option Http.Telemetry.RouteTemplate :=
  fun head =>
    if head.scheme == "http" && head.authority == telemetryAuthority
        && head.method == .get && head.path == "/items/42" then
      some itemsTemplate
    else none

def runNewS4 : IO Bool := do
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let handlerRequests ← Std.Mutex.new (#[] : Array (UInt32 × String))
  let localCount ← Std.Mutex.new (0 : Nat)
  let eventLog ← EventLog.new
  let config : H2ServerTelemetry :=
    { onStart := fun start => do
        StartRegister.record startReg start
        EventLog.record eventLog s!"onStart:{start.streamId}"
      onComplete := fun complete => do
        CompleteRegister.record completeReg complete
        EventLog.record eventLog s!"onComplete:{complete.start.streamId}"
      localContext := fun start => do
        localCount.atomically do set ((← get) + 1)
        EventLog.record eventLog s!"localContext:{start.streamId}"
        pure (some (localForStart 500 start)) }
  let options : H2Options :=
    { serverTelemetry := some config
      routeTemplate := some s4Resolver }
  let handler : H2StreamingHandler Unit := fun _ request => do
      eio (EventLog.record eventLog s!"handler:{request.streamId}")
      eio (handlerRequests.atomically do
        set ((← get).push (request.streamId, request.head.path)))
      pure (responseOf 200 "ok".toUTF8)
  match ← withH2Route 1 handler options
      (twoRequestClient s4KnownRequest s4UnknownRequest) with
  | .error error => do
      reportFailure "H2S4 route template: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok (response1, response3) => do
      let starts ← StartRegister.snapshot startReg
      let completes ← CompleteRegister.snapshot completeReg
      let requests ← handlerRequests.atomically do pure (← get)
      let count ← localCount.atomically do pure (← get)
      let events ← EventLog.snapshot eventLog
      let expectedKnown : H2ServerStart :=
        { streamId := 1, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := #[] }
      let expectedUnknown : H2ServerStart :=
        { streamId := 3, parseRefusal := false, method? := some .get,
          routeTemplate? := none, headers := #[] }
      let mut ok := true
      ok := (← checkResponse "H2S4 known response" 200 "ok".toUTF8 response1) && ok
      ok := (← checkResponse "H2S4 unknown response" 200 "ok".toUTF8 response3) && ok
      ok := (← checkEq "H2S4: localContext runs once per parsed head" 2 count) && ok
      ok := (← checkEq "H2S4: exactly two starts" 2 starts.size) && ok
      ok := (← checkEq "H2S4: known start carries the resolved template"
        (some expectedKnown) (findStart? starts 1)) && ok
      ok := (← checkEq "H2S4: unknown start carries no template"
        (some expectedUnknown) (findStart? starts 3)) && ok
      ok := (← checkEq "H2S4: exactly two completes" 2 completes.size) && ok
      match findComplete? completes 1, findComplete? completes 3 with
      | some c1, some c3 => do
          ok := (← checkEq "H2S4: known complete pairs start" expectedKnown c1.start) && ok
          ok := (← checkEq "H2S4: unknown complete pairs start" expectedUnknown c3.start) && ok
          ok := (← checkLifecycle "H2S4 known lifecycle" (some .get)
            (some itemsTemplate) (.response { code := 200 })
            { requestBytes := 0, responseBytes := 2 } c1.lifecycle) && ok
          ok := (← checkLifecycle "H2S4 unknown lifecycle" (some .get)
            none (.response { code := 200 })
            { requestBytes := 0, responseBytes := 2 } c3.lifecycle) && ok
          ok := (← checkStartNoRaw "H2S4: known start, complete, and lifecycle carry no raw path"
            "/items/42" c1.start c1) && ok
          ok := (← checkStartNoRaw "H2S4: unknown start, complete, and lifecycle carry no raw path"
            "/unknown/secret" c3.start c3) && ok
      | _, _ => do
          reportFailure "H2S4: both stream completes are recorded"
            s!"observed completes {completes.size}"
          ok := false
      ok := (← checkEq "H2S4: handler receives both requests"
        #[((1 : UInt32), "/items/42"), ((3 : UInt32), "/unknown/secret")] requests) && ok
      ok := (← checkEq "H2S4: stream 1 order is onStart, localContext, handler, onComplete"
        #["onStart:1", "localContext:1", "handler:1", "onComplete:1"]
        (eventsForStream events 1)) && ok
      ok := (← checkEq "H2S4: stream 3 order is onStart, localContext, handler, onComplete"
        #["onStart:3", "localContext:3", "handler:3", "onComplete:3"]
        (eventsForStream events 3)) && ok
      pure ok

/-! ## H2S5 — parse-refusal known stream pairing and stream-free connection failure -/

def s5MalformedFields : Array Http.H2.Codec.Hpack.HeaderField :=
  #[headerField ":scheme" "http", headerField ":authority" telemetryAuthority,
    headerField ":path" "/items/5"]

def s5MalformedFrame : Frame := headersFrame 1 s5MalformedFields true

def s5MalformedClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Array Frame) := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s5MalformedFrame]
  let frames ← drainAllFrames peer #[]
  try peer.close catch _ => pure ()
  pure frames

def s5PrefaceClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Array Frame) := do
  let peer ← PeerClient.connect port
  peer.sendRaw "not-an-http2-connection-preface".toUTF8
  let frames ← drainAllFrames peer #[]
  try peer.close catch _ => pure ()
  pure frames

def runNewS5Known : IO Bool := do
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let localCount ← Std.Mutex.new (0 : Nat)
  let handlerCalls ← Std.Mutex.new (0 : Nat)
  let eventLog ← EventLog.new
  let config : H2ServerTelemetry :=
    { onStart := fun start => do
        StartRegister.record startReg start
        EventLog.record eventLog s!"onStart:{start.streamId}"
      onComplete := fun complete => do
        CompleteRegister.record completeReg complete
        EventLog.record eventLog s!"onComplete:{complete.start.streamId}"
      localContext := fun _ => do
        localCount.atomically do set ((← get) + 1)
        pure (some s2NestedLocal) }
  let options : H2Options :=
    { serverTelemetry := some config
      routeTemplate := some fun _ => some itemsTemplate }
  let handler : H2StreamingHandler Unit := fun _ _ => do
    eio (handlerCalls.atomically do set ((← get) + 1))
    pure (responseOf 200 "ok".toUTF8)
  match ← withH2Route 1 handler options s5MalformedClient with
  | .error error => do
      reportFailure "H2S5 parse refusal: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok frames => do
      let starts ← StartRegister.snapshot startReg
      let completes ← CompleteRegister.snapshot completeReg
      let count ← localCount.atomically do pure (← get)
      let calls ← handlerCalls.atomically do pure (← get)
      let events ← EventLog.snapshot eventLog
      let expectedStart : H2ServerStart :=
        { streamId := 1, parseRefusal := true, method? := none,
          routeTemplate? := none, headers := #[] }
      let mut ok := true
      ok := (← checkEq "H2S5: handler is never invoked" 0 calls) && ok
      let goAways := frames.filter fun frame => frame.frameType == .goAway
      ok := (← checkEq "H2S5: one GOAWAY is written" 1 goAways.size) && ok
      let lastType := frames.toList.getLast?.map fun frame => frame.frameType
      ok := (← checkTrue "H2S5: GOAWAY is the last frame before close"
        (goAways.size == 1 && lastType == some .goAway)) && ok
      let stream1Response := (streamFramesFor frames 1).filter fun frame =>
        frame.frameType == .headers || frame.frameType == .data
      ok := (← checkEq "H2S5: no response HEADERS or DATA for the refused stream"
        0 stream1Response.size) && ok
      ok := (← checkEq "H2S5: exactly one start is reported" 1 starts.size) && ok
      match starts[0]? with
      | some start =>
          ok := (← checkEq "H2S5: refusal start carries streamId, parseRefusal, empty method/template/headers"
            expectedStart start) && ok
      | none => ok := false
      ok := (← checkEq "H2S5: localContext is skipped on a parse refusal" 0 count) && ok
      ok := (← checkEq "H2S5: exactly one immediate completion is reported"
        1 completes.size) && ok
      match completes[0]? with
      | some complete => do
          ok := (← checkEq "H2S5: completion pairs the refusal start"
            expectedStart complete.start) && ok
          ok := (← checkLifecycle "H2S5 parse refusal lifecycle" none none
            (.failure .parse) { requestBytes := 0, responseBytes := 0 }
            complete.lifecycle) && ok
      | none => ok := false
      ok := (← checkEq "H2S5: start then immediate complete order"
        #["onStart:1", "onComplete:1"] events) && ok
      let finalCompletes ← CompleteRegister.snapshot completeReg
      ok := (← checkEq "H2S5: no second completion after teardown"
        1 finalCompletes.size) && ok
      pure ok

def runNewS5NoStream : IO Bool := do
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let localCount ← Std.Mutex.new (0 : Nat)
  let handlerCalls ← Std.Mutex.new (0 : Nat)
  let config : H2ServerTelemetry :=
    { onStart := fun start => StartRegister.record startReg start
      onComplete := fun complete => CompleteRegister.record completeReg complete
      localContext := fun _ => do
        localCount.atomically do set ((← get) + 1)
        pure (some s2NestedLocal) }
  let options : H2Options :=
    { serverTelemetry := some config
      routeTemplate := some fun _ => some itemsTemplate }
  let handler : H2StreamingHandler Unit := fun _ _ => do
    eio (handlerCalls.atomically do set ((← get) + 1))
    pure (responseOf 200 "ok".toUTF8)
  match ← withH2Route 1 handler options s5PrefaceClient with
  | .error error => do
      reportFailure "H2S5 no-stream connection failure: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok _frames => do
      let starts ← StartRegister.snapshot startReg
      let completes ← CompleteRegister.snapshot completeReg
      let count ← localCount.atomically do pure (← get)
      let calls ← handlerCalls.atomically do pure (← get)
      let mut ok := true
      ok := (← checkEq "H2S5 no-stream: no start is emitted" 0 starts.size) && ok
      ok := (← checkEq "H2S5 no-stream: no completion is emitted" 0 completes.size) && ok
      ok := (← checkEq "H2S5 no-stream: localContext is not called" 0 count) && ok
      ok := (← checkEq "H2S5 no-stream: handler is not invoked" 0 calls) && ok
      pure ok

def runNewS5 : IO Bool := do
  let known ← runNewS5Known
  let noStream ← runNewS5NoStream
  pure (known && noStream)

/-! ## H2S6 — reset, concurrent sibling and out-of-order completion -/

def s6ResetClient (gate : Gate) (entered done : Signal UInt32)
    (completeReg : CompleteRegister) (port : Nat) :
    LeanIn.Task.EAsync IO.Error WireResponse := do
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
  let _ ← eio (CompleteRegister.waitUntil completeReg fun completes =>
    completes.any fun complete => complete.start.streamId == 1)
  eio (Gate.release gate)
  let _ ← Signal.await done
  peer.close
  pure siblingResponse

def runNewS6 : IO Bool := do
  let gate ← Gate.new
  let entered ← Signal.new UInt32
  let done ← Signal.new UInt32
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let config : H2ServerTelemetry :=
    { onStart := fun start => StartRegister.record startReg start
      onComplete := fun complete => CompleteRegister.record completeReg complete
      localContext := fun _ => pure none }
  let options : H2Options :=
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.post, "/items/2"), (.get, "/items/4") ] }
  match ← withH2Route 1 (s5Handler gate entered done) options
      (s6ResetClient gate entered done completeReg) with
  | .error error => do
      reportFailure "H2S6 reset and out-of-order: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok siblingResponse => do
      let starts ← StartRegister.snapshot startReg
      let completes ← CompleteRegister.snapshot completeReg
      let expectedStart1 : H2ServerStart :=
        { streamId := 1, parseRefusal := false, method? := some .post,
          routeTemplate? := some itemsTemplate, headers := #[] }
      let expectedStart3 : H2ServerStart :=
        { streamId := 3, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := #[] }
      let mut ok := true
      ok := (← checkResponse "H2S6 sibling response" 200 "ok".toUTF8 siblingResponse) && ok
      ok := (← checkEq "H2S6: exactly two starts are reported" 2 starts.size) && ok
      ok := (← checkEq "H2S6: stream 1 start record"
        (some expectedStart1) (findStart? starts 1)) && ok
      ok := (← checkEq "H2S6: stream 3 start record"
        (some expectedStart3) (findStart? starts 3)) && ok
      ok := (← checkEq "H2S6: exactly two completes are reported" 2 completes.size) && ok
      match findComplete? completes 1, findComplete? completes 3 with
      | some c1, some c3 => do
          ok := (← checkEq "H2S6: stream 1 completion pairs its start" expectedStart1 c1.start) && ok
          ok := (← checkEq "H2S6: stream 3 completion pairs its start" expectedStart3 c3.start) && ok
          ok := (← checkLifecycle "H2S6 stream 1 reset lifecycle" (some .post)
            (some itemsTemplate) (.failure .reset)
            { requestBytes := 4, responseBytes := 0 } c1.lifecycle) && ok
          ok := (← checkLifecycle "H2S6 stream 3 response lifecycle" (some .get)
            (some itemsTemplate) (.response { code := 200 })
            { requestBytes := 0, responseBytes := 2 } c3.lifecycle) && ok
      | _, _ => do
          reportFailure "H2S6: both stream completions are recorded"
            s!"observed completes {completes.size}"
          ok := false
      let finalCompletes ← CompleteRegister.snapshot completeReg
      ok := (← checkEq "H2S6: no second completion after gate release"
        2 finalCompletes.size) && ok
      pure ok

/-! ## H2S7 — GOAWAY fail-all and teardown residual -/

def s7GoawayClient (gate : Gate) (entered done : Signal UInt32)
    (completeReg : CompleteRegister) (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Array Frame) := do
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
  let _ ← eio (CompleteRegister.waitUntil completeReg fun completes =>
    completes.any fun complete => complete.lifecycle.outcome == .failure .protocol)
  eio (Gate.release gate)
  let _ ← Signal.await done
  try peer.close catch _ => pure ()
  pure framesAfterGoAway

def s7TeardownRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/5" }

def s7TeardownHandler (gate : Gate) (entered done : Signal UInt32) :
    H2StreamingHandler Unit :=
  fun _ _ => do
    Signal.send entered 1
    Gate.wait gate
    Signal.send done 1
    pure (responseOf 200 "late".toUTF8)

def s7TeardownClient (entered : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s7TeardownRequest.frame true]
  let _ ← Signal.await entered
  try peer.close catch _ => pure ()
  pure ()

def runNewS7Goaway : IO Bool := do
  let gate ← Gate.new
  let entered ← Signal.new UInt32
  let done ← Signal.new UInt32
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let config : H2ServerTelemetry :=
    { onStart := fun start => StartRegister.record startReg start
      onComplete := fun complete => CompleteRegister.record completeReg complete
      localContext := fun _ => pure none }
  let options : H2Options :=
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.get, "/items/8") ] }
  match ← withH2Route 1 (s9Handler gate entered done) options
      (s7GoawayClient gate entered done completeReg) with
  | .error error => do
      reportFailure "H2S7 GOAWAY: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok framesAfterGoAway => do
      let starts ← StartRegister.snapshot startReg
      let completes ← CompleteRegister.snapshot completeReg
      let expectedStart : H2ServerStart :=
        { streamId := 1, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := #[] }
      let mut ok := true
      ok := (← checkEq "H2S7 GOAWAY: exactly one start" (some expectedStart)
        (if starts.size == 1 then starts[0]? else none)) && ok
      ok := (← checkEq "H2S7 GOAWAY: exactly one complete" 1 completes.size) && ok
      match completes[0]? with
      | some complete => do
          ok := (← checkEq "H2S7 GOAWAY: completion pairs start" expectedStart complete.start) && ok
          ok := (← checkLifecycle "H2S7 GOAWAY lifecycle" (some .get)
            (some itemsTemplate) (.failure .protocol)
            { requestBytes := 0, responseBytes := 0 } complete.lifecycle) && ok
      | none => ok := false
      let goAways := framesAfterGoAway.filter fun frame => frame.frameType == .goAway
      ok := (← checkEq "H2S7 GOAWAY: unchanged single GOAWAY" 1 goAways.size) && ok
      ok := (← checkFramesEq "H2S7 GOAWAY: GOAWAY payload equals the existing shape"
        #[s9GoAwayFrame] goAways) && ok
      let late := framesAfterGoAway.filter fun frame =>
        frame.streamId == 1 && (frame.frameType == .headers || frame.frameType == .data)
      ok := (← checkEq "H2S7 GOAWAY: no late response frames" 0 late.size) && ok
      let finalCompletes ← CompleteRegister.snapshot completeReg
      ok := (← checkEq "H2S7 GOAWAY: no duplicate completion after gate release"
        1 finalCompletes.size) && ok
      pure ok

def runNewS7Teardown : IO Bool := do
  let gate ← Gate.new
  let entered ← Signal.new UInt32
  let done ← Signal.new UInt32
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let config : H2ServerTelemetry :=
    { onStart := fun start => StartRegister.record startReg start
      onComplete := fun complete => CompleteRegister.record completeReg complete
      localContext := fun _ => pure none }
  let options : H2Options :=
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.get, "/items/5") ] }
  let outcome ← withH2Route 1 (s7TeardownHandler gate entered done) options
    (s7TeardownClient entered)
  Gate.release gate
  match outcome with
  | .error error => do
      reportFailure "H2S7 teardown residual: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok () => do
      let starts ← StartRegister.snapshot startReg
      let completes ← CompleteRegister.snapshot completeReg
      let expectedStart : H2ServerStart :=
        { streamId := 1, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := #[] }
      let mut ok := true
      ok := (← checkEq "H2S7 teardown: exactly one start" (some expectedStart)
        (if starts.size == 1 then starts[0]? else none)) && ok
      ok := (← checkEq "H2S7 teardown: exactly one residual completion"
        1 completes.size) && ok
      match completes[0]? with
      | some complete => do
          ok := (← checkEq "H2S7 teardown: completion pairs start"
            expectedStart complete.start) && ok
          ok := (← checkLifecycle "H2S7 teardown lifecycle" (some .get)
            (some itemsTemplate) (.failure .transport)
            { requestBytes := 0, responseBytes := 0 } complete.lifecycle) && ok
      | none => ok := false
      let finalCompletes ← CompleteRegister.snapshot completeReg
      ok := (← checkEq "H2S7 teardown: no duplicate after gate release"
        1 finalCompletes.size) && ok
      pure ok

def runNewS7 : IO Bool := do
  let goaway ← runNewS7Goaway
  let teardown ← runNewS7Teardown
  pure (goaway && teardown)

/-! ## H2S8 — legacy/new precedence, single local, legacy-only control -/

inductive S8RouteKind where
  | mailbox
  | inline
deriving Repr

def s8NewLocal : LeanIn.Task.Local := makeLocal 7001 "h2s-new-seam-marker"

def s8LocalHandler (observations : Std.Mutex (Array LocalObservation)) :
    H2StreamingHandler Unit :=
  fun _ request => do
    let localCtx ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.«local»
    eio (observations.atomically do
      set ((← get).push
        { streamId := request.streamId, requestId := localCtx.requestId,
          trace := localCtx.trace, traceContext := localCtx.traceContext }))
    pure (responseOf 200 "ok".toUTF8)

def s8RunOnce (kind : S8RouteKind) (newPresent : Bool) : IO Bool := do
  let label := s!"H2S8 {reprStr kind} newPresent={newPresent}"
  let legacyLifecycles ← LifecycleRegister.new
  let legacyFactory ← FactoryRegister.new
  let starts ← StartRegister.new
  let completes ← CompleteRegister.new
  let newLocalCount ← Std.Mutex.new (0 : Nat)
  let observations ← Std.Mutex.new (#[] : Array LocalObservation)
  let newConfig : H2ServerTelemetry :=
    { onStart := fun start => StartRegister.record starts start
      onComplete := fun complete => CompleteRegister.record completes complete
      localContext := fun _ => do
        newLocalCount.atomically do set ((← get) + 1)
        pure (some s8NewLocal) }
  let serverTelemetry? : Option H2ServerTelemetry :=
    if newPresent then some newConfig else none
  let routeTemplate := matchingResolver #[ (.get, "/items/42") ]
  let legacyStreamLocal := some (recordingLocalFactory legacyFactory)
  let legacyObserver := LifecycleRegister.observer legacyLifecycles
  let optionsM : H2Options :=
    { telemetry := legacyObserver
      routeTemplate := routeTemplate
      streamLocal := legacyStreamLocal
      serverTelemetry := serverTelemetry? }
  let optionsI : H2InlineOptions :=
    { telemetry := legacyObserver
      routeTemplate := routeTemplate
      streamLocal := legacyStreamLocal
      serverTelemetry := serverTelemetry? }
  let handler := s8LocalHandler observations
  let runResult : Except IO.Error WireResponse ←
    match kind with
    | .mailbox =>
        match ← withH2Route 1 handler optionsM (simpleRequestClient s8Request) with
        | .ok response => pure (.ok response)
        | .error error => pure (.error error)
    | .inline =>
        match ← withH2InlineRoute 1 handler (fun _ => pure ()) optionsI
            (simpleRequestClient s8Request) with
        | { clientResult := .ok response, routeOutcome? := some (.ok ()), .. } =>
            pure (.ok response)
        | { clientResult := .ok _, routeOutcome? := some (.error error), .. } =>
            pure (.error error)
        | { clientResult := .ok _, routeOutcome? := none, .. } =>
            pure (.error (.userError "the inline route recorded no outcome"))
        | { clientResult := .error error, .. } => pure (.error error)
  match runResult with
  | .error error => do
      reportFailure s!"{label}: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok response => do
      let lifecycles ← LifecycleRegister.snapshot legacyLifecycles
      let factoryCalls ← FactoryRegister.snapshot legacyFactory
      let startsArr ← StartRegister.snapshot starts
      let completesArr ← CompleteRegister.snapshot completes
      let localCount ← newLocalCount.atomically do pure (← get)
      let obs ← observations.atomically do pure (← get)
      let expectedStart : H2ServerStart :=
        { streamId := 1, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := #[] }
      let expectedLifecycle : Http.Telemetry.ServerLifecycle :=
        { method := some .get, routeTemplate := some itemsTemplate,
          outcome := .response { code := 200 },
          bytes := { requestBytes := 0, responseBytes := 2 },
          durationMs := some 0 }
      let mut ok := true
      ok := (← checkResponse label 200 "ok".toUTF8 response) && ok
      ok := (← checkEq s!"{label}: one handler observation" 1 obs.size) && ok
      if newPresent then do
        ok := (← checkEq s!"{label}: legacy onServerComplete count is 0"
          0 lifecycles.size) && ok
        ok := (← checkEq s!"{label}: legacy streamLocal count is 0"
          0 factoryCalls.size) && ok
        ok := (← checkEq s!"{label}: new onStart count is 1" 1 startsArr.size) && ok
        ok := (← checkEq s!"{label}: new onComplete count is 1" 1 completesArr.size) && ok
        ok := (← checkEq s!"{label}: new localContext count is 1" 1 localCount) && ok
        ok := (← checkEq s!"{label}: new start record"
          (some expectedStart) (findStart? startsArr 1)) && ok
        match findComplete? completesArr 1 with
        | some complete => do
            ok := (← checkEq s!"{label}: new complete pairs start"
              expectedStart complete.start) && ok
            ok := (← checkLifecycle label (some .get) (some itemsTemplate)
              (.response { code := 200 }) { requestBytes := 0, responseBytes := 2 }
              complete.lifecycle) && ok
        | none => ok := false
        match obs[0]? with
        | some observation => do
            ok := (← checkLocalObservationMatches
              s!"{label}: handler sees the new local marker" s8NewLocal observation) && ok
            ok := (← checkTrue
              s!"{label}: handler never sees the legacy marker"
              (observation.trace != markerLocal.trace
                && observation.traceContext != markerTraceContext)) && ok
        | none => ok := false
      else do
        ok := (← checkEq s!"{label}: new onStart count is 0" 0 startsArr.size) && ok
        ok := (← checkEq s!"{label}: new onComplete count is 0" 0 completesArr.size) && ok
        ok := (← checkEq s!"{label}: new localContext count is 0" 0 localCount) && ok
        ok := (← checkEq s!"{label}: legacy onServerComplete count is 1"
          1 lifecycles.size) && ok
        match lifecycles[0]? with
        | some lifecycle => do
            ok := (← checkEq s!"{label}: legacy lifecycle method"
              expectedLifecycle.method lifecycle.method) && ok
            ok := (← checkEq s!"{label}: legacy lifecycle route template"
              expectedLifecycle.routeTemplate lifecycle.routeTemplate) && ok
            ok := (← checkEq s!"{label}: legacy lifecycle outcome"
              expectedLifecycle.outcome lifecycle.outcome) && ok
            ok := (← checkEq s!"{label}: legacy lifecycle bytes"
              expectedLifecycle.bytes lifecycle.bytes) && ok
            ok := (← checkTrue s!"{label}: legacy lifecycle duration present"
              (match lifecycle.durationMs with | some value => value >= 0 | none => false)) && ok
        | none => ok := false
        ok := (← checkEq s!"{label}: legacy streamLocal factory called once"
          #[{ streamId := 1, method := .get, routeTemplate := some itemsTemplate }]
          factoryCalls) && ok
        match obs[0]? with
        | some observation =>
            ok := (← checkLocalObservationMatches
              s!"{label}: handler sees the legacy marker" markerLocal observation) && ok
        | none => ok := false
      pure ok

def runNewS8 : IO Bool := do
  let mNew ← s8RunOnce .mailbox true
  let iNew ← s8RunOnce .inline true
  let mLegacy ← s8RunOnce .mailbox false
  let iLegacy ← s8RunOnce .inline false
  pure (mNew && iNew && mLegacy && iLegacy)

/-! ## H2S9 — hook failure semantics -/

def s9HookRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/42" }

def s9DrainClient (port : Nat) : LeanIn.Task.EAsync IO.Error (Array Frame) := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s9HookRequest.frame true]
  let frames ← drainAllFrames peer #[]
  try peer.close catch _ => pure ()
  pure frames

def s9ResponseDrainClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (WireResponse × Array Frame) := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _first ← peer.nextFrame
  let _second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[s9HookRequest.frame true]
  let response ← readResponse peer 1
  let frames ← drainAllFrames peer #[]
  try peer.close catch _ => pure ()
  pure (response, frames)

def routeErrorText? {α : Type} : Except IO.Error α → Option String
  | .error error => some (describeErrorText error)
  | .ok _ => none


def runNewS9StartThrows : IO Bool := do
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let localCount ← Std.Mutex.new (0 : Nat)
  let handlerCount ← Std.Mutex.new (0 : Nat)
  let failuresReg ← Std.Mutex.new (#[] : Array FailureObservation)
  let config : H2ServerTelemetry :=
    { onStart := fun start => do
        StartRegister.record startReg start
        throw (IO.userError "scripted onStart hook failure")
      onComplete := fun complete => CompleteRegister.record completeReg complete
      localContext := fun _ => do
        localCount.atomically do set ((← get) + 1)
        pure none }
  let handler : H2StreamingHandler Unit := fun _ _ => do
    eio (handlerCount.atomically do set ((← get) + 1))
    pure (responseOf 200 "ok".toUTF8)
  let routeResult ← withH2RouteObservingFailures 1 handler failuresReg
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.get, "/items/42") ] }
    (s9DrainClient)
  let failures ← snapshotFailures failuresReg
  let routeErr? := routeErrorText? routeResult
  let starts ← StartRegister.snapshot startReg
  let completes ← CompleteRegister.snapshot completeReg
  let localCountVal ← localCount.atomically do pure (← get)
  let handlerCalls ← handlerCount.atomically do pure (← get)
  let mut ok := true
  ok := (← checkEq "H2S9 onStart throw: start count is 1" 1 starts.size) && ok
  ok := (← checkEq "H2S9 onStart throw: complete count is 0" 0 completes.size) && ok
  ok := (← checkEq "H2S9 onStart throw: local count is 0" 0 localCountVal) && ok
  ok := (← checkEq "H2S9 onStart throw: handler count is 0" 0 handlerCalls) && ok
  ok := (← checkTrue "H2S9 onStart throw: exception reaches the route failure path"
    (errorsContain "scripted onStart hook failure" failures routeErr?)) && ok
  let finalCompletes ← CompleteRegister.snapshot completeReg
  ok := (← checkEq "H2S9 onStart throw: no lingering completion" 0 finalCompletes.size) && ok
  pure ok

def runNewS9LocalThrows : IO Bool := do
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let localCount ← Std.Mutex.new (0 : Nat)
  let handlerCount ← Std.Mutex.new (0 : Nat)
  let failuresReg ← Std.Mutex.new (#[] : Array FailureObservation)
  let config : H2ServerTelemetry :=
    { onStart := fun start => StartRegister.record startReg start
      onComplete := fun complete => CompleteRegister.record completeReg complete
      localContext := fun _ => do
        localCount.atomically do set ((← get) + 1)
        throw (IO.userError "scripted localContext hook failure") }
  let handler : H2StreamingHandler Unit := fun _ _ => do
    eio (handlerCount.atomically do set ((← get) + 1))
    pure (responseOf 200 "ok".toUTF8)
  let routeResult ← withH2RouteObservingFailures 1 handler failuresReg
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.get, "/items/42") ] }
    (s9DrainClient)
  let failures ← snapshotFailures failuresReg
  let routeErr? := routeErrorText? routeResult
  let starts ← StartRegister.snapshot startReg
  let completes ← CompleteRegister.snapshot completeReg
  let localCountVal ← localCount.atomically do pure (← get)
  let handlerCalls ← handlerCount.atomically do pure (← get)
  let expectedStart : H2ServerStart :=
    { streamId := 1, parseRefusal := false, method? := some .get,
      routeTemplate? := some itemsTemplate, headers := #[] }
  let mut ok := true
  ok := (← checkEq "H2S9 localContext throw: start count is 1" 1 starts.size) && ok
  ok := (← checkEq "H2S9 localContext throw: local count is 1" 1 localCountVal) && ok
  ok := (← checkEq "H2S9 localContext throw: handler count is 0" 0 handlerCalls) && ok
  ok := (← checkEq "H2S9 localContext throw: complete count is 1" 1 completes.size) && ok
  match completes[0]? with
  | some complete => do
      ok := (← checkEq "H2S9 localContext throw: completion pairs start"
        expectedStart complete.start) && ok
      ok := (← checkTrue "H2S9 localContext throw: completion has a failure outcome"
        (outcomeIsFailure complete.lifecycle.outcome)) && ok
      ok := (← checkTrue "H2S9 localContext throw: completion carries present duration"
        (match complete.lifecycle.durationMs with
          | some value => value >= 0
          | none => false)) && ok
      ok := (← checkEq "H2S9 localContext throw: zero payload bytes"
        ({ requestBytes := 0, responseBytes := 0 } : Http.Telemetry.PayloadBytes)
        complete.lifecycle.bytes) && ok
  | none => ok := false
  ok := (← checkTrue "H2S9 localContext throw: exception reaches the route failure path"
    (errorsContain "scripted localContext hook failure" failures routeErr?)) && ok
  let finalCompletes ← CompleteRegister.snapshot completeReg
  ok := (← checkEq "H2S9 localContext throw: no second completion at teardown"
    1 finalCompletes.size) && ok
  pure ok

def runNewS9CompleteThrows : IO Bool := do
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let localCount ← Std.Mutex.new (0 : Nat)
  let handlerCount ← Std.Mutex.new (0 : Nat)
  let failuresReg ← Std.Mutex.new (#[] : Array FailureObservation)
  let config : H2ServerTelemetry :=
    { onStart := fun start => StartRegister.record startReg start
      onComplete := fun complete => do
        CompleteRegister.record completeReg complete
        throw (IO.userError "scripted onComplete hook failure")
      localContext := fun _ => do
        localCount.atomically do set ((← get) + 1)
        pure none }
  let handler : H2StreamingHandler Unit := fun _ _ => do
    eio (handlerCount.atomically do set ((← get) + 1))
    pure (responseOf 200 "ok".toUTF8)
  let routeResult ← withH2RouteObservingFailures 1 handler failuresReg
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.get, "/items/42") ] }
    s9ResponseDrainClient
  let failures ← snapshotFailures failuresReg
  let routeErr? := routeErrorText? routeResult
  let response? : Option WireResponse :=
    match routeResult with
    | .ok value => some value.1
    | .error _ => none
  let starts ← StartRegister.snapshot startReg
  let completes ← CompleteRegister.snapshot completeReg
  let localCountVal ← localCount.atomically do pure (← get)
  let handlerCalls ← handlerCount.atomically do pure (← get)
  let expectedStart : H2ServerStart :=
    { streamId := 1, parseRefusal := false, method? := some .get,
      routeTemplate? := some itemsTemplate, headers := #[] }
  let mut ok := true
  match response? with
  | some response =>
      ok := (← checkResponse "H2S9 onComplete throw: response is unchanged"
        200 "ok".toUTF8 response) && ok
  | none => do
      reportFailure "H2S9 onComplete throw: response is unchanged"
        "no response was read"
      ok := false
  ok := (← checkEq "H2S9 onComplete throw: start count is 1" 1 starts.size) && ok
  ok := (← checkEq "H2S9 onComplete throw: handler count is 1" 1 handlerCalls) && ok
  ok := (← checkEq "H2S9 onComplete throw: local count is 1" 1 localCountVal) && ok
  ok := (← checkEq "H2S9 onComplete throw: complete count is 1" 1 completes.size) && ok
  match completes[0]? with
  | some complete => do
      ok := (← checkEq "H2S9 onComplete throw: completion pairs start"
        expectedStart complete.start) && ok
      ok := (← checkLifecycle "H2S9 onComplete throw lifecycle" (some .get)
        (some itemsTemplate) (.response { code := 200 })
        { requestBytes := 0, responseBytes := 2 } complete.lifecycle) && ok
  | none => ok := false
  ok := (← checkTrue "H2S9 onComplete throw: exception reaches the route failure path"
    (errorsContain "scripted onComplete hook failure" failures routeErr?)) && ok
  let finalCompletes ← CompleteRegister.snapshot completeReg
  ok := (← checkEq "H2S9 onComplete throw: no second or orphan completion at teardown"
    1 finalCompletes.size) && ok
  pure ok

def runNewS9 : IO Bool := do
  let a ← runNewS9StartThrows
  let b ← runNewS9LocalThrows
  let c ← runNewS9CompleteThrows
  pure (a && b && c)

/-! ## H2S10 — trailer and sink route-family coverage -/

inductive S10Shape where
  | groupTrailers
  | inlineTrailers
  | singleTrailers
  | groupSink
  | inlineSink
  | singleSink

def s10ShapeLabel : S10Shape → String
  | .groupTrailers => "H2S10 group trailers"
  | .inlineTrailers => "H2S10 inline trailers"
  | .singleTrailers => "H2S10 single trailers"
  | .groupSink => "H2S10 group sink"
  | .inlineSink => "H2S10 inline sink"
  | .singleSink => "H2S10 single sink"

def s10Request : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := telemetryAuthority,
    path := "/items/42", regular := #[("x-family", "one")] }

def s10ResponseBody : ByteArray := "ok".toUTF8

def pinnedRouteOutcome (result : Except LeanIn.Runtime.PinnedServeFailure Unit) :
    Except IO.Error Unit :=
  match result with
  | .ok () => .ok ()
  | .error failure => .error (.userError (describePinnedFailure failure))

def runNewS10One (shape : S10Shape) : IO Bool := do
  let label := s10ShapeLabel shape
  let startReg ← StartRegister.new
  let completeReg ← CompleteRegister.new
  let localCount ← Std.Mutex.new (0 : Nat)
  let config : H2ServerTelemetry :=
    { onStart := fun start => StartRegister.record startReg start
      onComplete := fun complete => CompleteRegister.record completeReg complete
      localContext := fun start => do
        localCount.atomically do set ((← get) + 1)
        pure (some (localForStart 600 start)) }
  let optionsGroup : H2Options :=
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.get, "/items/42") ] }
  let optionsInline : H2InlineOptions :=
    { serverTelemetry := some config
      routeTemplate := newResolver #[ (.get, "/items/42") ] }
  let trailerHeader ← match Http.Header.of? "x-trailer" "done" with
    | .ok header => pure header
    | .error error => throw (IO.userError s!"cannot build the trailer header: {reprStr error}")
  let trailerHandler : H2TrailerStreamingHandler Unit :=
    fun _ _ => pure { head := responseOf 200 s10ResponseBody,
                      trailers := #[trailerHeader] }
  let sinkHandler : H2ResponsePlanHandler Unit :=
    fun _ _ => do
      let head : Http.Server.StreamingResponseHead :=
        { version := Version.http11, status := { code := 200 }, headers := #[] }
      let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
        let _ ← H2ResponseSink.write sink s10ResponseBody
        let _ ← H2ResponseSink.end sink
        pure ()
      pure (.streaming head { trailers := #[], produce := producer })
  let outcome ← match shape with
    | .groupTrailers =>
        withH2RouteTask 1 (simpleRequestClient s10Request)
          (fun executor address announce => do
            let (_carriers, outcome) ←
              serveH2CarrierGroupPinnedStreamingTrailers executor () 1 address
                trailerHandler (fun _ => pure ()) optionsGroup
                (count? := some 1)
                (announce := fun bound _ => announce bound)
            pure outcome)
    | .inlineTrailers =>
        withH2RouteTask 1 (simpleRequestClient s10Request)
          (fun executor address announce => do
            let (_carriers, outcome) ←
              serveH2CarrierGroupPinnedStreamingInlineTrailers executor () 1 address
                trailerHandler (fun _ => pure ()) optionsInline
                (count? := some 1)
                (announce := fun bound _ => announce bound)
            pure outcome)
    | .singleTrailers =>
        withH2RouteTask 1 (simpleRequestClient s10Request)
          (fun executor address announce => do
            let result ← LeanIn.Runtime.withCarrierLoop fun loop =>
              serveH2SinglePinnedStreamingTrailers loop executor () address
                trailerHandler (fun _ => pure ()) optionsInline
                (count? := some 1)
                (announce := fun bound _ => announce bound)
            pure (pinnedRouteOutcome result))
    | .groupSink =>
        withH2RouteTask 1 (simpleRequestClient s10Request)
          (fun executor address announce => do
            let (_carriers, outcome) ←
              serveH2CarrierGroupPinnedStreamingSink executor () 1 address
                sinkHandler (fun _ => pure ()) optionsGroup
                (count? := some 1)
                (announce := fun bound _ => announce bound)
            pure outcome)
    | .inlineSink =>
        withH2RouteTask 1 (simpleRequestClient s10Request)
          (fun executor address announce => do
            let (_carriers, outcome) ←
              serveH2CarrierGroupPinnedStreamingInlineSink executor () 1 address
                sinkHandler (fun _ => pure ()) optionsInline
                (count? := some 1)
                (announce := fun bound _ => announce bound)
            pure outcome)
    | .singleSink =>
        withH2RouteTask 1 (simpleRequestClient s10Request)
          (fun executor address announce => do
            let result ← LeanIn.Runtime.withCarrierLoop fun loop =>
              serveH2SinglePinnedStreamingSink loop executor () address
                sinkHandler (fun _ => pure ()) optionsInline
                (count? := some 1)
                (announce := fun bound _ => announce bound)
            pure (pinnedRouteOutcome result))
  match outcome with
  | .error error => do
      reportFailure s!"{label}: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok response => do
      let starts ← StartRegister.snapshot startReg
      let completes ← CompleteRegister.snapshot completeReg
      let count ← localCount.atomically do pure (← get)
      let expectedStart : H2ServerStart :=
        { streamId := 1, parseRefusal := false, method? := some .get,
          routeTemplate? := some itemsTemplate, headers := s10Request.regular }
      let isTrailer :=
        match shape with
        | .groupTrailers | .inlineTrailers | .singleTrailers => true
        | _ => false
      let mut ok := true
      ok := (← checkResponse label 200 s10ResponseBody response) && ok
      if isTrailer then
        ok := (← checkEq s!"{label}: trailers are unchanged"
          #[( "x-trailer", "done")] response.trailers) && ok
      else
        ok := (← checkEq s!"{label}: sink response carries no trailers"
          (#[] : Array (String × String)) response.trailers) && ok
      ok := (← checkEq s!"{label}: one start" 1 starts.size) && ok
      ok := (← checkEq s!"{label}: start carries streamId, method, template, decoded headers"
        (some expectedStart) (findStart? starts 1)) && ok
      ok := (← checkEq s!"{label}: one complete" 1 completes.size) && ok
      match findComplete? completes 1 with
      | some complete => do
          ok := (← checkEq s!"{label}: complete pairs start"
            expectedStart complete.start) && ok
          ok := (← checkLifecycle label (some .get) (some itemsTemplate)
            (.response { code := 200 })
            { requestBytes := 0, responseBytes := s10ResponseBody.size }
            complete.lifecycle) && ok
          ok := (← checkStartNoRaw s!"{label}: start, complete, and lifecycle carry no raw path"
            "/items/42" complete.start complete) && ok
      | none => ok := false
      ok := (← checkEq s!"{label}: localContext called once" 1 count) && ok
      pure ok

def runNewS10 : IO Bool := do
  let mut ok := true
  let shapes : Array S10Shape :=
    #[.groupTrailers, .inlineTrailers, .singleTrailers,
      .groupSink, .inlineSink, .singleSink]
  for shape in shapes do
    ok := (← runNewS10One shape) && ok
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
  let h2s1 ← runNewS1
  let h2s2 ← runNewS2
  let h2s3 ← runNewS3
  let h2s4 ← runNewS4
  let h2s5 ← runNewS5
  let h2s6 ← runNewS6
  let h2s7 ← runNewS7
  let h2s8 ← runNewS8
  let h2s9 ← runNewS9
  let h2s10 ← runNewS10
  pure (h2t1 && h2t2 && h2t3 && h2t4 && h2t5 && h2t6 && h2t7 && h2t8 && h2t9
    && h2s1 && h2s2 && h2s3 && h2s4 && h2s5 && h2s6 && h2s7 && h2s8 && h2s9 && h2s10)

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

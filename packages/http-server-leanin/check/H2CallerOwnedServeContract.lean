/-
  Caller-owned HTTP/2 serve route check.

  Actor: a check-owned raw HTTP/2 loopback client and a public consumer of
  `HttpServerLeanin.serveH2SinglePinnedStreaming` running on a caller-owned `CarrierLoop` created with
  `LeanIn.Runtime.withCarrierLoop`; `onFailure` callbacks record into a check-owned register and
  gates and latches are check-owned.

  Boundary: the public `HttpServerLeanin.serveH2SinglePinnedStreaming` entry point, the announced loopback
  `127.0.0.1` address, the raw h2c wire exchange, the returned
  `Except LeanIn.Runtime.PinnedServeFailure Unit`, the handler's check-owned registers and TIDs,
  the `onFailure` register, and public `executor.stop`. Nothing inside the adapter, connection
  machine, or runtime is reached.

  Rows:
    `caller-owned-route` — a dedicated route task serves a loopback h2c exchange with
      non-default `H2InlineOptions.serverSettings`; the announce captures the `ListenerRoute`
      `.exclusive`, the server SETTINGS frame carries the configured settings, the response
      carries the constructed 200-byte fixed body with explicit `Content-Length`, the client's
      received-frame log contains stream-1 HEADERS and DATA response frames, `onFailure` records
      one clean-close connection row, and the route returns `.ok ()`.
    `refusal-control` — a stopped executor returns `.error (.refused .stoppedLane)`, a non-owner
      calling thread returns `.error (.refused .nonOwner)`, and an owning thread whose loop is not
      registered as its carrier loop returns `.error (.refused .unregisteredThread)`, each with no
      announce and no body launched, paired in the same run with a valid loopback serve capturing
      the `.exclusive` route, invoking the shared handler once, returning `.ok ()`, and serving
      the fixed response.
    `stop-drain` — executor stop while an accepted connection's handler is parked leaves the route
      in flight until the handler's gate is released and the body's stop-closed terminal settles;
      the route returns `.error (.failed)` with the typed closed-await settlement error, the raw
      client observes no response frame and the connection-closed error, and the failure register
      stays empty.
    `owner-lane` — two connections with `count? := some 2` and default `H2InlineOptions` run their
      inline handlers on the route-call thread's worker-0 owner lane; the second connection's
      request completes while the first handler is parked, both handler entry TIDs equal the
      route-call TID, the handler events record started then completed in order, and the route
      returns `.ok ()` with two clean-close connection failures.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-caller-owned-serve-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-caller-owned-serve-contract'
-/
import Http.H2
import Http.Server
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

namespace H2CallerOwnedServeContract

/-! ## Shared check-owned fixed body, response, and assertions -/

def fixedBodySize : Nat := 200

def fixedBody : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < fixedBodySize do
      out := out.push ((i * 37 + 11) % 251).toUInt8
      i := i + 1
    return out

def responseWithLength (status : Nat) (body : ByteArray) : IO Http.Server.Response := do
  match Http.Header.of? "Content-Length" (toString body.size) with
  | .ok header =>
      pure { status := { code := status }, headers := #[header],
             body := some (finiteSource body) }
  | .error error =>
      throw (IO.userError s!"the check's Content-Length header is invalid: {reprStr error}")

def fixedResponse : IO Http.Server.Response := responseWithLength 200 fixedBody

def contentLengthFields (response : WireResponse) : Array (String × String) :=
  response.fields.filter fun field => field.1 == "content-length"

def checkFixedResponse (label : String) (response : WireResponse) : IO Bool := do
  let mut ok := true
  ok := (← checkStatus s!"{label}: status 200" 200 response) && ok
  ok := (← checkEq
    s!"{label}: explicit Content-Length names the constructed fixed body's octet length"
    #[("content-length", toString fixedBody.size)] (contentLengthFields response)) && ok
  ok := (← checkEqBytes
    s!"{label}: response body equals the constructed fixed 200-byte body"
    fixedBody response.body) && ok
  pure ok

def responseFramesFor (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  (streamFramesFor frames streamId).filter fun frame =>
    frame.frameType == .headers || frame.frameType == .data

def checkExclusiveRoute (label : String)
    (route? : Option LeanIn.Runtime.ListenerRoute) : IO Bool :=
  match route? with
  | some .exclusive => do
      reportPass label
      pure true
  | some .reuseport => do
      reportFailure label "observed .reuseport"
      pure false
  | some .handoff => do
      reportFailure label "observed .handoff"
      pure false
  | none => do
      reportFailure label "no ListenerRoute was captured"
      pure false

def cleanCloseDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport Http.H2.TransportError.closed) :
    Http.H2.Server.ServerError)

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

def checkRouteOk (label : String)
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

def checkRouteRefused (label : String) (expected : LeanIn.Runtime.PinnedServeRefusal)
    (outcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)) : IO Bool :=
  match outcome? with
  | some (.error (.refused refusal)) =>
      checkEq label expected refusal
  | some (.error (.failed cause)) => do
      reportFailure label
        s!"expected .error (.refused {reprStr expected}), got .error (.failed ({describeErrorText cause}))"
      pure false
  | some (.ok ()) => do
      reportFailure label s!"expected .error (.refused {reprStr expected}), got .ok ()"
      pure false
  | none => do
      reportFailure label "no route outcome was recorded"
      pure false

def checkAnnouncedLoopback (label : String)
    (announced? : Option Std.Net.SocketAddress) : IO Bool :=
  match announced? with
  | some (.v4 bound) =>
      let addressOk := bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0
      if addressOk then do
        reportPass label
        pure true
      else do
        reportFailure label
          s!"observed address {toString bound.addr} and port {bound.port.toNat}"
        pure false
  | some address => do
      reportFailure label s!"observed {toString address}"
      pure false
  | none => do
      reportFailure label "no announced address was recorded"
      pure false

def nondefaultSettings : Http.H2.ServerSettings :=
  { maxFrameSize := 20000, initialWindowSize := 1234, maxConcurrentStreams := some 7 }

def nondefaultOptions : H2InlineOptions := { serverSettings := nondefaultSettings }

def checkInlineServerSettingsFrame (label : String) (options : H2InlineOptions)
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
        let expected := Http.H2.Server.advertisedSettings options.serverSettings
        if settings == expected then do
          reportPass label
          pure true
        else do
          reportFailure label s!"expected settings {reprStr expected}, got {reprStr settings}"
          pure false

/-! ## Check-owned condition latch -/

structure Latch where
  state : Std.Mutex Bool
  cv : Std.Condvar

def Latch.new : IO Latch := do
  let state ← Std.Mutex.new false
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Latch.signal (latch : Latch) : IO Unit :=
  latch.state.atomically do
    set true
    latch.cv.notifyAll

def Latch.wait (latch : Latch) : IO Unit :=
  latch.state.atomicallyOnce latch.cv (pred := do return (← get)) (k := pure ())

def Latch.isSet (latch : Latch) : IO Bool :=
  latch.state.atomically do pure (← get)

/-! ## Requests and fixed handler -/

def routeRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.caller", path := "/route" }

def controlRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.caller",
    path := "/control" }

def stopDrainRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.caller", path := "/parked" }

def firstRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.caller", path := "/first" }

def secondRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.caller", path := "/second" }

def fixedHandler : H2StreamingHandler Unit := fun _ _ => do
  let response ← eio fixedResponse
  pure response

def countHandler (invocations : IO.Ref Nat) : H2StreamingHandler Unit :=
  fun _ _ => do
    eio (invocations.modify fun count => count + 1)
    let response ← eio fixedResponse
    pure response

/-! ## Caller-owned route runner -/

structure SharedRouteRun (α : Type) where
  clientResult : Except IO.Error α
  routeOutcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)
  announced? : Option Std.Net.SocketAddress
  announcedRoute? : Option LeanIn.Runtime.ListenerRoute
  announceCount : Nat
  failures : Array FailureObservation

def withSharedRoute {α : Type} (connections : Nat)
    (handler : H2StreamingHandler Unit)
    (failures : Std.Mutex (Array FailureObservation))
    (options : H2InlineOptions := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (SharedRouteRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let announcedRouteRef ← IO.mkRef (none : Option LeanIn.Runtime.ListenerRoute)
  let announceCountRef ← IO.mkRef (0 : Nat)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let result ← LeanIn.Runtime.withCarrierLoop fun loop =>
          serveH2SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0) handler
            (recordFailure failures) options
            (count? := some connections)
            (announce := fun address route => do
              announcedRef.set (some address)
              announcedRouteRef.set (some route)
              announceCountRef.modify fun count => count + 1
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
      let failuresSnapshot ← snapshotFailures failures
      let announced? ← announcedRef.get
      let announcedRoute? ← announcedRouteRef.get
      let announceCount ← announceCountRef.get
      let routeOutcome? ← routeOutcomeRef.get
      pure { clientResult := .error error, routeOutcome? := routeOutcome?,
             announced? := announced?, announcedRoute? := announcedRoute?,
             announceCount := announceCount, failures := failuresSnapshot }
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
      let failuresSnapshot ← snapshotFailures failures
      let announced? ← announcedRef.get
      let announcedRoute? ← announcedRouteRef.get
      let announceCount ← announceCountRef.get
      let routeOutcome? ← routeOutcomeRef.get
      pure { clientResult := outcome, routeOutcome? := routeOutcome?,
             announced? := announced?, announcedRoute? := announcedRoute?,
             announceCount := announceCount, failures := failuresSnapshot }

/-! ## Raw client exchange -/

structure CallerOwnedObservations where
  firstFrame : Frame
  secondFrame : Frame
  response : WireResponse
  frames : Array Frame

def callerOwnedClient (request : RequestSpec) (port : Nat) :
    LeanIn.Task.EAsync IO.Error CallerOwnedObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[request.frame true]
  let response ← readResponse peer request.streamId
  let frames ← eio peer.log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, response := response,
         frames := frames }

/-! ## Row 1 — `caller-owned-route` -/

def runCallerOwnedRoute : IO Bool := do
  let label := "caller-owned-route"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let run ← withSharedRoute 1 fixedHandler failures nondefaultOptions
      (callerOwnedClient routeRequest)
    match run.clientResult with
    | .error error =>
        reportFailure s!"{label}: the route and client complete" (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkExclusiveRoute
          s!"{label}: the announce listener route is .exclusive"
          run.announcedRoute?) && ok
        ok := (← checkEq s!"{label}: announce was called once" 1 run.announceCount) && ok
        ok := (← checkInlineServerSettingsFrame
          s!"{label}: the server's initial SETTINGS frame carries the configured settings"
          nondefaultOptions observed.firstFrame) && ok
        ok := (← checkSettingsAckFrame
          s!"{label}: the server acknowledges the client's SETTINGS"
          observed.secondFrame) && ok
        ok := (← checkFixedResponse label observed.response) && ok
        let responseFrames := responseFramesFor observed.frames routeRequest.streamId
        ok := (← checkTrue
          s!"{label}: the response-frame detector finds nonempty response frames for stream 1"
          (!responseFrames.isEmpty)) && ok
        ok := (← checkEq
          s!"{label}: the stream 1 response frames include HEADERS and DATA frames"
          (true, true)
          (responseFrames.any (fun frame => frame.frameType == .headers),
           responseFrames.any (fun frame => frame.frameType == .data))) && ok
        ok := (← checkEq
          s!"{label}: the failure register records exactly one clean-close connection failure"
          #[FailureObservation.connection cleanCloseDetail] run.failures) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## Row 2 — `refusal-control` -/

def runStoppedLaneRefusal : IO Bool := do
  let label := "refusal-control stopped lane"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let invocations ← IO.mkRef (0 : Nat)
    let announceCount ← IO.mkRef (0 : Nat)
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    executor.stop
    let outcome ← LeanIn.Runtime.withCarrierLoop fun loop =>
      serveH2SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0) (countHandler invocations)
        (recordFailure failures) ({} : H2InlineOptions)
        (announce := fun _ _ => announceCount.modify fun count => count + 1)
    try executor.stop catch _error => pure ()
    LeanIn.Runtime.Io.stop
    let mut ok := true
    ok := (← checkRouteRefused
      s!"{label}: a stopped executor is refused with .error (.refused .stoppedLane)"
      LeanIn.Runtime.PinnedServeRefusal.stoppedLane (some outcome)) && ok
    ok := (← checkEq s!"{label}: announce was never called" 0 (← announceCount.get)) && ok
    ok := (← checkEq s!"{label}: no handler or body was launched" 0
      (← invocations.get)) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup failure"
      (describeErrorText error)
    pure false

def runNonOwnerRefusal : IO Bool := do
  let label := "refusal-control non-owner loop"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let invocations ← IO.mkRef (0 : Nat)
    let announceCount ← IO.mkRef (0 : Nat)
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let probeOutcomeRef ← IO.mkRef
      (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
    let probeFailureRef ← IO.mkRef (none : Option String)
    LeanIn.Runtime.withCarrierLoop fun loop => do
      let probeTask : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
          let outcome ← serveH2SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0)
            (countHandler invocations) (recordFailure failures)
            ({} : H2InlineOptions)
            (announce := fun _ _ => announceCount.modify fun count => count + 1)
          probeOutcomeRef.set (some outcome))
        _root_.Task.Priority.dedicated
      match ← IO.wait probeTask with
      | .ok () => pure ()
      | .error error =>
          if (← probeFailureRef.get).isNone then
            probeFailureRef.set (some (describeErrorText error))
          pure ()
    try executor.stop catch _error => pure ()
    LeanIn.Runtime.Io.stop
    let mut ok := true
    ok := (← checkEq s!"{label}: the probe reported no setup exception"
      (none : Option String) (← probeFailureRef.get)) && ok
    ok := (← checkRouteRefused
      s!"{label}: a non-owner calling thread is refused with .error (.refused .nonOwner)"
      LeanIn.Runtime.PinnedServeRefusal.nonOwner (← probeOutcomeRef.get)) && ok
    ok := (← checkEq s!"{label}: announce was never called" 0 (← announceCount.get)) && ok
    ok := (← checkEq s!"{label}: no handler or body was launched" 0
      (← invocations.get)) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runRefusalValidControl : IO Bool := do
  let label := "refusal-control valid control"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let invocations ← IO.mkRef (0 : Nat)
    let run ← withSharedRoute 1 (countHandler invocations) failures ({} : H2InlineOptions)
      (callerOwnedClient controlRequest)
    match run.clientResult with
    | .error error =>
        reportFailure s!"{label}: the route and client complete" (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkExclusiveRoute
          s!"{label}: the announce listener route is .exclusive"
          run.announcedRoute?) && ok
        ok := (← checkEq s!"{label}: announce was called once" 1 run.announceCount) && ok
        ok := (← checkInlineServerSettingsFrame
          s!"{label}: the server's initial SETTINGS frame carries the default settings"
          ({} : H2InlineOptions) observed.firstFrame) && ok
        ok := (← checkSettingsAckFrame
          s!"{label}: the server acknowledges the client's SETTINGS"
          observed.secondFrame) && ok
        ok := (← checkFixedResponse label observed.response) && ok
        ok := (← checkEq s!"{label}: the handler was invoked once" 1
          (← invocations.get)) && ok
        ok := (← checkEq
          s!"{label}: the failure register records exactly one clean-close connection failure"
          #[FailureObservation.connection cleanCloseDetail] run.failures) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runUnregisteredLoopRefusal : IO Bool := do
  let label := "refusal-control unregistered loop"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let invocations ← IO.mkRef (0 : Nat)
    let announceCount ← IO.mkRef (0 : Nat)
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let probeOutcomeRef ← IO.mkRef
      (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
    let probeFailureRef ← IO.mkRef (none : Option String)
    let cleanupFailureRef ← IO.mkRef (none : Option String)
    let probeTask : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
        let loop ← LeanIn.Runtime.Io.CarrierLoop.new
        let cleanup : IO Unit := do
          try
            loop.shutdownAndFree
          catch error =>
            cleanupFailureRef.set (some (describeErrorText error))
        try
          let outcome ← serveH2SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0)
            (countHandler invocations) (recordFailure failures)
            ({} : H2InlineOptions)
            (announce := fun _ _ => announceCount.modify fun count => count + 1)
          probeOutcomeRef.set (some outcome)
        finally
          cleanup)
      _root_.Task.Priority.dedicated
    match ← IO.wait probeTask with
    | .ok () => pure ()
    | .error error =>
        if (← probeFailureRef.get).isNone then
          probeFailureRef.set (some (describeErrorText error))
        pure ()
    try executor.stop catch _error => pure ()
    LeanIn.Runtime.Io.stop
    let mut ok := true
    ok := (← checkEq s!"{label}: the probe reported no setup exception"
      (none : Option String) (← probeFailureRef.get)) && ok
    ok := (← checkEq s!"{label}: the loop cleanup reported no failure"
      (none : Option String) (← cleanupFailureRef.get)) && ok
    ok := (← checkRouteRefused
      s!"{label}: an owning thread without a registered carrier loop is refused with .error (.refused .unregisteredThread)"
      LeanIn.Runtime.PinnedServeRefusal.unregisteredThread (← probeOutcomeRef.get)) && ok
    ok := (← checkEq s!"{label}: announce was never called" 0 (← announceCount.get)) && ok
    ok := (← checkEq s!"{label}: no handler or body was launched" 0
      (← invocations.get)) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runRefusalControl : IO Bool := do
  let stoppedOk ← runStoppedLaneRefusal
  let nonOwnerOk ← runNonOwnerRefusal
  let unregisteredOk ← runUnregisteredLoopRefusal
  let controlOk ← runRefusalValidControl
  pure (stoppedOk && nonOwnerOk && unregisteredOk && controlOk)

/-! ## Row 3 — `stop-drain` -/

def stopDrainCloseDetail : String :=
  "the server closed before the requested stream responses completed: [(1, false)]"

inductive StopDrainReadOutcome where
  | response (response : WireResponse)
  | userError (message : String)
  | otherError (detail : String)

structure StopDrainClientObservation where
  firstFrame : Frame
  secondFrame : Frame
  frames : Array Frame
  readOutcome : StopDrainReadOutcome

def stopDrainClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error StopDrainClientObservation := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[stopDrainRequest.frame true]
  let readOutcome : StopDrainReadOutcome ←
    try
      let response ← readResponse peer stopDrainRequest.streamId
      pure (.response response)
    catch error =>
      match error with
      | .userError message => pure (.userError message)
      | other => pure (.otherError (toString other))
  let frames ← eio peer.log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame,
         frames := frames, readOutcome := readOutcome }

def checkResponseFramesAbsent (label : String) (frames : Array Frame)
    (streamId : UInt32) : IO Bool :=
  let found := responseFramesFor frames streamId
  if found.isEmpty then do
    reportPass label
    pure true
  else do
    reportFailure label s!"observed {describeFrames found}"
    pure false

def checkStopDrainRouteFailed (label : String)
    (outcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)) : IO Bool :=
  match outcome? with
  | some (.error (.failed cause)) =>
      match cause with
      | .userError message =>
          if message == LeanIn.Runtime.pinnedClosedMessage then do
            reportPass label
            pure true
          else do
            reportFailure label
              s!"expected .failed (.userError {reprStr LeanIn.Runtime.pinnedClosedMessage}), got .failed (.userError {reprStr message})"
            pure false
      | other => do
          reportFailure label
            s!"expected .failed (.userError {reprStr LeanIn.Runtime.pinnedClosedMessage}), got .failed ({describeErrorText other})"
          pure false
  | some (.error (.refused refusal)) => do
      reportFailure label
        s!"expected .failed (.userError {reprStr LeanIn.Runtime.pinnedClosedMessage}), got .refused ({reprStr refusal})"
      pure false
  | some (.ok ()) => do
      reportFailure label
        s!"expected .failed (.userError {reprStr LeanIn.Runtime.pinnedClosedMessage}), got .ok ()"
      pure false
  | none => do
      reportFailure label "no route outcome was recorded"
      pure false

structure StopDrainControl where
  routeDoneAfterStop : Bool
  handlerCompletedAfterStop : Bool

def runStopDrain : IO Bool := do
  let label := "stop-drain"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let entryLatch ← Latch.new
    let completedLatch ← Latch.new
    let gate ← Gate.new
    let handler : H2StreamingHandler Unit := fun _ request => do
      if request.head.path != stopDrainRequest.path then
        throw (IO.userError
          s!"the stop-drain handler received an unexpected path: {request.head.path}")
      eio (entryLatch.signal)
      Gate.wait gate
      eio (completedLatch.signal)
      let response ← eio fixedResponse
      pure response
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
    let routeOutcomeRef ← IO.mkRef
      (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
    let routeDoneRef ← IO.mkRef (false : Bool)
    let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
        try
          let result ← LeanIn.Runtime.withCarrierLoop fun loop =>
            serveH2SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0) handler
              (recordFailure failures) ({} : H2InlineOptions) (count? := some 1)
              (announce := fun address _ => do
                announcedRef.set (some address)
                Announce.publish announce address)
          routeOutcomeRef.set (some result)
          routeDoneRef.set true
          match result with
          | .ok () => pure ()
          | .error failure => throw (IO.userError (describePinnedFailure failure))
        catch error =>
          routeDoneRef.set true
          throw error)
      _root_.Task.Priority.dedicated
    Announce.watch announce server
    match ← Announce.wait announce with
    | .error error => do
        reportFailure s!"{label}: the route publishes its loopback address"
          (describeErrorText error)
        try executor.stop catch _error => pure ()
        let _ ← IO.wait server
        LeanIn.Runtime.Io.stop
        pure false
    | .ok address => do
        let mut ok := true
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          (some address)) && ok
        let port :=
          match address with
          | .v4 bound => bound.port.toNat
          | .v6 bound => bound.port.toNat
        let controller : _root_.Task (Except IO.Error StopDrainControl) ← IO.asTask (do
            entryLatch.wait
            executor.stop
            let routeDoneAfterStop ← routeDoneRef.get
            let handlerCompletedAfterStop ← completedLatch.isSet
            Gate.release gate
            pure { routeDoneAfterStop := routeDoneAfterStop,
                   handlerCompletedAfterStop := handlerCompletedAfterStop })
          _root_.Task.Priority.dedicated
        let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let clientResult : Except IO.Error StopDrainClientObservation ←
          LeanIn.Runtime.withCarrierLoop fun loop => do
            let result : Except IO.Error StopDrainClientObservation ← try
                LeanIn.Runtime.runOn loop clientExecutor (stopDrainClient port)
              catch error => pure (.error error)
            clientExecutor.stop
            pure result
        match clientResult with
        | .error _ => entryLatch.signal
        | .ok _ => pure ()
        let controllerResult ← IO.wait controller
        let _ ← IO.wait server
        try executor.stop catch _error => pure ()
        LeanIn.Runtime.Io.stop
        let routeOutcome? ← routeOutcomeRef.get
        let failuresSnapshot ← snapshotFailures failures
        let routeDoneAfter ← routeDoneRef.get
        let handlerCompletedAfter ← completedLatch.isSet
        match clientResult with
        | .error error => do
            reportFailure s!"{label}: the route and client complete"
              (describeErrorText error)
            ok := false
        | .ok observed => do
            ok := (← checkInlineServerSettingsFrame
              s!"{label}: the server's initial SETTINGS frame carries the default settings"
              ({} : H2InlineOptions) observed.firstFrame) && ok
            ok := (← checkSettingsAckFrame
              s!"{label}: the server acknowledges the client's SETTINGS"
              observed.secondFrame) && ok
            ok := (← checkResponseFramesAbsent
              s!"{label}: the client observes no HEADERS or DATA response frame for stream 1"
              observed.frames stopDrainRequest.streamId) && ok
            match observed.readOutcome with
            | .response response => do
                reportFailure
                  s!"{label}: the response read completes with the connection-closed error rather than a response"
                  s!"observed status {reprStr response.status} and body {describeBytes response.body}"
                ok := false
            | .userError message => do
                ok := (← checkEq
                  s!"{label}: the response read completes with the connection-closed error"
                  stopDrainCloseDetail message) && ok
            | .otherError detail => do
                reportFailure
                  s!"{label}: the response read completes with the connection-closed error"
                  s!"observed a non-userError failure: {detail}"
                ok := false
        match controllerResult with
        | .error error => do
            reportFailure
              s!"{label}: the controller stopped the executor and released the handler gate"
              (describeErrorText error)
            ok := false
        | .ok control => do
            if control.routeDoneAfterStop then do
              reportFailure
                s!"{label}: the route-completion latch is still unset after executor.stop while the handler is parked"
                "the route had already completed after stop while the handler gate was closed"
              ok := false
            else do
              reportPass
                s!"{label}: the route-completion latch is still unset after executor.stop while the handler is parked"
            if control.handlerCompletedAfterStop then do
              reportFailure
                s!"{label}: the handler had not completed while its gate was closed after stop"
                "the handler completion latch was already set"
              ok := false
            else do
              reportPass
                s!"{label}: the handler had not completed while its gate was closed after stop"
        ok := (← checkTrue
          s!"{label}: the route-completion latch is set after the handler gate is released"
          routeDoneAfter) && ok
        ok := (← checkTrue
          s!"{label}: the handler completed after the gate was released"
          handlerCompletedAfter) && ok
        ok := (← checkStopDrainRouteFailed
          s!"{label}: the route returns .error (.failed) with the typed closed-await settlement error"
          routeOutcome?) && ok
        ok := (← checkEq
          s!"{label}: the failure register stays empty"
          (#[] : Array FailureObservation) failuresSnapshot) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## Row 4 — `owner-lane` -/

inductive HandlerPhase where
  | started
  | completed
  deriving Repr, BEq

structure OwnerLaneEvent where
  path : String
  streamId : UInt32
  phase : HandlerPhase
  tid : Nat
  deriving Repr, BEq

def ownerLaneHandler (register : Std.Mutex (Array OwnerLaneEvent))
    (enteredFirst : Signal UInt32) (gate : Gate) : H2StreamingHandler Unit :=
  fun _ request => do
    let rawTid : UInt64 ← monadLift (show BaseIO UInt64 from IO.getTID)
    let tid := rawTid.toNat
    eio (register.atomically do
      set ((← get).push
        { path := request.head.path, streamId := request.streamId,
          phase := .started, tid := tid }))
    if request.head.path == firstRequest.path then do
      Signal.send enteredFirst request.streamId
      Gate.wait gate
    else if request.head.path == secondRequest.path then
      pure ()
    else
      throw (IO.userError
        s!"the owner-lane handler received an unexpected path: {request.head.path}")
    let rawDoneTid : UInt64 ← monadLift (show BaseIO UInt64 from IO.getTID)
    eio (register.atomically do
      set ((← get).push
        { path := request.head.path, streamId := request.streamId,
          phase := .completed, tid := rawDoneTid.toNat }))
    let response ← eio fixedResponse
    pure response

structure OwnerLaneObservations where
  firstAFrame : Frame
  secondAFrame : Frame
  firstBFrame : Frame
  secondBFrame : Frame
  entered : UInt32
  responseB : WireResponse
  responseA : WireResponse
  eventsWhenParked : Array OwnerLaneEvent
  eventsBeforeRelease : Array OwnerLaneEvent
  eventsAfter : Array OwnerLaneEvent

def ownerLaneClient (register : Std.Mutex (Array OwnerLaneEvent))
    (enteredFirst : Signal UInt32) (gate : Gate) (port : Nat) :
    LeanIn.Task.EAsync IO.Error OwnerLaneObservations := do
  let peerA ← PeerClient.connect port
  peerA.sendHandshake Http.H2.clientSettings
  let firstAFrame ← peerA.nextFrame
  let secondAFrame ← peerA.nextFrame
  peerA.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peerA.sendFrames #[firstRequest.frame true]
  let entered ← Signal.await enteredFirst
  let eventsWhenParked ← eio (register.atomically do pure (← get))
  let peerB ← PeerClient.connect port
  peerB.sendHandshake Http.H2.clientSettings
  let firstBFrame ← peerB.nextFrame
  let secondBFrame ← peerB.nextFrame
  peerB.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peerB.sendFrames #[secondRequest.frame true]
  let responseB ← readResponse peerB secondRequest.streamId
  let eventsBeforeRelease ← eio (register.atomically do pure (← get))
  try PeerClient.close peerB catch _error => pure ()
  eio (Gate.release gate)
  let responseA ← readResponse peerA firstRequest.streamId
  let eventsAfter ← eio (register.atomically do pure (← get))
  try PeerClient.close peerA catch _error => pure ()
  pure
    { firstAFrame := firstAFrame, secondAFrame := secondAFrame
      firstBFrame := firstBFrame, secondBFrame := secondBFrame
      entered := entered, responseB := responseB, responseA := responseA
      eventsWhenParked := eventsWhenParked, eventsBeforeRelease := eventsBeforeRelease
      eventsAfter := eventsAfter }

def eventKey (events : Array OwnerLaneEvent) : Array (String × UInt32 × HandlerPhase) :=
  events.map fun event => (event.path, event.streamId, event.phase)

def startedTidFor (events : Array OwnerLaneEvent) (path : String) : Option Nat :=
  events.findSome? fun event =>
    if event.path == path && event.phase == .started then some event.tid else none

def runOwnerLane : IO Bool := do
  let label := "owner-lane"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let register ← Std.Mutex.new (#[] : Array OwnerLaneEvent)
    let enteredFirst ← Signal.new UInt32
    let gate ← Gate.new
    let handler := ownerLaneHandler register enteredFirst gate
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
    let announceCountRef ← IO.mkRef (0 : Nat)
    let callerTidRef ← IO.mkRef (none : Option Nat)
    let routeOutcomeRef ← IO.mkRef
      (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
    let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
        try
          let result ← LeanIn.Runtime.withCarrierLoop fun loop => do
            let callerTid := (← IO.getTID).toNat
            callerTidRef.set (some callerTid)
            serveH2SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0) handler
              (recordFailure failures) ({} : H2InlineOptions) (count? := some 2)
              (announce := fun address _ => do
                announcedRef.set (some address)
                announceCountRef.modify fun count => count + 1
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
        reportFailure s!"{label}: the route publishes its loopback address"
          (describeErrorText error)
        try executor.stop catch _error => pure ()
        let _ ← IO.wait server
        LeanIn.Runtime.Io.stop
        pure false
    | .ok address => do
        let mut ok := true
        let announced? ← announcedRef.get
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          announced?) && ok
        let port :=
          match address with
          | .v4 bound => bound.port.toNat
          | .v6 bound => bound.port.toNat
        let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let clientResult : Except IO.Error OwnerLaneObservations ←
          LeanIn.Runtime.withCarrierLoop fun loop => do
            let result : Except IO.Error OwnerLaneObservations ← try
                LeanIn.Runtime.runOn loop clientExecutor
                  (ownerLaneClient register enteredFirst gate port)
              catch error => pure (.error error)
            clientExecutor.stop
            pure result
        match clientResult with
        | .error _ => do
            try executor.stop catch _error => pure ()
            try Gate.release gate catch _error => pure ()
        | .ok _ => pure ()
        let _ ← IO.wait server
        try executor.stop catch _error => pure ()
        LeanIn.Runtime.Io.stop
        let routeOutcome? ← routeOutcomeRef.get
        let announceCount ← announceCountRef.get
        let callerTid? ← callerTidRef.get
        let failuresSnapshot ← snapshotFailures failures
        match clientResult with
        | .error error => do
            reportFailure s!"{label}: the route and client complete"
              (describeErrorText error)
            ok := false
        | .ok observed => do
            ok := (← checkEq s!"{label}: the first handler entry signal carries stream 1" 1
              observed.entered) && ok
            ok := (← checkInlineServerSettingsFrame
              s!"{label} A: the server's initial SETTINGS frame carries the default settings"
              ({} : H2InlineOptions) observed.firstAFrame) && ok
            ok := (← checkSettingsAckFrame
              s!"{label} A: the server acknowledges the client's SETTINGS"
              observed.secondAFrame) && ok
            ok := (← checkInlineServerSettingsFrame
              s!"{label} B: the server's initial SETTINGS frame carries the default settings"
              ({} : H2InlineOptions) observed.firstBFrame) && ok
            ok := (← checkSettingsAckFrame
              s!"{label} B: the server acknowledges the client's SETTINGS"
              observed.secondBFrame) && ok
            ok := (← checkFixedResponse
              s!"{label} B /second while /first is parked" observed.responseB) && ok
            ok := (← checkFixedResponse
              s!"{label} A /first after gate release" observed.responseA) && ok
            let parkedKeys := eventKey observed.eventsWhenParked
            ok := (← checkEq
              s!"{label}: when /first enters, its handler is recorded started and the /second handler has not started"
              #[("/first", (1 : UInt32), HandlerPhase.started)] parkedKeys) && ok
            let beforeReleaseKeys := eventKey observed.eventsBeforeRelease
            ok := (← checkEq
              s!"{label}: the /second handler starts and completes while /first is still parked"
              #[("/first", (1 : UInt32), HandlerPhase.started),
                ("/second", (1 : UInt32), HandlerPhase.started),
                ("/second", (1 : UInt32), HandlerPhase.completed)]
              beforeReleaseKeys) && ok
            let afterKeys := eventKey observed.eventsAfter
            ok := (← checkEq
              s!"{label}: the handler events show started then completed for each stream in order"
              #[("/first", (1 : UInt32), HandlerPhase.started),
                ("/second", (1 : UInt32), HandlerPhase.started),
                ("/second", (1 : UInt32), HandlerPhase.completed),
                ("/first", (1 : UInt32), HandlerPhase.completed)]
              afterKeys) && ok
            match callerTid? with
            | none => do
                reportFailure
                  s!"{label}: the route-call thread TID was recorded inside the carrier loop continuation"
                  "no caller TID was recorded"
                ok := false
            | some callerTid => do
                ok := (← checkEq
                  s!"{label}: the /first handler entry TID equals the route-call thread TID"
                  (some callerTid) (startedTidFor observed.eventsAfter "/first")) && ok
                ok := (← checkEq
                  s!"{label}: the /second handler entry TID equals the route-call thread TID"
                  (some callerTid) (startedTidFor observed.eventsAfter "/second")) && ok
        ok := (← checkRouteOk
          s!"{label}: the route returns .ok () after both connections close"
          routeOutcome?) && ok
        ok := (← checkEq s!"{label}: announce was called once" 1 announceCount) && ok
        ok := (← checkEq
          s!"{label}: the failure register records two clean-close connection failures"
          #[FailureObservation.connection cleanCloseDetail,
            FailureObservation.connection cleanCloseDetail]
          failuresSnapshot) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## Contract run -/

def run : IO Bool := do
  let callerOwnedRoute ← runCallerOwnedRoute
  let refusalControl ← runRefusalControl
  let stopDrain ← runStopDrain
  let ownerLane ← runOwnerLane
  pure (callerOwnedRoute && refusalControl && stopDrain && ownerLane)

end H2CallerOwnedServeContract

open H2CallerOwnedServeContract

def main : IO UInt32 := do
  let passed ← run
  if passed then do
    IO.println "H2 caller-owned serve contract: all assertions passed"
    pure 0
  else do
    IO.println "H2 caller-owned serve contract: at least one assertion failed"
    pure 1

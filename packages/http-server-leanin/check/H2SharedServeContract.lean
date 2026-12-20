/-
  H2S: `serveH2CarrierGroupPinnedStreamingInline`'s h2-shared route — a p-carrier accept with per-connection owner-lane inline
  handling, its failure wiring, its read-control stop and default-control observation, and the
  public runtime prerequisite for the caller-owned/shared route.

  Actor: a check-owned raw-HTTP/2 loopback client and a public consumer of `HttpServerLeanin`.
  The consumer creates a `LeanIn.Runtime.Executor`, calls `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline` over
  loopback with a scripted `H2StreamingHandler Unit`, a check-owned `onFailure` register, and public
  `H2InlineOptions`, and observes the returned `Carriers` capability and route outcome. The
  runtime-prerequisite row uses only public LeanIn runtime primitives (`Runtime.serveShared`,
  `Conn.servePinned`, `Listener.accept`, `Spawn.spawnCallerLane`).

  Boundary: the public `serveH2CarrierGroupPinnedStreamingInline` route's bound loopback listener and announced address, the
  raw h2c wire exchange on `127.0.0.1`, the returned `(Carriers × Except IO.Error Unit)`, the
  `Carriers` capability (`count`, `tids`, `loopObservations`), the handler's check-owned event and
  TID registers and signal/gate latches, the `onFailure` register, and the public runtime refusal
  and ordinary caller-lane control. Nothing inside the adapter, connection machine, or runtime is
  reached.

  Rows:
    `inline-p2-accept-serve` — the p=2 route starts both carriers and both workers, announces
      loopback, binds the non-default `H2InlineOptions.serverSettings` to the server SETTINGS frame,
      serves the constructed 200-byte response on both connections, serializes tag a's streams in
      owner-lane order with matching handler entry TIDs within each connection, and reports the
      two clean-close connection failures through `onFailure`.
    `inline-failure-wiring` — a pre-response handler failure writes only RST_STREAM(INTERNAL_ERROR)
      on stream 1, reports one stream-scoped failure before close and one clean-close connection
      failure after the route returns, and serves the follow-up stream 3 with the constructed
      response.
    `inline-read-control` — a pre-fired `readControls.stop?` prevents handler invocation and
      reports the typed read-stopped connection failure with no HEADERS or DATA on the wire; a fresh
      default-control route on the same register reports the clean-close connection failure and
      serves the fixed response.
    `runtime-prerequisite` — the public `Runtime.serveShared` body calling `Conn.servePinned` on an
      already-served accepted connection is refused with the exact typed already-served message and
      an empty peer wire; the ordinary caller-lane `Listener.accept` + `Conn.servePinned` control
      succeeds, records its accepting loop, and writes the fixed reply to its peer.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-shared-serve-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-shared-serve-contract'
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

namespace H2SharedServeContract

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

def checkFramesEq (label : String) (expected actual : Array Frame) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

def inlineSettings : Http.H2.ServerSettings :=
  { maxFrameSize := 20000, initialWindowSize := 1234, maxConcurrentStreams := some 7 }

def inlineOptions : H2InlineOptions := { serverSettings := inlineSettings }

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

/-! ## Handler event register and TID observation -/

inductive HandlerPhase where
  | started
  | completed
  deriving Repr, BEq

structure HandlerEvent where
  tag : String
  streamId : UInt32
  path : String
  phase : HandlerPhase
  tid : UInt64
  deriving Repr, BEq

/-! ## The p-carrier inline route runner -/

structure InlineRun (α : Type) where
  clientResult : Except IO.Error α
  carriers? : Option (LeanIn.Runtime.Carriers 256)
  announced? : Option Std.Net.SocketAddress
  routeOutcome? : Option (Except IO.Error Unit)

def withInlineRoute {α : Type} (p connections : Nat)
    (handler : H2StreamingHandler Unit)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (InlineRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let carriersRef ← IO.mkRef (none : Option (LeanIn.Runtime.Carriers 256))
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (carriers, outcome) ←
        try
          serveH2CarrierGroupPinnedStreamingInline executor () p (LeanIn.Runtime.loopback 0) handler
            onFailure options
            (count? := some connections)
            (announce := fun address _ => do
              announcedRef.set (some address)
              Announce.publish announce address)
        catch error =>
          routeOutcomeRef.set (some (.error error))
          throw error
      carriersRef.set (some carriers)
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
      let carriers? ← carriersRef.get
      let announced? ← announcedRef.get
      let routeOutcome? ← routeOutcomeRef.get
      pure { clientResult := .error error, carriers? := carriers?,
             announced? := announced?, routeOutcome? := routeOutcome? }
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
      let carriers? ← carriersRef.get
      let announced? ← announcedRef.get
      pure { clientResult := outcome, carriers? := carriers?,
             announced? := announced?, routeOutcome? := routeOutcome? }

/-! ## Stop token and typed details -/

def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def fireStop (stop : LeanIn.Task.Task Unit) : IO Unit :=
  LeanIn.Task.Cancel.cancel stop.token

def cleanCloseDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport Http.H2.TransportError.closed) :
    Http.H2.Server.ServerError)

def stopDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport
    (Http.H2.TransportError.readFailed "the HTTP/2 connection read was stopped")) :
    Http.H2.Server.ServerError)

def describeErrorText : IO.Error → String
  | .userError message => message
  | other => toString other

/-! ## Read-to-close client collection -/

partial def collectFramesUntilClose (client : PeerClient) :
    LeanIn.Task.EAsync IO.Error (Array Frame × ByteArray) := do
  match ← PeerClient.nextFrame? client with
  | some _ => collectFramesUntilClose client
  | none => do
      let leftover ← eio client.buffer.get
      let frames ← eio client.log.get
      pure (frames, leftover)

/-! ## Row 1 — `inline-p2-accept-serve` -/

def inlineRequestA1 : RequestSpec :=
  { streamId := 1, scheme := "http", authority := "h2.a", path := "/a/first" }

def inlineRequestA3 : RequestSpec :=
  { streamId := 3, scheme := "http", authority := "h2.a", path := "/a/second" }

def inlineRequestB1 : RequestSpec :=
  { streamId := 1, scheme := "http", authority := "h2.b", path := "/b/first" }

def inlineRequestB3 : RequestSpec :=
  { streamId := 3, scheme := "http", authority := "h2.b", path := "/b/second" }

def inlineP2Handler (register : Std.Mutex (Array HandlerEvent))
    (enteredA : Signal UInt32) (gateA : Gate) : H2StreamingHandler Unit :=
  fun _ request => do
    let tag :=
      if request.head.path == "/a/first" || request.head.path == "/a/second" then "a"
      else if request.head.path == "/b/first" || request.head.path == "/b/second" then "b"
      else ""
    if tag.isEmpty then
      throw (IO.userError
        s!"the H2S inline-p2 handler received an unexpected path: {request.head.path}")
    let tid : UInt64 ← monadLift (show BaseIO UInt64 from IO.getTID)
    eio (register.atomically do
      set ((← get).push
        { tag := tag, streamId := request.streamId, path := request.head.path,
          phase := .started, tid := tid }))
    if request.head.path == "/a/first" then do
      Signal.send enteredA 1
      Gate.wait gateA
    else if request.head.path == "/a/second" then
      Signal.send enteredA 3
    else
      pure ()
    eio (register.atomically do
      set ((← get).push
        { tag := tag, streamId := request.streamId, path := request.head.path,
          phase := .completed, tid := tid }))
    let response ← eio fixedResponse
    pure response

structure InlineP2Observations where
  firstA : Frame
  secondA : Frame
  firstB : Frame
  secondB : Frame
  entered : Array UInt32
  responseA1 : WireResponse
  responseA3 : WireResponse
  responseB1 : WireResponse
  responseB3 : WireResponse
  events : Array HandlerEvent

def inlineP2Client (register : Std.Mutex (Array HandlerEvent))
    (enteredA : Signal UInt32) (gateA : Gate) (port : Nat) :
    LeanIn.Task.EAsync IO.Error InlineP2Observations := do
  let peerA ← PeerClient.connect port
  let peerB ← PeerClient.connect port
  peerA.sendHandshake Http.H2.clientSettings
  let firstA ← peerA.nextFrame
  let secondA ← peerA.nextFrame
  peerA.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peerB.sendHandshake Http.H2.clientSettings
  let firstB ← peerB.nextFrame
  let secondB ← peerB.nextFrame
  peerB.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peerA.sendFrames #[inlineRequestA1.frame true]
  let entered1 ← Signal.await enteredA
  peerA.sendFrames #[inlineRequestA3.frame true]
  eio (Gate.release gateA)
  let entered3 ← Signal.await enteredA
  let responsesA ← readResponses peerA #[1, 3]
  try PeerClient.close peerA catch _error => pure ()
  peerB.sendFrames #[inlineRequestB1.frame true, inlineRequestB3.frame true]
  let responsesB ← readResponses peerB #[1, 3]
  let events ← eio (register.atomically do pure (← get))
  try PeerClient.close peerB catch _error => pure ()
  pure
    { firstA := firstA, secondA := secondA
      firstB := firstB, secondB := secondB
      entered := #[entered1, entered3]
      responseA1 := responsesA[0]!, responseA3 := responsesA[1]!
      responseB1 := responsesB[0]!, responseB3 := responsesB[1]!
      events := events }

def runInlineP2 : IO Bool := do
  let label := "H2S inline-p2"
  try
    let register ← Std.Mutex.new (#[] : Array HandlerEvent)
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let enteredA ← Signal.new UInt32
    let gateA ← Gate.new
    let run ← withInlineRoute 2 2 (inlineP2Handler register enteredA gateA)
      (recordFailure failures) inlineOptions (inlineP2Client register enteredA gateA)
    match run.clientResult with
    | .error error =>
        reportFailure s!"{label}: the route and client complete" (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        match run.routeOutcome? with
        | some (.ok ()) => reportPass s!"{label}: the route returns .ok ()"
        | some (.error error) => do
            reportFailure s!"{label}: the route returns .ok ()"
              s!"observed .error ({describeErrorText error})"
            ok := false
        | none => do
            reportFailure s!"{label}: the route returns .ok ()"
              "no route outcome was recorded"
            ok := false
        match run.announced? with
        | some (.v4 bound) =>
            let addressOk := bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0
            if addressOk then
              reportPass s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            else do
              reportFailure
                s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
                s!"observed address {toString bound.addr} and port {bound.port.toNat}"
              ok := false
        | some address => do
            reportFailure
              s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
              s!"observed {toString address}"
            ok := false
        | none => do
            reportFailure
              s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
              "no announced address was recorded"
            ok := false
        match run.carriers? with
        | none => do
            reportFailure s!"{label}: the route returns its carrier capability"
              "no carrier capability was recorded"
            ok := false
        | some carriers => do
            ok := (← checkEq s!"{label}: the route started two carriers" 2
              (LeanIn.Runtime.Carriers.count carriers)) && ok
            let tids ← LeanIn.Runtime.Carriers.tids carriers
            ok := (← checkEq s!"{label}: both carrier threads recorded their ids" 2
              tids.length) && ok
            let loops ← LeanIn.Runtime.Carriers.loopObservations carriers
            ok := (← checkEq s!"{label}: both executor workers have a carrier loop" [0, 1]
              (loops.map (·.workerIndex))) && ok
            ok := (← checkInlineServerSettingsFrame
              s!"{label} A: the server's initial SETTINGS frame carries the configured inline settings"
              inlineOptions observed.firstA) && ok
            ok := (← checkSettingsAckFrame
              s!"{label} A: the server acknowledges the client's SETTINGS"
              observed.secondA) && ok
            ok := (← checkInlineServerSettingsFrame
              s!"{label} B: the server's initial SETTINGS frame carries the configured inline settings"
              inlineOptions observed.firstB) && ok
            ok := (← checkSettingsAckFrame
              s!"{label} B: the server acknowledges the client's SETTINGS"
              observed.secondB) && ok
            ok := (← checkFixedResponse s!"{label} A stream 1" observed.responseA1) && ok
            ok := (← checkFixedResponse s!"{label} A stream 3" observed.responseA3) && ok
            ok := (← checkFixedResponse s!"{label} B stream 1" observed.responseB1) && ok
            ok := (← checkFixedResponse s!"{label} B stream 3" observed.responseB3) && ok
            let aProjection := (observed.events.filter fun event => event.tag == "a").map
              (fun event => (event.streamId, event.phase))
            let expectedProjection : Array (UInt32 × HandlerPhase) :=
              #[(1, .started), (1, .completed), (3, .started), (3, .completed)]
            ok := (← checkEq
              s!"{label}: tag a's handler events show stream 3 starting only after stream 1 completes"
              expectedProjection aProjection) && ok
            ok := (← checkEq
              s!"{label}: the client received the two handler-entry signals in stream order"
              #[1, 3] observed.entered) && ok
            let startedTid? (tag : String) (streamId : UInt32) : Option UInt64 :=
              observed.events.findSome? fun event =>
                if event.tag == tag && event.phase == .started && event.streamId == streamId then
                  some event.tid
                else none
            let aTid? := match startedTid? "a" 1, startedTid? "a" 3 with
              | some first, some second => if first == second then some first else none
              | _, _ => none
            let bTid? := match startedTid? "b" 1, startedTid? "b" 3 with
              | some first, some second => if first == second then some first else none
              | _, _ => none
            ok := (← checkTrue
              s!"{label}: tag a's started handlers for streams 1 and 3 carry the same tid"
              aTid?.isSome) && ok
            ok := (← checkTrue
              s!"{label}: tag b's started handlers for streams 1 and 3 carry the same tid"
              bTid?.isSome) && ok
            let membershipOk :=
              match aTid?, bTid? with
              | some aTid, some bTid => tids.contains aTid && tids.contains bTid
              | _, _ => false
            ok := (← checkTrue
              s!"{label}: each tag's handler entry tid is one of the route's carrier tids"
              membershipOk) && ok
            let failureObs ← snapshotFailures failures
            ok := (← checkEq
              s!"{label}: the failure register records one clean-close connection failure per closed connection"
              #[FailureObservation.connection cleanCloseDetail,
                FailureObservation.connection cleanCloseDetail]
              failureObs) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## Row 2 — `inline-failure-wiring` -/

def failureMessage : String := "inline handler failure before any response byte"

def failureRequest : RequestSpec :=
  { streamId := 1, scheme := "http", authority := "h2.failure", path := "/fails" }

def followupRequest : RequestSpec :=
  { streamId := 3, scheme := "http", authority := "h2.failure", path := "/fixed" }

def inlineFailureHandler : H2StreamingHandler Unit :=
  fun _ request => do
    if request.head.path == failureRequest.path then
      throw (IO.userError failureMessage)
    else do
      let response ← eio fixedResponse
      pure response

structure InlineFailureObservations where
  firstFrame : Frame
  secondFrame : Frame
  responseFollowup : WireResponse
  preCloseFailures : Array FailureObservation
  frames : Array Frame

def inlineFailureClient (failuresRegister : Std.Mutex (Array FailureObservation))
    (port : Nat) : LeanIn.Task.EAsync IO.Error InlineFailureObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[failureRequest.frame true]
  let _ ← peer.nextFrame
  peer.sendFrames #[followupRequest.frame true]
  let responseFollowup ← readResponse peer followupRequest.streamId
  let preCloseFailures ← eio (snapshotFailures failuresRegister)
  let frames ← eio peer.log.get
  try PeerClient.close peer catch _error => pure ()
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame
      responseFollowup := responseFollowup, preCloseFailures := preCloseFailures
      frames := frames }

def runInlineFailure : IO Bool := do
  let label := "H2S inline-failure"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let run ← withInlineRoute 1 1 inlineFailureHandler (recordFailure failures) inlineOptions
      (inlineFailureClient failures)
    match run.clientResult with
    | .error error =>
        reportFailure s!"{label}: the route and client complete" (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        match run.routeOutcome? with
        | some (.ok ()) => reportPass s!"{label}: the route returns .ok ()"
        | some (.error error) => do
            reportFailure s!"{label}: the route returns .ok ()"
              s!"observed .error ({describeErrorText error})"
            ok := false
        | none => do
            reportFailure s!"{label}: the route returns .ok ()"
              "no route outcome was recorded"
            ok := false
        match run.announced? with
        | some (.v4 bound) =>
            let addressOk := bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0
            if addressOk then
              reportPass s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            else do
              reportFailure
                s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
                s!"observed address {toString bound.addr} and port {bound.port.toNat}"
              ok := false
        | some address => do
            reportFailure
              s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
              s!"observed {toString address}"
            ok := false
        | none => do
            reportFailure
              s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
              "no announced address was recorded"
            ok := false
        ok := (← checkInlineServerSettingsFrame
          s!"{label}: the server's initial SETTINGS frame carries the configured settings"
          inlineOptions observed.firstFrame) && ok
        ok := (← checkSettingsAckFrame
          s!"{label}: the server acknowledges the client's SETTINGS"
          observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label}: the failed stream's only wire frame is RST_STREAM carrying INTERNAL_ERROR"
          #[rstStreamFrame 1 2] (streamFramesFor observed.frames 1)) && ok
        ok := (← checkFixedResponse s!"{label} follow-up stream 3"
          observed.responseFollowup) && ok
        let expectedStreamFailure : FailureObservation :=
          .stream 1 (toString (IO.userError failureMessage))
        ok := (← checkEq
          s!"{label}: before close the failure register records exactly the stream 1 failure"
          #[expectedStreamFailure] observed.preCloseFailures) && ok
        let afterFailures ← snapshotFailures failures
        ok := (← checkEq
          s!"{label}: after the route returns the failure register records the stream failure then the clean-close connection failure"
          #[expectedStreamFailure, FailureObservation.connection cleanCloseDetail]
          afterFailures) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## Row 3 — `inline-read-control` -/

def defaultRequest : RequestSpec :=
  { streamId := 1, scheme := "http", authority := "h2.default", path := "/default" }

structure DefaultControlObservations where
  firstFrame : Frame
  secondFrame : Frame
  response : WireResponse

def defaultControlClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error DefaultControlObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[defaultRequest.frame true]
  let response ← readResponse peer defaultRequest.streamId
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, response := response }

def readControlStopClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Array Frame × ByteArray) := do
  let peer ← PeerClient.connect port
  let result ← collectFramesUntilClose peer
  try PeerClient.close peer catch _error => pure ()
  pure result

def runReadControlStop : IO Bool := do
  let label := "H2S inline-read-control stop"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let invocations ← IO.mkRef (0 : Nat)
    let stop ← newStop
    fireStop stop
    let options : H2InlineOptions :=
      { serverSettings := inlineSettings, readControls := { stop? := some stop } }
    let handler : H2StreamingHandler Unit := fun _ _ => do
      eio (invocations.modify fun count => count + 1)
      let response ← eio fixedResponse
      pure response
    let run ← withInlineRoute 1 1 handler (recordFailure failures) options readControlStopClient
    match run.clientResult with
    | .error error =>
        reportFailure s!"{label}: the route and client complete" (describeErrorText error)
        pure false
    | .ok (frames, leftover) => do
        let mut ok := true
        match run.routeOutcome? with
        | some (.ok ()) => reportPass s!"{label}: the route returns .ok ()"
        | some (.error error) => do
            reportFailure s!"{label}: the route returns .ok ()"
              s!"observed .error ({describeErrorText error})"
            ok := false
        | none => do
            reportFailure s!"{label}: the route returns .ok ()"
              "no route outcome was recorded"
            ok := false
        match run.announced? with
        | some (.v4 bound) =>
            let addressOk := bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0
            if addressOk then
              reportPass s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            else do
              reportFailure
                s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
                s!"observed address {toString bound.addr} and port {bound.port.toNat}"
              ok := false
        | some address => do
            reportFailure
              s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
              s!"observed {toString address}"
            ok := false
        | none => do
            reportFailure
              s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
              "no announced address was recorded"
            ok := false
        ok := (← checkEq s!"{label}: the handler was never invoked" 0
          (← invocations.get)) && ok
        let noHeadersOrData := frames.all fun frame =>
          frame.frameType != .headers && frame.frameType != .data
        if noHeadersOrData then
          reportPass s!"{label}: the wire carries no HEADERS or DATA frame"
        else do
          reportFailure s!"{label}: the wire carries no HEADERS or DATA frame"
            s!"observed frames {describeFrames frames}"
          ok := false
        let goAwayOnly := frames.all fun frame => frame.frameType == .goAway
        if goAwayOnly then
          reportPass s!"{label}: the wire carries only a GOAWAY frame or no frame"
        else do
          reportFailure s!"{label}: the wire carries only a GOAWAY frame or no frame"
            s!"observed frames {describeFrames frames}"
          ok := false
        ok := (← checkEqBytes
          s!"{label}: no unread partial frame bytes remain"
          ByteArray.empty leftover) && ok
        ok := (← checkEq
          s!"{label}: the failure register records exactly the typed read-stopped connection failure"
          #[FailureObservation.connection stopDetail]
          (← snapshotFailures failures)) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runReadControlDefault : IO Bool := do
  let label := "H2S inline-read-control default"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let invocations ← IO.mkRef (0 : Nat)
    let handler : H2StreamingHandler Unit := fun _ _ => do
      eio (invocations.modify fun count => count + 1)
      let response ← eio fixedResponse
      pure response
    let run ← withInlineRoute 1 1 handler (recordFailure failures)
      ({} : H2InlineOptions) defaultControlClient
    match run.clientResult with
    | .error error =>
        reportFailure s!"{label}: the route and client complete" (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        match run.routeOutcome? with
        | some (.ok ()) => reportPass s!"{label}: the route returns .ok ()"
        | some (.error error) => do
            reportFailure s!"{label}: the route returns .ok ()"
              s!"observed .error ({describeErrorText error})"
            ok := false
        | none => do
            reportFailure s!"{label}: the route returns .ok ()"
              "no route outcome was recorded"
            ok := false
        match run.announced? with
        | some (.v4 bound) =>
            let addressOk := bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0
            if addressOk then
              reportPass s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            else do
              reportFailure
                s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
                s!"observed address {toString bound.addr} and port {bound.port.toNat}"
              ok := false
        | some address => do
            reportFailure
              s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
              s!"observed {toString address}"
            ok := false
        | none => do
            reportFailure
              s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
              "no announced address was recorded"
            ok := false
        ok := (← checkInlineServerSettingsFrame
          s!"{label}: the server's initial SETTINGS frame carries the default settings"
          ({} : H2InlineOptions) observed.firstFrame) && ok
        ok := (← checkSettingsAckFrame
          s!"{label}: the server acknowledges the client's SETTINGS"
          observed.secondFrame) && ok
        ok := (← checkFixedResponse s!"{label} stream 1" observed.response) && ok
        ok := (← checkEq s!"{label}: the handler was invoked once" 1
          (← invocations.get)) && ok
        ok := (← checkEq
          s!"{label}: the failure register records exactly the clean-close connection failure"
          #[FailureObservation.connection cleanCloseDetail]
          (← snapshotFailures failures)) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runInlineReadControl : IO Bool := do
  let stopOk ← runReadControlStop
  let defaultOk ← runReadControlDefault
  pure (stopOk && defaultOk)

/-! ## Row 4 — `runtime-prerequisite` -/

structure RawClientObservation where
  address : Option Std.Net.SocketAddress := none
  connected : Bool := false
  received : ByteArray := ByteArray.empty
  reachedEof : Bool := false
  failure : Option String := none

def servePinnedAlreadyServedPrefix : String :=
  "Conn.servePinned: the connection already has a delivery route installed, so it was already served"

def servePinnedAlreadyServedSuffix : String :=
  "; serve each connection once on its current owner route"

def runPrerequisiteRefusal : IO Bool := do
  let label := "H2S prerequisite refusal"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let announce ← Announce.new
    let clientTask : _root_.Task (Except IO.Error RawClientObservation) ←
      IO.asTask (do
          match ← Announce.wait announce with
          | .error error =>
              pure { failure := some (describeErrorText error) }
          | .ok address => do
              let mut observation : RawClientObservation := { address := some address }
              try
                let client ← Std.Async.TCP.Socket.Client.mk
                Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
                observation := { observation with connected := true }
                let mut received := ByteArray.empty
                let mut reading := true
                while reading do
                  match ← Std.Async.Async.block
                      (Std.Async.TCP.Socket.Client.recv? client 65536) with
                  | none => reading := false
                  | some chunk => received := received ++ chunk
                try
                  Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)
                catch _error => pure ()
                observation := { observation with received := received, reachedEof := true }
              catch error =>
                observation := { observation with failure := some (describeErrorText error) }
              pure observation)
        _root_.Task.Priority.dedicated
    let result : Except IO.Error (Except IO.Error Unit) ←
      LeanIn.Runtime.withCarrierLoop fun loop => do
        let hooks ← LeanIn.Runtime.Hooks.new
        try
          let inner ← LeanIn.Runtime.serveShared loop executor hooks
            (LeanIn.Runtime.loopback 0) (some 1)
            (fun address _ => H2Peer.Announce.publish announce address)
            (fun conn => LeanIn.Runtime.Shared.ofEAsync (do
              LeanIn.Runtime.Conn.servePinned executor conn (fun _ => pure ())
              pure ()))
          pure (Except.ok inner)
        catch error =>
          H2Peer.Announce.fail announce error
          pure (Except.error error)
    try executor.stop catch _error => pure ()
    let clientObservation : RawClientObservation ←
      match ← IO.wait clientTask with
      | .ok observation => pure observation
      | .error error => pure { failure := some (describeErrorText error) }
    let mut ok := true
    match result with
    | .error error => do
        reportFailure
          s!"{label}: Runtime.serveShared returns .ok inner and the body's Conn.servePinned refusal is inner .error"
          s!"the outer call returned .error ({describeErrorText error})"
        ok := false
    | .ok (.ok ()) => do
        reportFailure
          s!"{label}: Runtime.serveShared returns .ok inner and the body's Conn.servePinned refusal is inner .error"
          "the inner route outcome was .ok (), so the already-served connection was accepted"
        ok := false
    | .ok (.error err) => do
        reportPass
          s!"{label}: Runtime.serveShared returns .ok inner and the body's Conn.servePinned refusal is inner .error"
        match err with
        | .userError text =>
            let prefixOk := text.startsWith servePinnedAlreadyServedPrefix
            let suffixOk := text.endsWith servePinnedAlreadyServedSuffix
            if prefixOk && suffixOk then
              reportPass
                s!"{label}: err is IO.Error.userError with the exact servePinned already-served prefix and suffix"
            else do
              reportFailure
                s!"{label}: err is IO.Error.userError with the exact servePinned already-served prefix and suffix"
                s!"observed {reprStr text} (prefixOk={prefixOk}, suffixOk={suffixOk})"
              ok := false
        | other => do
            reportFailure
              s!"{label}: err is IO.Error.userError with the exact servePinned already-served prefix and suffix"
              s!"observed {describeErrorText other}"
            ok := false
    let addressOk :=
      match clientObservation.address with
      | some (.v4 bound) =>
          bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0
      | _ => false
    let clientAddressText :=
      match clientObservation.address with
      | some address => toString address
      | none => "none"
    if clientObservation.connected && addressOk then
      reportPass s!"{label}: the client connected to the announced loopback address"
    else do
      reportFailure s!"{label}: the client connected to the announced loopback address"
        s!"connected={clientObservation.connected}, address={clientAddressText}"
      ok := false
    if clientObservation.reachedEof && clientObservation.failure.isNone then
      reportPass s!"{label}: the client reached EOF with no client failure"
    else do
      reportFailure s!"{label}: the client reached EOF with no client failure"
        s!"eof={clientObservation.reachedEof}, failure={reprStr clientObservation.failure}"
      ok := false
    ok := (← checkEqBytes
      s!"{label}: the client received no wire bytes"
      ByteArray.empty clientObservation.received) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

structure ControlClientObservation where
  received : ByteArray := ByteArray.empty
  eof : Bool := false
  failure : Option String := none

def controlReply : ByteArray := "h2-shared-serve-pin-control\n".toUTF8

def controlClientProgram (hooks : LeanIn.Runtime.Hooks)
    (address : Std.Net.SocketAddress)
    (clientObs : IO.Ref ControlClientObservation) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    let conn ← LeanIn.Runtime.Io.connect address 5000
    let mut received := ByteArray.empty
    let mut reachedEof := false
    let mut reading := true
    while reading do
      match ← LeanIn.Runtime.Conn.recv conn hooks 65536 with
      | none =>
          reachedEof := true
          reading := false
      | some chunk => received := received ++ chunk
    eio (clientObs.set { received := received, eof := reachedEof })
    eio (try LeanIn.Runtime.Io.close conn catch _error => pure ())
  catch error =>
    eio (clientObs.modify fun obs =>
      { obs with failure := some (describeErrorText error) })

def controlProgram {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (acceptedLoop : IO.Ref (Option Nat))
    (serveOutcome : IO.Ref (Option (Except IO.Error Unit)))
    (clientObs : IO.Ref ControlClientObservation) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let hooks ← eio LeanIn.Runtime.Hooks.new
  let listener ← eio (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← eio (LeanIn.Runtime.Listener.sockName listener)
  let clientTask ← eio (LeanIn.Runtime.spawnShared executor
    (controlClientProgram hooks address clientObs))
  let conn ← LeanIn.Runtime.Listener.accept listener hooks
  let loopId ← eio (LeanIn.Runtime.Conn.acceptedLoopId? conn)
  eio (acceptedLoop.set loopId)
  let serveResult : Except IO.Error Unit ← try
      LeanIn.Runtime.Conn.servePinned executor conn
        (fun pc => LeanIn.Runtime.PinnedConn.send pc controlReply)
      pure (.ok ())
    catch error =>
      pure (.error error)
  eio (serveOutcome.set (some serveResult))
  eio (LeanIn.Runtime.Listener.close listener)
  let _ ← LeanIn.Task.Async.await clientTask
  pure ()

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

def runPrerequisiteControl : IO Bool := do
  let label := "H2S prerequisite control"
  try
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let carriers ← LeanIn.Runtime.startCarriers executor 1
    let acceptedLoop ← IO.mkRef (none : Option Nat)
    let serveOutcome ← IO.mkRef (none : Option (Except IO.Error Unit))
    let clientObs ← IO.mkRef
      ({ received := ByteArray.empty, eof := false, failure := none } :
        ControlClientObservation)
    let programFailure ← IO.mkRef (none : Option String)
    let latch ← Latch.new
    let guardedBody : LeanIn.Task.EAsync IO.Error Unit := do
      try
        controlProgram executor acceptedLoop serveOutcome clientObs
      catch error =>
        eio (programFailure.set (some (describeErrorText error)))
    let guarded : LeanIn.Task.EAsync IO.Error Unit :=
      LeanIn.Task.Async.finally guardedBody (LeanIn.Task.Async.ofIO latch.signal)
    let spawned ← try
        let _ ← LeanIn.Runtime.Spawn.spawnCallerLane executor guarded
        pure true
      catch error =>
        programFailure.set (some (describeErrorText error))
        latch.signal
        pure false
    if spawned then
      latch.wait
    let mut cleanupFailure : Option String := none
    try LeanIn.Runtime.Carriers.stop carriers
    catch error =>
      cleanupFailure := some (describeErrorText error)
    try LeanIn.Runtime.Carriers.join carriers
    catch error =>
      if cleanupFailure.isNone then
        cleanupFailure := some (describeErrorText error)
    let mut ok := true
    ok := (← checkEq
      s!"{label}: the caller-lane program reported no failure"
      (none : Option String) (← programFailure.get)) && ok
    ok := (← checkEq
      s!"{label}: stopping and joining the carriers reported no failure"
      (none : Option String) cleanupFailure) && ok
    let loop? ← acceptedLoop.get
    ok := (← checkTrue
      s!"{label}: the accepted connection records its accepting loop" loop?.isSome) && ok
    match ← serveOutcome.get with
    | some (.ok ()) =>
        reportPass s!"{label}: Conn.servePinned succeeds on the ordinary caller-lane connection"
    | some (.error error) => do
        reportFailure
          s!"{label}: Conn.servePinned succeeds on the ordinary caller-lane connection"
          s!"observed .error ({describeErrorText error})"
        ok := false
    | none => do
        reportFailure
          s!"{label}: Conn.servePinned succeeds on the ordinary caller-lane connection"
          "no serve outcome was recorded"
        ok := false
    let clientObservation ← clientObs.get
    if clientObservation.eof && clientObservation.failure.isNone then
      reportPass s!"{label}: the client reached EOF with no client failure"
    else do
      reportFailure s!"{label}: the client reached EOF with no client failure"
        s!"eof={clientObservation.eof}, failure={reprStr clientObservation.failure}"
      ok := false
    ok := (← checkEqBytes
      s!"{label}: the client received exactly the pinned body's fixed reply"
      controlReply clientObservation.received) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runRuntimePrerequisite : IO Bool := do
  let refusalOk ← runPrerequisiteRefusal
  let controlOk ← runPrerequisiteControl
  pure (refusalOk && controlOk)

/-! ## Contract run -/

def run : IO Bool := do
  let p2AcceptServe ← runInlineP2
  let failureWiring ← runInlineFailure
  let readControl ← runInlineReadControl
  let prerequisite ← runRuntimePrerequisite
  pure (p2AcceptServe && failureWiring && readControl && prerequisite)

end H2SharedServeContract

open H2SharedServeContract

def main : IO UInt32 := do
  let passed ← run
  if passed then do
    IO.println "H2 shared-serve contract: all assertions passed"
    pure 0
  else do
    IO.println "H2 shared-serve contract: at least one assertion failed"
    pure 1

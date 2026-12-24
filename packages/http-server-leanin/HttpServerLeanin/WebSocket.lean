/-
  The public WebSocket server surface over the H1.1 pinned upgrade handover.

  This module owns the server-side WebSocket handshake and configuration. `webSocketHandshake`
  wraps the shared `Http.WebSocket.Handshake.validateServerRequest` with the server's
  preference-ordered subprotocol list and the optional `requireSubprotocol` policy: a malformed
  request is a typed `.malformed` refusal carrying the `ServerHandshakeError`, and a valid request
  that selected none of the supported protocols while one is required is `.subprotocolRequired`.
  `webSocketHandshakeResponse` builds the `101` response with exactly `Upgrade: websocket`,
  `Connection: Upgrade`, `Sec-WebSocket-Accept`, and, when a protocol was selected,
  `Sec-WebSocket-Protocol`; every field is built through `Http.Header.of?`, so an invalid value is
  a typed error rather than a silently written head.

  `webSocketRefusalResponse` maps a handshake refusal to a deterministic bodyless response:

  - `.malformed` for a request that did not ask to upgrade — `.missingUpgrade`,
    `.upgradeNotWebsocket`, `.missingConnection`, or `.connectionNotUpgrade` — is `426 Upgrade
    Required` with one `Upgrade: websocket` field;
  - every other `.malformed` request error is `400 Bad Request` with no fields;
  - `.subprotocolRequired` is `426 Upgrade Required` with one `Upgrade: websocket` field.

  Both refusal responses carry no body source and default to HTTP/1.1. The connection runtime and
  route helpers are built on the pure `Http.WebSocket.ServerSession` state and this handshake
  surface.
-/
import Http.H1
import Http.Server
import Http.WebSocket.Frame
import Http.WebSocket.Handshake
import Http.WebSocket.Message
import Http.WebSocket.SendQueue
import Http.WebSocket.ServerSession
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import HttpServerLeanin.Server
import LeanIn.Task.Slot
import LeanIn.Runtime.Clock

namespace HttpServerLeanin

open Http

/-- Configuration for one server WebSocket component. -/
structure WebSocketConfig where
  /-- The subprotocols the server supports, in server preference order. -/
  subprotocols : Array String := #[]
  /-- Whether a handshake that selects no subprotocol is refused. -/
  requireSubprotocol : Bool := false
  /-- The reassembled message byte and fragment-count bounds. -/
  bounds : Http.WebSocket.Message.Bounds := {}
  /-- The most unread octets the pending input may hold. -/
  maxPendingBytes : Nat := 1048576
  /-- The size of one bounded carrier read, in octets. -/
  readChunkBytes : Nat := 65536
  /-- The caller-supplied receive controls (stop and deadline). -/
  readControls : LeanIn.Runtime.PinnedRecvControls := {}
  /-- Caller-supplied clock for parked-send and close-wait deadline timers when supplied together
  with `config.readControls.deadline`; receive deadlines use the route clock through
  `UpgradeChannel.recvWith?`. `none` arms no parked-send timer. -/
  clock? : Option LeanIn.Runtime.Clock := none
  /-- The outbound send queue bounds and coalescing policy. -/
  sendQueue : Http.WebSocket.SendQueueConfig := {}
  /-- Whether a peer close is answered with a close echo. -/
  closeReplyOnPeerClose : Bool := true

/-- Why a server refused a WebSocket handshake. -/
inductive WebSocketHandshakeRefusal where
  /-- The request failed RFC 6455 server preflight. -/
  | malformed (error : Http.WebSocket.Handshake.ServerHandshakeError)
  /-- The request was valid but offered none of the supported subprotocols while one is
  required. -/
  | subprotocolRequired
deriving Repr, BEq, DecidableEq

namespace WebSocketHandshakeRefusal

/-- The status code `webSocketRefusalResponse` uses: 426 for a request that did not ask to
upgrade and for a required subprotocol that was not offered, 400 for every other malformed
request. -/
def statusCode : WebSocketHandshakeRefusal → Nat
  | .malformed (.missingUpgrade) => 426
  | .malformed (.upgradeNotWebsocket _) => 426
  | .malformed (.missingConnection) => 426
  | .malformed (.connectionNotUpgrade _) => 426
  | .malformed _ => 400
  | .subprotocolRequired => 426

end WebSocketHandshakeRefusal

/-- An accepted server handshake: the `Sec-WebSocket-Accept` value and the selected subprotocol,
if any. -/
structure WebSocketHandshake where
  /-- The computed `Sec-WebSocket-Accept` field value. -/
  acceptValue : String
  /-- The subprotocol the server selected, or `none` when it selected none. -/
  selectedProtocol : Option String
deriving Repr, BEq, DecidableEq

/-- Validate one request head as a server WebSocket handshake.

The request is validated by the shared RFC 6455 server preflight with the server's preference-
ordered subprotocol list. A malformed request is `.malformed` with the typed error. When
`requireSubprotocol` is set and the valid request selected none of the supported protocols, the
refusal is `.subprotocolRequired`. -/
def webSocketHandshake (config : WebSocketConfig) (head : Http.H1.RequestHead) :
    Except WebSocketHandshakeRefusal WebSocketHandshake := do
  match Http.WebSocket.Handshake.validateServerRequest head config.subprotocols with
  | .error error => throw (.malformed error)
  | .ok handshake =>
      if config.requireSubprotocol && handshake.selectedProtocol.isNone then
        throw .subprotocolRequired
      else
        pure { acceptValue := handshake.acceptValue,
               selectedProtocol := handshake.selectedProtocol }

/-- Build one response field through the typed header constructor. -/
private def responseField (name value : String) : Except String Http.Header :=
  match Http.Header.of? name value with
  | .error error => .error (reprStr error)
  | .ok header => .ok header

/-- Build the `101 Switching Protocols` response for an accepted handshake: `Upgrade: websocket`,
`Connection: Upgrade`, `Sec-WebSocket-Accept`, and, when selected, `Sec-WebSocket-Protocol`, in
that order. Each field is built through `Header.of?`, so an invalid field value is a typed error
rather than a silently written head. -/
def webSocketHandshakeResponse (handshake : WebSocketHandshake) :
    Except String Http.Server.Response := do
  let upgrade ← responseField "Upgrade" "websocket"
  let connection ← responseField "Connection" "Upgrade"
  let accept ← responseField "Sec-WebSocket-Accept" handshake.acceptValue
  let base : Array Http.Header := #[upgrade, connection, accept]
  match handshake.selectedProtocol with
  | some protocol =>
      let field ← responseField "Sec-WebSocket-Protocol" protocol
      pure { version := .http11, status := { code := 101 }, headers := base.push field }
  | none =>
      pure { version := .http11, status := { code := 101 }, headers := base }

/-- Build the deterministic bodyless refusal response for a refused handshake: 400 for a malformed
request, 426 for a request that did not ask to upgrade or that required a subprotocol, with one
`Upgrade: websocket` field on the 426 response and no fields on 400. -/
def webSocketRefusalResponse (refusal : WebSocketHandshakeRefusal) :
    Http.Server.Response :=
  let code := refusal.statusCode
  let headers : Array Http.Header :=
    if code == 426 then
      #[Http.Header.ofValid "Upgrade" "websocket" (by decide)]
    else #[]
  { version := .http11, status := { code := code }, headers := headers }

/-! ## Connection runtime -/

/-- One event delivered to the application from a server WebSocket connection. -/
inductive WebSocketEvent where
  /-- A complete text message, already validated as UTF-8. -/
  | text (value : String)
  /-- A complete binary message. -/
  | binary (value : ByteArray)
  /-- A peer ping was observed and its pong enqueued ahead of the application's replies. -/
  | ping (payload : ByteArray)
  /-- A peer pong was observed. -/
  | pong (payload : ByteArray)
  /-- The peer's close frame was observed and recorded. -/
  | close (info : Http.WebSocket.CloseInfo)
deriving Repr, BEq, DecidableEq

/-- Why a server connection or receive operation failed. -/
inductive WebSocketFailure where
  /-- A protocol violation that is not a frame-codec error. -/
  | protocol (message : String)
  /-- A frame-codec refusal preserving the typed frame error. -/
  | frame (error : Http.WebSocket.FrameError)
  /-- A message passed the configured byte bound. -/
  | messageLimit (bound : Nat)
  /-- A fragmented message passed the configured fragment bound. -/
  | fragmentLimit (bound : Nat)
  /-- The pending input passed the configured buffer bound. -/
  | bufferLimit (bound : Nat)
  /-- The caller's stop arm ended the operation. -/
  | cancelled
  /-- The operation's deadline expired. -/
  | deadlineExpired
  /-- A transport failure ended the connection. -/
  | transport (message : String)
deriving Repr, BEq, DecidableEq

/-- Why a send or close operation failed. -/
inductive WebSocketSendFailure where
  /-- The connection is closed or the outbound side is fenced by a close. -/
  | closed
  /-- The caller's stop arm ended the operation. -/
  | cancelled
  /-- The operation's deadline expired. -/
  | deadlineExpired
  /-- One message alone exceeds the configured queue byte bound. -/
  | messageTooLarge (bound : Nat)
  /-- A protocol refusal (for example an invalid close code or reason). -/
  | protocol (message : String)
  /-- A transport failure. -/
  | transport (message : String)
deriving Repr, BEq, DecidableEq

/-- The terminal outcome of one server WebSocket connection. -/
inductive WebSocketOutcome where
  /-- The connection ended cleanly without a peer close frame, optionally carrying the local close
  information. -/
  | closed (info : Option Http.WebSocket.CloseInfo)
  /-- The peer closed the connection. -/
  | peerClosed (info : Http.WebSocket.CloseInfo)
  /-- A protocol or frame failure ended the connection with the server close code it sent. -/
  | protocolError (code : Nat) (failure : WebSocketFailure)
  /-- A configured bound ended the connection. -/
  | limitExceeded (failure : WebSocketFailure)
  /-- The caller's stop arm cancelled the connection. -/
  | cancelled
  /-- A receive or close wait deadline expired. -/
  | deadlineExpired
  /-- A transport failure ended the connection. -/
  | transportFailure (message : String)
  /-- The application handler raised an error. -/
  | handlerFailure (message : String)
deriving Repr, BEq, DecidableEq

private def serverFailureOf (failure : WebSocketFailure) :
    Http.WebSocket.ServerSession.Failure :=
  match failure with
  | .protocol message => .protocol message
  | .frame error => .frame error
  | .messageLimit bound => .messageLimit bound
  | .fragmentLimit bound => .fragmentLimit bound
  | .bufferLimit bound => .bufferLimit bound
  | .cancelled => .cancelled
  | .deadlineExpired => .deadlineExpired
  | .transport message => .transport message

private def webSocketFailureOfServerFailure
    (failure : Http.WebSocket.ServerSession.Failure) : WebSocketFailure :=
  match failure with
  | .protocol message => .protocol message
  | .frame error => .frame error
  | .messageLimit bound => .messageLimit bound
  | .fragmentLimit bound => .fragmentLimit bound
  | .bufferLimit bound => .bufferLimit bound
  | .cancelled => .cancelled
  | .deadlineExpired => .deadlineExpired
  | .transport message => .transport message

private def outcomeOfFailure (failure : WebSocketFailure) : WebSocketOutcome :=
  match failure with
  | .messageLimit _ | .fragmentLimit _ | .bufferLimit _ => .limitExceeded failure
  | .protocol _ | .frame _ =>
      .protocolError ((serverFailureOf failure).closeCode.getD 1002) failure
  | .cancelled => .cancelled
  | .deadlineExpired => .deadlineExpired
  | .transport message => .transportFailure message

private def sendFailureOfFailure (failure : WebSocketFailure) : WebSocketSendFailure :=
  match failure with
  | .cancelled => .cancelled
  | .deadlineExpired => .deadlineExpired
  | .transport message => .transport message
  | .protocol message => .protocol message
  | .frame error => .protocol s!"frame error: {reprStr error}"
  | .messageLimit bound => .messageTooLarge bound
  | .fragmentLimit _ | .bufferLimit _ => .protocol "the connection exceeded a configured bound"

private def sendFailureOfOutcome (outcome : WebSocketOutcome) : WebSocketSendFailure :=
  match outcome with
  | .cancelled => .cancelled
  | .deadlineExpired => .deadlineExpired
  | .transportFailure message => .transport message
  | .protocolError _ failure | .limitExceeded failure => sendFailureOfFailure failure
  | .handlerFailure message => .transport message
  | .closed _ | .peerClosed _ => .closed

private def abortOutcome : WebSocketOutcome → Bool
  | .cancelled | .deadlineExpired | .transportFailure _ => true
  | _ => false

private def sendFailureOfFrameError : Http.WebSocket.FrameError → WebSocketSendFailure
  | .invalidCloseCode code => .protocol s!"invalid close code {code}"
  | .closeReasonWithoutCode => .protocol "a close reason requires a status code"
  | .controlPayloadTooLarge _ _ => .messageTooLarge 125
  | error => .protocol s!"close frame refused: {reprStr error}"

private structure PendingSend where
  /-- The queued entry kind. -/
  kind : Http.WebSocket.QueueKind
  /-- The accepted application sequence number, or `0` for a control. -/
  seq : Nat
  /-- The completion slot the writer resolves once the entry is written. -/
  slot : LeanIn.Task.Slot (Except WebSocketSendFailure Unit)

/-- The mutable state of one WebSocket connection, accessed on the connection's owner lane. -/
private structure RuntimeState where
  /-- The pure server session state (pending input, reassembly, close state, send queue). -/
  session : Http.WebSocket.ServerSession.State
  /-- Events decoded but not yet consumed by `next?`. -/
  events : Array WebSocketEvent := #[]
  /-- Callers waiting for the next event. -/
  nextWaiters : List (LeanIn.Task.Slot (Except WebSocketFailure WebSocketEvent)) := []
  /-- Sends waiting for their frame to be written. -/
  sendWaiters : Array PendingSend := #[]
  /-- Sends waiting for queue capacity to free. -/
  capacityWaiters : Array (LeanIn.Task.Slot (Except WebSocketSendFailure Unit)) := #[]
  /-- Close handshakes waiting for completion. -/
  handshakeWaiters : Array (LeanIn.Task.Slot (Except WebSocketSendFailure Unit)) := #[]
  /-- Close-frame writes a finishing handler is waiting for. -/
  closeDrainWaiters : Array (LeanIn.Task.Slot (Except WebSocketSendFailure Unit)) := #[]
  /-- The terminal outcome once one is decided. -/
  outcome : Option WebSocketOutcome := none
  /-- Whether the terminal outcome has been published to `done`. -/
  doneCompleted : Bool := false
  /-- The close information this side committed, if any. -/
  localCloseInfo : Option Http.WebSocket.CloseInfo := none
  /-- Whether the peer initiated the close before this side committed one. -/
  peerInitiatedClose : Bool := false
  /-- Whether the close or close-echo frame was written to the carrier. -/
  closeWritten : Bool := false
  /-- A parked reader wake slot, when the reader is parked. -/
  readerWake : Option (LeanIn.Task.Slot Unit) := none
  /-- A parked pump wake slot, when the pump is parked. -/
  pumpWake : Option (LeanIn.Task.Slot Unit) := none
  /-- Whether the reader must stop its loop. -/
  readerStopped : Bool := false
  /-- Whether the pump must stop its loop. -/
  pumpStopped : Bool := false

private def nextFailureOfState (st : RuntimeState) : WebSocketFailure :=
  match st.outcome with
  | some outcome =>
      match outcome with
      | .cancelled => .cancelled
      | .deadlineExpired => .deadlineExpired
      | .transportFailure message => .transport message
      | .protocolError _ failure | .limitExceeded failure => failure
      | .closed _ => .transport "the WebSocket connection is closed"
      | .peerClosed _ => .transport "the WebSocket connection was closed by the peer"
      | .handlerFailure message => .transport s!"the WebSocket handler failed: {message}"
  | none => .transport "the WebSocket connection is closed"

private structure WebSocketRuntime where
  /-- The configuration for this connection. -/
  config : WebSocketConfig
  /-- The owner-lane mutable state. -/
  state : IO.Ref RuntimeState
  /-- The first terminal outcome published to the serving continuation. -/
  done : LeanIn.Task.Slot WebSocketOutcome
  /-- A stop trigger observed from the caller's stop arm. -/
  stopObserved : LeanIn.Task.Slot Unit
  /-- The caller-supplied clock, when parked-send deadline timers are armed. -/
  clock : Option LeanIn.Runtime.Clock

private structure WebSocketConnectionImpl where
  runtime : WebSocketRuntime

private structure WebSocketConnectionSpec where
  ty : Type
  ofImpl : WebSocketConnectionImpl → ty
  toImpl : ty → WebSocketConnectionImpl

private def webSocketConnectionSpecImpl : WebSocketConnectionSpec where
  ty := WebSocketConnectionImpl
  ofImpl := id
  toImpl := id

private opaque webSocketConnectionSpec : WebSocketConnectionSpec :=
  webSocketConnectionSpecImpl

/-- A live server WebSocket connection: an opaque token over one connection's runtime state.
No constructor, field or eliminator is public; operations run on the connection's owner lane. -/
def WebSocketConnection : Type := webSocketConnectionSpec.ty

private def mkWebSocketConnection (runtime : WebSocketRuntime) : WebSocketConnection :=
  webSocketConnectionSpec.ofImpl ⟨runtime⟩

private def connectionRuntime (conn : WebSocketConnection) : WebSocketRuntime :=
  (webSocketConnectionSpec.toImpl conn).runtime

private def completeSlot {α : Type} (slot : LeanIn.Task.Slot α) (value : α) : IO Unit := do
  let _ ← LeanIn.Task.Slot.complete slot value
  pure ()

private def wakePumpIO (rt : WebSocketRuntime) : IO Unit := do
  let st ← rt.state.get
  match st.pumpWake with
  | some slot =>
      rt.state.set {st with pumpWake := none}
      completeSlot slot ()
  | none => pure ()

private def wakeReaderIO (rt : WebSocketRuntime) : IO Unit := do
  let st ← rt.state.get
  match st.readerWake with
  | some slot =>
      rt.state.set {st with readerWake := none}
      completeSlot slot ()
  | none => pure ()

private def needsRead (st : RuntimeState) : Bool :=
  !st.nextWaiters.isEmpty ||
    (st.session.localClose && !st.session.peerClosed && !st.session.ended && st.outcome.isNone)

private def closeNeedsRead (st : RuntimeState) : Bool :=
  st.session.localClose && !st.session.peerClosed && !st.session.ended && st.outcome.isNone

private def completeHandshakeOutcome (st : RuntimeState) : RuntimeState × Bool :=
  if st.outcome.isSome then (st, false)
  else if st.session.peerClosed && !st.session.localClose && st.session.ended then
    let outcome :=
      match st.session.peerCloseInfo with
      | some info => WebSocketOutcome.peerClosed info
      | none => WebSocketOutcome.closed none
    ({ st with outcome := some outcome }, true)
  else if st.session.localClose && st.session.peerClosed && st.closeWritten then
    let outcome :=
      if st.peerInitiatedClose then
        match st.session.peerCloseInfo with
        | some info => WebSocketOutcome.peerClosed info
        | none => WebSocketOutcome.closed st.localCloseInfo
      else WebSocketOutcome.closed st.localCloseInfo
    ({ st with outcome := some outcome }, true)
  else (st, false)

private def resolveHandshakeIfReadyIO (st : RuntimeState) : IO RuntimeState := do
  let (st', ready) := completeHandshakeOutcome st
  if ready then
    for slot in st'.handshakeWaiters do
      completeSlot slot (.ok ())
    pure { st' with handshakeWaiters := #[] }
  else
    pure st'

private def maybeCompleteDoneIO (rt : WebSocketRuntime) : IO Unit := do
  let st ← rt.state.get
  match st.outcome with
  | none => pure ()
  | some outcome =>
      if st.doneCompleted then pure ()
      else
        let ready :=
          if abortOutcome outcome then true
          else if st.session.queue.closeCommitted && !st.closeWritten then false
          else true
        if ready then do
          rt.state.set {st with doneCompleted := true}
          completeSlot rt.done outcome
        else pure ()

private def clearFailureWaiters (st : RuntimeState) (failure : WebSocketFailure)
    (keepCloseDrain : Bool) : IO RuntimeState := do
  let sendFailure := sendFailureOfFailure failure
  for waiter in st.sendWaiters do
    completeSlot waiter.slot (.error sendFailure)
  for slot in st.capacityWaiters do
    completeSlot slot (.error sendFailure)
  for slot in st.handshakeWaiters do
    completeSlot slot (.error sendFailure)
  for slot in st.nextWaiters do
    completeSlot slot (.error failure)
  if !keepCloseDrain then
    for slot in st.closeDrainWaiters do
      completeSlot slot (.error sendFailure)
  pure { st with
      sendWaiters := #[]
      capacityWaiters := #[]
      handshakeWaiters := #[]
      nextWaiters := []
      closeDrainWaiters := if keepCloseDrain then st.closeDrainWaiters else #[] }

private def settleFailure (rt : WebSocketRuntime) (failure : WebSocketFailure) :
    LeanIn.Runtime.Pinned Unit := do
  LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    let overrideTransport :=
      match failure, st.outcome with
      | .transport _, some outcome => !abortOutcome outcome && !st.closeWritten
      | _, _ => false
    if st.outcome.isSome && !overrideTransport then
      pure ()
    else
      let (session', committedClose) :=
        match (serverFailureOf failure).closeCode with
        | some code =>
            match Http.WebSocket.ServerSession.commitLocalClose st.session (some code) "" with
            | .ok s => (s, !st.session.localClose && s.localClose)
            | .error _ => (st.session, false)
        | none => (st.session, false)
      let outcome := outcomeOfFailure failure
      let closePending := session'.queue.closeCommitted && !st.closeWritten
      let st1 := { st with session := session', outcome := some outcome }
      let keepCloseDrain := closePending && !abortOutcome outcome
      let st2 ← clearFailureWaiters st1 failure keepCloseDrain
      rt.state.set st2
      if committedClose || closePending then
        wakePumpIO rt
      else pure ()
      maybeCompleteDoneIO rt

private def cancelConnection (rt : WebSocketRuntime) : LeanIn.Runtime.Pinned Unit := do
  LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    if st.outcome.isSome then pure ()
    else
      let st1 := { st with outcome := some .cancelled }
      let st2 ← clearFailureWaiters st1 .cancelled false
      rt.state.set st2
      maybeCompleteDoneIO rt

private def deadlineConnection (rt : WebSocketRuntime) : LeanIn.Runtime.Pinned Unit := do
  LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    if st.outcome.isSome then pure ()
    else
      let st1 := { st with outcome := some .deadlineExpired }
      let st2 ← clearFailureWaiters st1 .deadlineExpired false
      rt.state.set st2
      maybeCompleteDoneIO rt

private def settleHandlerFailure (rt : WebSocketRuntime) (message : String) :
    LeanIn.Runtime.Pinned Unit := do
  LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    if st.outcome.isSome then pure ()
    else
      let (session', committedClose) :=
        match Http.WebSocket.ServerSession.commitLocalClose st.session
            (some Http.WebSocket.ServerSession.internalErrorCloseCode) "" with
        | .ok s => (s, !st.session.localClose && s.localClose)
        | .error _ => (st.session, false)
      let failure := WebSocketFailure.transport s!"the WebSocket handler failed: {message}"
      let outcome := WebSocketOutcome.handlerFailure message
      let closePending := session'.queue.closeCommitted && !st.closeWritten
      let st1 := { st with session := session', outcome := some outcome }
      let st2 ← clearFailureWaiters st1 failure closePending
      rt.state.set st2
      if committedClose || closePending then wakePumpIO rt else pure ()
      maybeCompleteDoneIO rt

private def finishClosed (rt : WebSocketRuntime) (outcome : WebSocketOutcome) :
    LeanIn.Runtime.Pinned Unit := do
  LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    if st.outcome.isSome then
      maybeCompleteDoneIO rt
    else
      let st1 := { st with outcome := some outcome }
      let st2 ← clearFailureWaiters st1 (.transport "the connection ended") false
      let st3 := { st2 with handshakeWaiters := #[] }
      -- A clean end resolves a close operation as closed, not as a failure.
      for slot in st.handshakeWaiters do
        completeSlot slot (.ok ())
      rt.state.set st3
      maybeCompleteDoneIO rt

private def stopArmReady (controls : LeanIn.Runtime.PinnedRecvControls) : IO Bool :=
  match controls.stop with
  | none => pure false
  | some stop => do
      if ← LeanIn.Task.Cancel.isSet stop.token then pure true
      else pure ((← LeanIn.Task.Join.value? stop.cell).isSome)

private def readControlsFor (rt : WebSocketRuntime) :
    LeanIn.Runtime.PinnedRecvControls :=
  { size := UInt64.ofNat rt.config.readChunkBytes,
    deadline := rt.config.readControls.deadline,
    stop := rt.config.readControls.stop }

private def cancelChild (task : LeanIn.Runtime.PinnedTask Unit) : LeanIn.Runtime.Pinned Unit :=
  LeanIn.Runtime.Pinned.handle
    (show LeanIn.Runtime.Pinned Unit from do
      LeanIn.Runtime.Pinned.cancel task LeanIn.Runtime.Pinned.cancelledError
      let _ ← LeanIn.Runtime.Pinned.await task
      pure ())
    (fun _ => pure ())

/-- Spawn a child on this connection's owner lane and wait until its first step has started
there before returning. A spawned child's first step is enqueued on the worker's local queue, so
spawning a second child before the first starts would displace the first into the worker's
work-stealing ring; another carrier could then take and fire that step under its own worker
identity, where the owner-lane check refuses it and the child never runs. Waiting for each child
to start keeps every child's first step in the non-stealable LIFO slot, and once started its later
resumptions return through the owner's pinned lane. -/
private def spawnStarted {α : Type} (body : LeanIn.Runtime.Pinned α) :
    LeanIn.Runtime.Pinned (LeanIn.Runtime.PinnedTask α) := do
  let started : LeanIn.Task.Slot Unit ← LeanIn.Runtime.Pinned.liftIO LeanIn.Task.Slot.new
  let task ← LeanIn.Runtime.Pinned.spawn
    (show LeanIn.Runtime.Pinned α from do
      let _ ← LeanIn.Runtime.Pinned.liftIO (LeanIn.Task.Slot.complete started ())
      body)
  let _ ← LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Slot.await started)
  pure task

private def awaitSendSlot (rt : WebSocketRuntime)
    (slot : LeanIn.Task.Slot (Except WebSocketSendFailure Unit)) :
    LeanIn.Runtime.Pinned (Except WebSocketSendFailure Unit) := do
  match rt.config.readControls.deadline, rt.clock with
  | some deadline, some clock =>
      let timer ← spawnStarted
        (show LeanIn.Runtime.Pinned Unit from do
          LeanIn.Runtime.Pinned.sleep clock deadline
          let won ← LeanIn.Runtime.Pinned.liftIO
            (LeanIn.Task.Slot.complete slot (.error .deadlineExpired))
          if won then deadlineConnection rt else pure ())
      let result ← LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Slot.await slot)
      cancelChild timer
      pure result
  | _, _ => LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Slot.await slot)

private def findSendWaiterIdx (waiters : Array PendingSend) (kind : Http.WebSocket.QueueKind)
    (seq : Nat) : Option Nat := Id.run do
  for i in [0:waiters.size] do
    match waiters[i]? with
    | some waiter =>
        if waiter.kind == kind && waiter.seq == seq then
          return some i
    | none => pure ()
  return none

private def removeAt {α : Type} (array : Array α) (index : Nat) : Array α :=
  array.extract 0 index ++ array.extract (index + 1) array.size

private def afterBatchWrittenIO (rt : WebSocketRuntime)
    (entries : Array Http.WebSocket.QueueEntry) : IO Unit := do
  let st ← rt.state.get
  let mut sendWaiters := st.sendWaiters
  for entry in entries do
    if entry.kind.isApplication then
      match findSendWaiterIdx sendWaiters entry.kind entry.seq with
      | some index =>
          match sendWaiters[index]? with
          | some waiter =>
              completeSlot waiter.slot (.ok ())
              sendWaiters := removeAt sendWaiters index
          | none => pure ()
      | none => pure ()
    else if entry.kind == .ping || entry.kind == .pong then
      match findSendWaiterIdx sendWaiters entry.kind 0 with
      | some index =>
          match sendWaiters[index]? with
          | some waiter =>
              completeSlot waiter.slot (.ok ())
              sendWaiters := removeAt sendWaiters index
          | none => pure ()
      | none => pure ()
  let closeEntryWritten := entries.any (fun entry => entry.kind.isClose)
  let closeWritten := st.closeWritten || closeEntryWritten
  let capacityWaiters ←
    if closeEntryWritten then do
      for slot in st.capacityWaiters do
        completeSlot slot (Except.error (WebSocketSendFailure.closed : WebSocketSendFailure))
      pure (#[] : Array (LeanIn.Task.Slot (Except WebSocketSendFailure Unit)))
    else
      match st.capacityWaiters[0]? with
      | some slot =>
          let rest := removeAt st.capacityWaiters 0
          completeSlot slot (Except.ok ())
          pure rest
      | none => pure st.capacityWaiters
  if closeEntryWritten then
    for slot in st.closeDrainWaiters do
      completeSlot slot (.ok ())
  let mut st1 := { st with
      sendWaiters := sendWaiters
      capacityWaiters := capacityWaiters
      closeWritten := closeWritten
      closeDrainWaiters := if closeEntryWritten then #[] else st.closeDrainWaiters }
  if closeEntryWritten then
    st1 ← resolveHandshakeIfReadyIO st1
  rt.state.set st1
  maybeCompleteDoneIO rt

private def entryFrame (entry : Http.WebSocket.QueueEntry) : Http.WebSocket.Frame :=
  { fin := true,
    opcode := entry.kind.opcode,
    payload := entry.payload }

private def encodeEntries (coalesce : Bool) (entries : Array Http.WebSocket.QueueEntry) :
    Except String (Array ByteArray) := do
  let mut frames : Array ByteArray := #[]
  for entry in entries do
    match Http.WebSocket.encodeServer (entryFrame entry) with
    | .error error => throw (reprStr error)
    | .ok bytes => frames := frames.push bytes
  if coalesce then
    let mut combined := ByteArray.empty
    for bytes in frames do
      combined := combined ++ bytes
    pure #[combined]
  else
    pure frames

private inductive PumpAction where
  | stop
  | wait (slot : LeanIn.Task.Slot Unit)
  | batch (entries : Array Http.WebSocket.QueueEntry)

private partial def pumpLoop (rt : WebSocketRuntime)
    (channel : UpgradeChannel cap) : LeanIn.Runtime.Pinned Unit := do
  let action ← LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    if st.pumpStopped then
      pure (.stop : PumpAction)
    else
      let (entries, session') :=
        Http.WebSocket.ServerSession.takeBatch rt.config.sendQueue st.session
      if entries.isEmpty then
        let slot ← LeanIn.Task.Slot.new
        rt.state.set {st with pumpWake := some slot}
        pure (.wait slot)
      else
        rt.state.set {st with session := session'}
        pure (.batch entries)
  match action with
  | .stop => pure ()
  | .wait slot => do
      let _ ← LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Slot.await slot)
      pumpLoop rt channel
  | .batch entries => do
      match encodeEntries rt.config.sendQueue.coalesce entries with
      | .error message =>
          settleFailure rt (.protocol message)
          pumpLoop rt channel
      | .ok chunks => do
          let sent : Except IO.Error Unit ←
            try
              for chunk in chunks do
                channel.send chunk
              pure (.ok ())
            catch error =>
              pure (.error error)
          match sent with
          | .error error =>
              settleFailure rt (.transport (toString error))
          | .ok () => do
              LeanIn.Runtime.Pinned.liftIO (afterBatchWrittenIO rt entries)
              pumpLoop rt channel

private inductive ReaderStep where
  | progressed
  | parked
  | needRead
  | failure (failure : WebSocketFailure)
  | done

private inductive FrameAction where
  | none
  | event (event : WebSocketEvent) (wakePump : Bool)

private def deliverEventIO (st : RuntimeState) (event : WebSocketEvent) : IO RuntimeState := do
  match st.nextWaiters with
  | slot :: rest =>
      completeSlot slot (.ok event)
      pure { st with nextWaiters := rest }
  | [] => pure { st with events := st.events.push event }

private partial def processAvailable (rt : WebSocketRuntime) :
    LeanIn.Runtime.Pinned ReaderStep := do
  let step ← LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    if st.outcome.isSome then
      pure (.done : ReaderStep)
    else if !needsRead st then
      pure (.parked : ReaderStep)
    else
      let sessionConfig : Http.WebSocket.ServerSession.Config :=
        { bounds := rt.config.bounds, maxPendingBytes := rt.config.maxPendingBytes }
      match Http.WebSocket.ServerSession.checkLeadingHeader sessionConfig st.session with
      | some failure => pure (.failure (webSocketFailureOfServerFailure failure) : ReaderStep)
      | none =>
          match Http.WebSocket.ServerSession.decodeReadyFrame? st.session.pending with
          | .error error => pure (.failure (WebSocketFailure.frame error) : ReaderStep)
          | .ok none => pure (.needRead : ReaderStep)
          | .ok (some (frame, pending')) =>
              let session0 := {st.session with pending := pending'}
              match frame.opcode with
              | .close =>
                  match Http.WebSocket.closeInfoFromClient frame with
                  | .error error => pure (.failure (WebSocketFailure.frame error) : ReaderStep)
                  | .ok info =>
                      if session0.peerClosed then
                        rt.state.set {st with session := session0}
                        pure (.progressed : ReaderStep)
                      else
                        let wasLocal := st.session.localClose
                        let session1 :=
                          if wasLocal then
                            let observed :=
                              Http.WebSocket.ServerSession.observePeerClose session0 info
                            { observed with ended := true }
                          else if rt.config.closeReplyOnPeerClose then
                            Http.WebSocket.ServerSession.handlePeerClose session0 info
                          else
                            let observed :=
                              Http.WebSocket.ServerSession.observePeerClose session0 info
                            { observed with ended := true }
                        let peerInitiated := st.peerInitiatedClose || !wasLocal
                        let st1 : RuntimeState :=
                          { st with session := session1, peerInitiatedClose := peerInitiated }
                        let st2 ←
                          if wasLocal then
                            pure st1
                          else
                            deliverEventIO st1 (.close info)
                        let st3 ← resolveHandshakeIfReadyIO st2
                        rt.state.set st3
                        wakePumpIO rt
                        maybeCompleteDoneIO rt
                        pure (.progressed : ReaderStep)
              | _ =>
                  match Http.WebSocket.ServerSession.stepFrame sessionConfig session0 frame with
                  | .error failure =>
                      pure (.failure (webSocketFailureOfServerFailure failure) : ReaderStep)
                  | .ok (session1, action) =>
                      let stepped : FrameAction :=
                        match action with
                        | .continue => .none
                        | .deliverText value => .event (.text value) false
                        | .deliverBinary value => .event (.binary value) false
                        | .ping payload => .event (.ping payload) true
                        | .pong payload => .event (.pong payload) false
                        | .peerClose info => .event (.close info) true
                      let st1 := {st with session := session1}
                      match stepped with
                      | .none =>
                          rt.state.set st1
                          pure (.progressed : ReaderStep)
                      | .event event wakePump =>
                          let st2 ← deliverEventIO st1 event
                          rt.state.set st2
                          if wakePump then wakePumpIO rt else pure ()
                          pure (.progressed : ReaderStep)
  match step with
  | .progressed => processAvailable rt
  | other => pure other

private def netErrorMessage : LeanIn.Net.Error → String
  | .connect message => message
  | .dns message => message
  | .deadline => "the carrier deadline expired"
  | .cancelled => "the carrier operation was cancelled"
  | .busy => "the carrier is already busy with another operation"
  | .closed => "the carrier is closed"
  | .io message => message

private inductive ReaderPark where
  | stop
  | again
  | wait (slot : LeanIn.Task.Slot Unit)

private partial def readerLoop (rt : WebSocketRuntime)
    (channel : UpgradeChannel cap) : LeanIn.Runtime.Pinned Unit := do
  match ← processAvailable rt with
  | .done => pure ()
  | .progressed => readerLoop rt channel
  | .failure failure => settleFailure rt failure
  | .parked => do
      let decision ← LeanIn.Runtime.Pinned.liftIO do
        let st ← rt.state.get
        if st.readerStopped || st.outcome.isSome then
          pure (.stop : ReaderPark)
        else if needsRead st then
          pure (.again : ReaderPark)
        else
          let slot ← LeanIn.Task.Slot.new
          rt.state.set {st with readerWake := some slot}
          pure (.wait slot : ReaderPark)
      match decision with
      | .stop => pure ()
      | .again => readerLoop rt channel
      | .wait slot => do
          let _ ← LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Slot.await slot)
          readerLoop rt channel
  | .needRead => do
      let controls := readControlsFor rt
      let received : Except IO.Error (Except LeanIn.Net.Error (Option (Option ByteArray))) ←
        try
          pure (.ok (← channel.recvWith? controls))
        catch error =>
          pure (.error error)
      match received with
      | .error error =>
          settleFailure rt (.transport (toString error))
      | .ok result =>
          match result with
          | .ok (some (some bytes)) => do
              LeanIn.Runtime.Pinned.liftIO do
                let st ← rt.state.get
                rt.state.set
                  {st with session :=
                    Http.WebSocket.ServerSession.State.appendPending st.session bytes}
              readerLoop rt channel
          | .ok (some none) => do
              let st ← LeanIn.Runtime.Pinned.liftIO rt.state.get
              let midFrame :=
                st.session.pending.bytes > 0 ||
                  st.session.reassembly.fragmented.isSome
              if midFrame then
                settleFailure rt (.transport "the peer ended the connection mid-frame")
              else
                let outcome :=
                  if st.session.peerClosed then
                    match st.session.peerCloseInfo with
                    | some info => WebSocketOutcome.peerClosed info
                    | none => WebSocketOutcome.closed none
                  else if st.session.localClose then
                    WebSocketOutcome.closed st.localCloseInfo
                  else
                    WebSocketOutcome.closed none
                finishClosed rt outcome
          | .ok none =>
              deadlineConnection rt
          | .error .deadline =>
              deadlineConnection rt
          | .error .cancelled =>
              cancelConnection rt
          | .error .closed => do
              let st ← LeanIn.Runtime.Pinned.liftIO rt.state.get
              if st.session.localClose then
                finishClosed rt (WebSocketOutcome.closed st.localCloseInfo)
              else
                settleFailure rt (.transport "the connection is closed")
          | .error (.io message) =>
              settleFailure rt (.transport message)
          | .error error =>
              settleFailure rt (.transport (netErrorMessage error))

/-! ## Public connection operations -/

private inductive SendAttempt where
  | failed (failure : WebSocketSendFailure)
  | waitCapacity (slot : LeanIn.Task.Slot (Except WebSocketSendFailure Unit))
  | accepted (slot : LeanIn.Task.Slot (Except WebSocketSendFailure Unit))

private inductive ControlAttempt where
  | failed (failure : WebSocketSendFailure)
  | accepted (slot : LeanIn.Task.Slot (Except WebSocketSendFailure Unit))

namespace WebSocketConnection

private def runtime (conn : WebSocketConnection) : WebSocketRuntime :=
  connectionRuntime conn

private partial def sendApplication (rt : WebSocketRuntime)
    (message : Http.WebSocket.OutboundMessage) :
    LeanIn.Runtime.Pinned (Except WebSocketSendFailure Unit) := do
  let attempt : SendAttempt ← LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    match st.outcome with
    | some outcome =>
        pure (.failed (sendFailureOfOutcome outcome))
    | none =>
        if st.session.outboundFenced then
          pure (.failed .closed)
        else if message.payload.size > rt.config.sendQueue.maxQueuedBytes then
          pure (.failed (.messageTooLarge rt.config.sendQueue.maxQueuedBytes))
        else
          let (result, session') :=
            Http.WebSocket.ServerSession.enqueueApplication rt.config.sendQueue st.session message
          match result with
          | .closed => pure (.failed .closed)
          | .tooLarge bound => pure (.failed (.messageTooLarge bound))
          | .full =>
              let slot ← LeanIn.Task.Slot.new
              rt.state.set
                {st with capacityWaiters := st.capacityWaiters.push slot}
              pure (.waitCapacity slot)
          | .accepted seq =>
              let slot ← LeanIn.Task.Slot.new
              let kind : Http.WebSocket.QueueKind :=
                match message.kind with
                | .text => .text
                | .binary => .binary
              rt.state.set
                {st with
                  session := session'
                  sendWaiters := st.sendWaiters.push
                    { kind := kind, seq := seq, slot := slot }}
              wakePumpIO rt
              pure (.accepted slot)
  match attempt with
  | .failed failure => pure (.error failure)
  | .waitCapacity slot => do
      match ← awaitSendSlot rt slot with
      | .error failure => pure (.error failure)
      | .ok () => sendApplication rt message
  | .accepted slot => awaitSendSlot rt slot

private def sendControl (rt : WebSocketRuntime) (kind : Http.WebSocket.QueueKind)
    (payload : ByteArray) : LeanIn.Runtime.Pinned (Except WebSocketSendFailure Unit) := do
  let attempt : ControlAttempt ← LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    match st.outcome with
    | some outcome => pure (.failed (sendFailureOfOutcome outcome))
    | none =>
        let (result, session') :=
          match kind with
          | .ping => Http.WebSocket.ServerSession.enqueuePing st.session payload
          | .pong => Http.WebSocket.ServerSession.enqueuePong st.session payload
          | _ => (.closed, st.session)
        match result with
        | .accepted _ =>
            let slot ← LeanIn.Task.Slot.new
            rt.state.set
              {st with
                session := session'
                sendWaiters := st.sendWaiters.push {kind := kind, seq := 0, slot := slot}}
            wakePumpIO rt
            pure (.accepted slot)
        | .closed => pure (.failed .closed)
        | .tooLarge bound => pure (.failed (.messageTooLarge bound))
        | .full => pure (.failed .closed)
  match attempt with
  | .failed failure => pure (.error failure)
  | .accepted slot => awaitSendSlot rt slot

end WebSocketConnection


private inductive NextAction where
  | immediate (result : Except WebSocketFailure WebSocketEvent)
  | wait (slot : LeanIn.Task.Slot (Except WebSocketFailure WebSocketEvent))

private inductive CloseAction where
  | doneOk
  | doneErr (failure : WebSocketSendFailure)
  | bad (failure : WebSocketSendFailure)
  | wait (slot : LeanIn.Task.Slot (Except WebSocketSendFailure Unit))

/-! ## Public connection operations -/

namespace WebSocketConnection

/-- The next event in wire order. `ping` events follow the automatic pong enqueue; `close` is
delivered for a peer-initiated close and completes once its close event is consumed. -/
def next? (conn : WebSocketConnection) :
    LeanIn.Runtime.Pinned (Except WebSocketFailure WebSocketEvent) := do
  let rt := runtime conn
  let action ← LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    if !st.events.isEmpty then
      match st.events[0]? with
      | some event =>
          rt.state.set {st with events := st.events.extract 1 st.events.size}
          pure (.immediate (.ok event) : NextAction)
      | none => pure (.immediate (.error (nextFailureOfState st)) : NextAction)
    else if st.outcome.isSome || st.session.peerClosed || st.session.localClose
        || st.session.ended then
      pure (.immediate (.error (nextFailureOfState st)) : NextAction)
    else
      let slot ← LeanIn.Task.Slot.new
      rt.state.set {st with nextWaiters := st.nextWaiters ++ [slot]}
      wakeReaderIO rt
      pure (.wait slot : NextAction)
  match action with
  | .immediate result => pure result
  | .wait slot => LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Slot.await slot)

/-- Send one text message in acceptance order. The operation completes once the frame is written,
or with a typed failure when the connection is closed, the queue bound refuses, or the stop arm
or deadline ends the wait. -/
def sendText (conn : WebSocketConnection) (value : String) :
    LeanIn.Runtime.Pinned (Except WebSocketSendFailure Unit) := do
  let rt := runtime conn
  sendApplication rt { kind := .text, payload := String.toUTF8 value }

/-- Send one binary message. -/
def sendBinary (conn : WebSocketConnection) (payload : ByteArray) :
    LeanIn.Runtime.Pinned (Except WebSocketSendFailure Unit) := do
  let rt := runtime conn
  sendApplication rt { kind := .binary, payload := payload }

/-- Send one ping control frame with the given payload (at most 125 octets). -/
def sendPing (conn : WebSocketConnection) (payload : ByteArray) :
    LeanIn.Runtime.Pinned (Except WebSocketSendFailure Unit) := do
  let rt := runtime conn
  sendControl rt .ping payload

/-- Send one pong control frame with the given payload (at most 125 octets). -/
def sendPong (conn : WebSocketConnection) (payload : ByteArray) :
    LeanIn.Runtime.Pinned (Except WebSocketSendFailure Unit) := do
  let rt := runtime conn
  sendControl rt .pong payload

/-- Commit the local close once: fence new sends, drain accepted sends, write the close frame and
wait for the peer's close or the close-wait deadline/stop. A repeated close waits for the same
handshake and succeeds once the connection is closed. -/
def close (conn : WebSocketConnection) (code : Option Nat) (reason : String) :
    LeanIn.Runtime.Pinned (Except WebSocketSendFailure Unit) := do
  let rt := runtime conn
  let action ← LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    match st.outcome with
    | some outcome =>
        match outcome with
        | .closed _ | .peerClosed _ => pure (.doneOk : CloseAction)
        | other => pure (.doneErr (sendFailureOfOutcome other) : CloseAction)
    | none =>
        if st.session.localClose then
          let slot ← LeanIn.Task.Slot.new
          let st1 : RuntimeState :=
            { st with
                handshakeWaiters := st.handshakeWaiters.push slot
                peerInitiatedClose := st.peerInitiatedClose || st.session.peerClosed }
          rt.state.set st1
          wakePumpIO rt
          if closeNeedsRead st1 then wakeReaderIO rt else pure ()
          pure (.wait slot : CloseAction)
        else
          match Http.WebSocket.ServerSession.commitLocalClose st.session code reason with
          | .error error => pure (.bad (sendFailureOfFrameError error) : CloseAction)
          | .ok session' =>
              let info : Http.WebSocket.CloseInfo := { code := code, reason := reason }
              let localInfo :=
                match st.localCloseInfo with
                | some existing => some existing
                | none => some info
              let peerInitiated := st.peerInitiatedClose || st.session.peerClosed
              let closedFailure := WebSocketFailure.transport "the connection is closed"
              for waiter in st.nextWaiters do
                completeSlot waiter (.error closedFailure)
              let slot ← LeanIn.Task.Slot.new
              let st1 : RuntimeState :=
                { st with
                    session := session'
                    localCloseInfo := localInfo
                    peerInitiatedClose := peerInitiated
                    nextWaiters := []
                    handshakeWaiters := st.handshakeWaiters.push slot }
              rt.state.set st1
              wakePumpIO rt
              if closeNeedsRead st1 then wakeReaderIO rt else pure ()
              pure (.wait slot : CloseAction)
  match action with
  | .doneOk => pure (.ok ())
  | .doneErr failure => pure (.error failure)
  | .bad failure => pure (.error failure)
  | .wait slot => awaitSendSlot rt slot

/-- The terminal outcome, once one has been decided. -/
def outcome? (conn : WebSocketConnection) :
    LeanIn.Runtime.Pinned (Option WebSocketOutcome) := do
  let rt := runtime conn
  LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    pure st.outcome

/-- Whether the connection is closing or closed: the terminal state is decided, or a close has
been committed or observed. -/
def isClosed? (conn : WebSocketConnection) : LeanIn.Runtime.Pinned Bool := do
  let rt := runtime conn
  LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    pure (st.outcome.isSome || st.session.ended || st.session.localClose
      || st.session.peerClosed)

end WebSocketConnection


private inductive HandlerFinish where
  | doneNow
  | handshake (slot : LeanIn.Task.Slot (Except WebSocketSendFailure Unit))
  | drain (slot : LeanIn.Task.Slot (Except WebSocketSendFailure Unit))

private def finalizeHandlerReturn (rt : WebSocketRuntime) : LeanIn.Runtime.Pinned Unit := do
  let action ← LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    if st.outcome.isSome then
      pure (.doneNow : HandlerFinish)
    else if st.session.localClose then
      let slot ← LeanIn.Task.Slot.new
      let st1 : RuntimeState :=
        { st with handshakeWaiters := st.handshakeWaiters.push slot }
      rt.state.set st1
      wakePumpIO rt
      if closeNeedsRead st1 then wakeReaderIO rt else pure ()
      pure (.handshake slot : HandlerFinish)
    else if st.session.peerClosed then
      let st1 : RuntimeState := { st with peerInitiatedClose := true }
      let st2 ← resolveHandshakeIfReadyIO st1
      rt.state.set st2
      maybeCompleteDoneIO rt
      pure (.doneNow : HandlerFinish)
    else
      match Http.WebSocket.ServerSession.commitLocalClose st.session (some 1000) "" with
      | .error _ =>
          rt.state.set {st with outcome := some (.closed none)}
          maybeCompleteDoneIO rt
          pure (.doneNow : HandlerFinish)
      | .ok session' =>
          let info : Http.WebSocket.CloseInfo := { code := some 1000, reason := "" }
          let closePending := session'.queue.closeCommitted && !st.closeWritten
          if closePending then
            let slot ← LeanIn.Task.Slot.new
            let st1 : RuntimeState :=
              { st with
                  session := session'
                  localCloseInfo := some info
                  closeDrainWaiters := st.closeDrainWaiters.push slot }
            rt.state.set st1
            wakePumpIO rt
            pure (.drain slot : HandlerFinish)
          else
            let st1 : RuntimeState :=
              { st with
                  session := session'
                  localCloseInfo := some info
                  outcome := some (.closed (some info)) }
            rt.state.set st1
            maybeCompleteDoneIO rt
            pure (.doneNow : HandlerFinish)
  match action with
  | .doneNow => pure ()
  | .handshake slot => do
      let _ ← awaitSendSlot rt slot
      pure ()
  | .drain slot => do
      match ← awaitSendSlot rt slot with
      | .error _ => pure ()
      | .ok () =>
          LeanIn.Runtime.Pinned.liftIO do
            let st ← rt.state.get
            if st.outcome.isNone then
              let outcome := WebSocketOutcome.closed st.localCloseInfo
              rt.state.set {st with outcome := some outcome}
              maybeCompleteDoneIO rt

private structure StopWatch where
  monitor : LeanIn.Runtime.PinnedTask Unit
  cellWatcher : LeanIn.Runtime.PinnedTask Unit
  token : LeanIn.Task.Cancel
  watchId : Option Nat

private def releaseStopWatch (watch : StopWatch) : LeanIn.Runtime.Pinned Unit := do
  cancelChild watch.monitor
  cancelChild watch.cellWatcher
  LeanIn.Runtime.Pinned.liftIO do
    match watch.watchId with
    | some id => LeanIn.Task.Cancel.unwatch watch.token id
    | none => pure ()

/-- Serve one WebSocket connection over a taken-over H1.1 upgrade channel.

`afterHead` is the bytes the route already read past the request head and seeds the initial
pending input. The read loop uses `UpgradeChannel.recvWith?` with `config.readChunkBytes` and
`config.readControls`; a read failure, protocol or
bound refusal, close handshake and stop/deadline are mapped to a typed `WebSocketOutcome`. The
handler receives the connection token and its completion is the continuation's end: a normal
return commits a graceful 1000 close after draining accepted sends, while a handler error records
`.handlerFailure` with a best-effort 1011 close. The outcome is always returned; the connection's
own reader and writer tasks are cancelled and drained before this returns, so only this
connection ends and the enclosing route keeps serving. -/
def serveWebSocketConnection {cap : Nat} (config : WebSocketConfig)
    (channel : UpgradeChannel cap) (afterHead : ByteArray)
    (handler : WebSocketConnection → LeanIn.Runtime.Pinned Unit) :
    LeanIn.Runtime.Pinned WebSocketOutcome := do
  let rt ← LeanIn.Runtime.Pinned.liftIO do
    let state ← IO.mkRef
      ({ session := Http.WebSocket.ServerSession.State.initial afterHead } : RuntimeState)
    let done ← LeanIn.Task.Slot.new
    let stopObserved ← LeanIn.Task.Slot.new
    pure ({ config := config, state := state, done := done, stopObserved := stopObserved,
            clock := config.clock? } : WebSocketRuntime)
  let preFired ← LeanIn.Runtime.Pinned.liftIO (stopArmReady config.readControls)
  if preFired then
    LeanIn.Runtime.Pinned.liftIO do
      let st ← rt.state.get
      rt.state.set {st with outcome := some .cancelled, doneCompleted := true}
    return .cancelled
  let stopWatch? : Option StopWatch ←
    match config.readControls.stop with
    | none => pure none
    | some stop => do
        let watchId ← LeanIn.Runtime.Pinned.liftIO
          (LeanIn.Task.Cancel.watch stop.token (completeSlot rt.stopObserved ()))
        let monitor ← spawnStarted
          (show LeanIn.Runtime.Pinned Unit from do
            let _ ← LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Slot.await rt.stopObserved)
            cancelConnection rt)
        let cellWatcher ← spawnStarted
          (show LeanIn.Runtime.Pinned Unit from do
            let _ ← LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Async.await stop)
            LeanIn.Runtime.Pinned.liftIO (completeSlot rt.stopObserved ()))
        pure (some { monitor := monitor, cellWatcher := cellWatcher, token := stop.token,
                     watchId := watchId })
  let readerTask ← spawnStarted (readerLoop rt channel)
  let pumpTask ← spawnStarted (pumpLoop rt channel)
  let conn := mkWebSocketConnection rt
  let handlerTask ← spawnStarted
    (show LeanIn.Runtime.Pinned Unit from do
      let result : Except IO.Error Unit ←
        try
          handler conn
          pure (.ok ())
        catch error =>
          pure (.error error)
      match result with
      | .ok () => finalizeHandlerReturn rt
      | .error error =>
          if LeanIn.Runtime.Pinned.isCancelled error then
            pure ()
          else
            settleHandlerFailure rt (toString error))
  let outcome ← LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Slot.await rt.done)
  LeanIn.Runtime.Pinned.liftIO do
    let st ← rt.state.get
    rt.state.set {st with readerStopped := true, pumpStopped := true}
  cancelChild handlerTask
  cancelChild readerTask
  cancelChild pumpTask
  match stopWatch? with
  | some watch => releaseStopWatch watch
  | none => pure ()
  pure outcome

/-- Build the typed handover for a request in a mixed HTTP/SSE/WebSocket route. A refused
handshake is returned as the typed refusal, leaving the caller free to answer with
`webSocketRefusalResponse`; a valid handshake returns the 101 response and a continuation that
runs the connection runtime and returns when the connection ends. -/
def webSocketHandover {cap : Nat} (config : WebSocketConfig) (request : PinnedRequest)
    (handler : WebSocketConnection → LeanIn.Runtime.Pinned Unit) :
    LeanIn.Runtime.Pinned
      (Except WebSocketHandshakeRefusal (PinnedHandover (UpgradeChannel cap))) := do
  match webSocketHandshake config request.head with
  | .error refusal => pure (.error refusal)
  | .ok handshake =>
      match webSocketHandshakeResponse handshake with
      | .error message =>
          throw (.userError s!"webSocketHandshakeResponse refused the accepted handshake: {message}")
      | .ok response =>
          pure (.ok
            { response := response,
              continuation := fun afterHead channel => do
                let _ ← serveWebSocketConnection config channel afterHead handler
                pure () })

/-- Upgrade result helper for `serveH1CarrierGroupPinnedStreamingUpgrade` and mixed-path handlers:
a valid request returns `.handover` with the exact 101 head; a refused request invokes
`onRefusal` and returns the deterministic refusal `.response`. `onOutcome` receives the connection
outcome before the continuation returns. -/
def webSocketUpgrade {cap : Nat} (config : WebSocketConfig) (request : PinnedRequest)
    (handler : WebSocketConnection → LeanIn.Runtime.Pinned Unit)
    (onOutcome : WebSocketOutcome → LeanIn.Runtime.Pinned Unit := fun _ => pure ())
    (onRefusal : WebSocketHandshakeRefusal → LeanIn.Runtime.Pinned Unit := fun _ => pure ()) :
    LeanIn.Runtime.Pinned (PinnedHandlerResult (UpgradeChannel cap)) := do
  match webSocketHandshake config request.head with
  | .error refusal => do
      onRefusal refusal
      pure (.response (webSocketRefusalResponse refusal))
  | .ok handshake =>
      match webSocketHandshakeResponse handshake with
      | .error message =>
          throw (.userError s!"webSocketHandshakeResponse refused the accepted handshake: {message}")
      | .ok response =>
          pure (.handover
            { response := response,
              continuation := fun afterHead channel => do
                let outcome ← serveWebSocketConnection config channel afterHead handler
                onOutcome outcome })

/-- A `PinnedStreamingUpgradeHandler` wrapper for `serveH1CarrierGroupPinnedStreamingUpgrade`
and for mixed-path handlers that delegate a request to the WebSocket component. The caller's
`Context` is ignored. -/
def webSocketHandler {cap : Nat} {Context : Type} (config : WebSocketConfig)
    (handler : WebSocketConnection → LeanIn.Runtime.Pinned Unit)
    (onOutcome : WebSocketOutcome → LeanIn.Runtime.Pinned Unit := fun _ => pure ())
    (onRefusal : WebSocketHandshakeRefusal → LeanIn.Runtime.Pinned Unit := fun _ => pure ()) :
    PinnedStreamingUpgradeHandler Context (UpgradeChannel cap) :=
  fun _context request =>
    webSocketUpgrade (cap := cap) config request handler onOutcome onRefusal


end HttpServerLeanin

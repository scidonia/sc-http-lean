/-
  Package-internal implementation of the `TransportQuic` client over leanin-quic's
  `QuicDriver`.

  ## Owner-lane model

  A `Session` wraps one `QuicDriver.ConnectionHandle` started with `SessionOptions.liveHook`.
  All adapter protocol state lives in one `IO.Ref AdapterState` touched only from the
  connection's owner lane: the live turn hook runs there, and every public operation guards the
  caller's `OwnerLane` against the session's lane before touching state. A public operation on
  another lane returns typed `Error.wrongLane`. Off-lane observation reads a separate
  mutex-protected `Observation` snapshot plus the driver's lock-free observation.

  Public operations append a `Command` carrying a one-shot `Join` reply and request an
  owner-lane turn through `ConnectionHandle.requestTurn`. The hook drains the command queue
  first, feeds the pure `Http.H3.Connection.step` engine deterministic events, applies the
  returned actions through `TurnContext`, reads inbound stream bytes through `TurnContext.takeData`,
  fires explicit `Quic.Time` deadlines, and schedules the next wake.

  ## Backpressure

  Each request buffers response events in its `RequestState`. A request's response reads are
  withheld while its buffered data bytes are at `Limits.maxBufferedResponseBytes`, so the driver
  retains unread stream data and QUIC flow control blocks the peer. `RequestHandle.next?` pops
  one event and requests a turn so reading resumes. Request-body writes go through a per-stream
  `LocalStream.queue`; a partial `TurnContext.write` retains the unread suffix and retries on
  later turns, and `sendBody` refuses to queue beyond `Limits.sendBufferBytes` (`bodyTooLarge`)
  so buffering stays bounded.

  ## Turn discipline

  Nothing in the hook blocks or sleeps. Every operation is synchronous owner-lane `IO` over
  `TurnContext`; deferred opens and writes stay queued for the next turn, and the hook asks
  `TurnContext.requestTurn`/`requestTurnAt` whenever work or a deadline remains.
-/
import TransportQuic.Error
import TransportQuic.Config
import QuicDriver
import Http.H3
import LeanIn

namespace TransportQuic
namespace Internal

open Http.H3
open QuicDriver

abbrev Reply (α : Type) := LeanIn.Task.Join (Except Error α)

abbrev WaiterJoin := LeanIn.Task.Join (Except Error (Option ResponseEvent))

/-- One stream operation retained in a local stream's queue until the driver accepts it. -/
inductive LocalOp where
  | write (bytes : ByteArray) (fin : Bool)
  | reset (code : Nat)
  | stopSending (code : Nat)

/-- Per-local-stream bookkeeping: its driver stream id once opened, whether an open is still
pending, and the FIFO of operations waiting on the stream. -/
structure LocalStream where
  h3Id : Nat
  kind : Quic.StreamType
  driverSid : Option Quic.StreamId := none
  openPending : Bool := false
  queue : List LocalOp := []
  queuedBytes : Nat := 0

/-- Per-request application state: explicit deadline, queued response events, bounded buffered
byte count, parked consumers, and the single terminal outcome. -/
structure RequestState where
  streamId : Nat
  deadline : Option Quic.Time := none
  events : Array ResponseEvent := #[]
  bufferedBytes : Nat := 0
  waiters : List WaiterJoin := []
  failure : Option Error := none
  completed : Bool := false
  terminal : Bool := false

/-- One application command posted to the owner-lane hook. -/
inductive Command where
  | ensureStarted (reply : Reply Unit)
  | openRequest (request : Http.H3.Request.Request) (deadline : Option Quic.Time)
      (reply : Reply Nat)
  | sendBody (streamId : Nat) (bytes : ByteArray) (fin : Bool) (reply : Reply Unit)
  | cancel (streamId : Nat) (reply : Reply Unit)
  | setDeadline (streamId : Nat) (deadline : Option Quic.Time) (reply : Reply Unit)
  | close (reply : Reply Unit)

/-- The complete owner-lane adapter state. -/
structure AdapterState where
  h3 : Http.H3.Connection.State
  config : ClientConfig
  started : Bool := false
  closing : Bool := false
  closed : Bool := false
  connectionFailure : Option Error := none
  connectionFailureFed : Bool := false
  localStreams : Array LocalStream := #[]
  requests : Array RequestState := #[]
  commands : List Command := []
  /-- HTTP/3 events produced by adapter-side driver outcomes (stream resets, connection loss)
  waiting to be fed to the pure engine. -/
  pendingEvents : List Http.H3.Connection.Event := []
  /-- The earliest per-request deadline already armed with the driver, so an unchanged deadline
  is not re-armed on every turn. -/
  armedDeadline : Option Quic.Time := none

/-- One client session: the owner lane, the driver handle, the owner-lane adapter state, the
off-lane observation cell, the captured owner-route push for resolving parked joins, and the
validated configuration. -/
structure Session where
  ownerLane : QuicDriver.OwnerLane
  driver : QuicDriver.ConnectionHandle
  stateRef : IO.Ref AdapterState
  obsMutex : Std.Mutex Observation
  pushItem : LeanIn.Task.Item → BaseIO Unit
  config : ClientConfig

private def satSub (a b : Nat) : Nat :=
  if a ≥ b then a - b else 0

private def liftIO {α : Type} (action : IO α) : LeanIn.Task.EAsync Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

private def captureDriver {α : Type}
    (action : LeanIn.Task.EAsync QuicDriver.DriverError α) :
    LeanIn.Task.EAsync Error (Except QuicDriver.DriverError α) :=
  ⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩

private def capturePush :
    LeanIn.Task.EAsync Error (LeanIn.Task.Item → BaseIO Unit) :=
  ⟨fun k ctx =>
    match ctx.ownerWake? with
    | some push =>
        k (.ok (fun item => do
          let _ ← push item
          pure ())) ctx
    | none =>
        k (.ok (fun item => do
          ctx.resume item)) ctx⟩

private def awaitReply {α : Type} (reply : Reply α) :
    LeanIn.Task.EAsync Error α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady reply ctx (fun result ctx' =>
    match result with
    | .ok value => k (.ok value) ctx'
    | .error error => k (.error error) ctx')⟩

private def resolveReply {α : Type} (pushItem : LeanIn.Task.Item → BaseIO Unit)
    (reply : Reply α) (result : Except Error α) : IO Unit :=
  LeanIn.Task.Join.resolveFirst reply pushItem result

/-! ## Owner-lane state helpers -/

private def findIndexWhere {α : Type} (array : Array α) (predicate : α → Bool) : Option Nat :=
  array.findIdx? predicate

private def getRequest? (st : AdapterState) (streamId : Nat) : Option RequestState :=
  st.requests.toList.find? (fun request => request.streamId == streamId)

private def setRequest (st : AdapterState) (streamId : Nat)
    (request : RequestState) : AdapterState :=
  match findIndexWhere st.requests (fun existing => existing.streamId == streamId) with
  | some index => { st with requests := st.requests.set! index request }
  | none => { st with requests := st.requests.push request }

private def ensureRequest (st : AdapterState) (streamId : Nat) : AdapterState :=
  if (getRequest? st streamId).isSome then st
  else setRequest st streamId { streamId := streamId }

private def getLocal? (st : AdapterState) (h3Id : Nat) : Option LocalStream :=
  st.localStreams.toList.find? (fun streamState => streamState.h3Id == h3Id)

private def setLocal (st : AdapterState) (h3Id : Nat) (streamState : LocalStream) : AdapterState :=
  match findIndexWhere st.localStreams (fun existing => existing.h3Id == h3Id) with
  | some index => { st with localStreams := st.localStreams.set! index streamState }
  | none => { st with localStreams := st.localStreams.push streamState }

private def ensureLocal (st : AdapterState) (h3Id : Nat) (kind : Quic.StreamType)
    (openPending : Bool) : AdapterState :=
  if (getLocal? st h3Id).isSome then st
  else
    setLocal st h3Id
      { h3Id := h3Id, kind := kind, openPending := openPending }

private def appendLocalOp (st : AdapterState) (h3Id : Nat) (op : LocalOp) : AdapterState :=
  match getLocal? st h3Id with
  | some streamState =>
      let extra := match op with
        | .write bytes _ => bytes.size
        | _ => 0
      let next := { streamState with
        queue := streamState.queue ++ [op]
        queuedBytes := streamState.queuedBytes + extra }
      setLocal st h3Id next
  | none =>
      let kind : Quic.StreamType := if h3Id % 4 == 2 then .uni else .bidi
      let extra := match op with
        | .write bytes _ => bytes.size
        | _ => 0
      setLocal st h3Id
        { h3Id := h3Id, kind := kind, openPending := true, queue := [op],
          queuedBytes := extra }

private def prependLocalOp (st : AdapterState) (h3Id : Nat) (op : LocalOp) : AdapterState :=
  match getLocal? st h3Id with
  | some streamState =>
      setLocal st h3Id { streamState with queue := op :: streamState.queue }
  | none =>
      let kind : Quic.StreamType := if h3Id % 4 == 2 then .uni else .bidi
      setLocal st h3Id
        { h3Id := h3Id, kind := kind, openPending := true, queue := [op] }

private def dropLocalQueue (st : AdapterState) (h3Id : Nat) : AdapterState :=
  match getLocal? st h3Id with
  | some streamState =>
      setLocal st h3Id { streamState with queue := [], queuedBytes := 0 }
  | none => st

private def recordConnectionFailure (st : AdapterState) (error : Error) : AdapterState :=
  let existing := match st.connectionFailure with
    | some found => some found
    | none => some error
  { st with connectionFailure := existing }

private def setLocalFailure (st : AdapterState) (h3Id : Nat)
    (error : QuicDriver.DriverError) : AdapterState :=
  let terminal? := match getRequest? st h3Id with
    | some request => request.terminal
    | none => false
  let st := dropLocalQueue st h3Id
  if terminal? then st
  else
    match error with
    | .streamReset code =>
        { st with pendingEvents := st.pendingEvents ++ [.streamReset h3Id code] }
    | .streamStopped code =>
        { st with pendingEvents := st.pendingEvents ++ [.stopSending h3Id code] }
    | .streamClosed | .handleClosed =>
        { st with pendingEvents := st.pendingEvents ++ [.streamReset h3Id 0] }
    | other =>
        let mapped := Error.ofDriver other
        let st := recordConnectionFailure st mapped
        { st with
          closed := true,
          pendingEvents :=
            st.pendingEvents ++ [.transportClosed .h3InternalError (Error.describe mapped)] }

/-! ## Waiter delivery -/

private def planWaiterDeliveryGo (request : RequestState) (pending : List WaiterJoin)
    (resolved : List (WaiterJoin × Except Error (Option ResponseEvent))) :
    RequestState × List (WaiterJoin × Except Error (Option ResponseEvent)) :=
  match pending with
  | [] => ({ request with waiters := [] }, resolved.reverse)
  | waiter :: rest =>
      if request.events.size > 0 then
        let event := request.events[0]!
        let remaining := request.events.extract 1 request.events.size
        let request :=
          { request with
            events := remaining
            bufferedBytes := satSub request.bufferedBytes event.bufferedSize }
        planWaiterDeliveryGo request rest ((waiter, .ok (some event)) :: resolved)
      else
        match request.failure with
        | some failure =>
            planWaiterDeliveryGo request rest ((waiter, .error failure) :: resolved)
        | none =>
            if request.completed then
              planWaiterDeliveryGo request rest ((waiter, .ok none) :: resolved)
            else
              ({ request with waiters := pending }, resolved.reverse)

private def deliverToWaiters (pushItem : LeanIn.Task.Item → BaseIO Unit)
    (request : RequestState) : IO RequestState := do
  let (updated, resolved) := planWaiterDeliveryGo request request.waiters []
  for (waiter, result) in resolved do
    LeanIn.Task.Join.resolveFirst waiter pushItem result
  pure updated

private def mapResponseEvent : Http.H3.Request.ResponseEvent → ResponseEvent
  | .responseHead status fields =>
      .head { status := status, headers := fields.map RequestField.ofH3 }
  | .data chunk => .data chunk
  | .trailers fields => .trailers (fields.map RequestField.ofH3)
  | .completed => .completed

private def outcomeError (st : AdapterState)
    (outcome : Http.H3.Request.RequestOutcome) : Option Error :=
  match outcome with
  | .completed => none
  | .cancelled => some .streamCancelled
  | .deadline => some .deadline
  | .goAwayUnprocessed lastStreamId => some (.goAway lastStreamId)
  | .streamReset code => some (.streamReset code.toNat)
  | .stopSending code => some (.stopSending code.toNat)
  | .connectionClosed protocolError =>
      match st.connectionFailure with
      | some error => some error
      | none =>
          if protocolError.code == .h3NoError then some .closed
          else some (.protocolError protocolError)

private def completeRequest (st : AdapterState)
    (pushItem : LeanIn.Task.Item → BaseIO Unit) (streamId : Nat)
    (outcome : Http.H3.Request.RequestOutcome) : IO AdapterState := do
  let existing := (getRequest? st streamId).getD { streamId := streamId }
  match outcome with
  | .completed =>
      let request := { existing with terminal := true, completed := true }
      let request ← deliverToWaiters pushItem request
      pure (setRequest st streamId request)
  | _ =>
      let failure := outcomeError st outcome
      let request :=
        { existing with
          terminal := true,
          completed := false,
          failure := match failure with | some error => some error | none => existing.failure,
          events := #[],
          bufferedBytes := 0 }
      let request ← deliverToWaiters pushItem request
      pure (setRequest st streamId request)

/-! ## Action application -/

partial def applyAction (ctx : TurnContext) (pushItem : LeanIn.Task.Item → BaseIO Unit)
    (st : AdapterState) (action : Http.H3.Connection.Action) : IO AdapterState := do
  match action with
  | .openUniStream _ streamId =>
      pure (ensureLocal st streamId .uni true)
  | .openBidiStream streamId =>
      let st := ensureLocal st streamId .bidi true
      let st := ensureRequest st streamId
      pure st
  | .writeStream streamId bytes fin =>
      pure (appendLocalOp st streamId (.write bytes fin))
  | .resetStream streamId code =>
      let st := ensureLocal st streamId (if streamId % 4 == 2 then .uni else .bidi) true
      match getLocal? st streamId with
      | some streamState =>
          pure (setLocal st streamId
            { streamState with queue := [.reset code.toNat], queuedBytes := 0 })
      | none => pure st
  | .stopSending streamId code =>
      pure (prependLocalOp st streamId (.stopSending code.toNat))
  | .closeConnection code reason =>
      let closeResult ← TurnContext.closeApplication ctx code.toNat reason.toUTF8
      match closeResult with
      | .error driverError =>
          let st := recordConnectionFailure st (Error.ofDriver driverError)
          pure { st with closing := true, closed := true }
      | .ok () =>
          let failure :=
            match code with
            | .h3NoError => Error.closed
            | _ => Error.protocolError { code := code, detail := reason }
          let st := { st with closing := true, closed := true }
          pure { st with connectionFailure := match st.connectionFailure with | some e => some e | none => some failure }
  | .responseEvent streamId event =>
      let mapped := mapResponseEvent event
      let st := ensureRequest st streamId
      let request := (getRequest? st streamId).getD { streamId := streamId }
      let request :=
        { request with
          events := request.events.push mapped
          bufferedBytes := request.bufferedBytes + mapped.bufferedSize }
      let request ← deliverToWaiters pushItem request
      pure (setRequest st streamId request)
  | .requestComplete streamId outcome =>
      completeRequest st pushItem streamId outcome

partial def applyActions (ctx : TurnContext) (pushItem : LeanIn.Task.Item → BaseIO Unit)
    (st : AdapterState) (actions : Array Http.H3.Connection.Action) : IO AdapterState := do
  let mut current := st
  for action in actions do
    current ← applyAction ctx pushItem current action
  pure current

partial def applyEvent (ctx : TurnContext) (pushItem : LeanIn.Task.Item → BaseIO Unit)
    (st : AdapterState) (event : Http.H3.Connection.Event) : IO AdapterState := do
  match Http.H3.Connection.step st.h3 event with
  | .error _ => pure st
  | .ok (nextState, actions) =>
      let st := { st with h3 := nextState }
      applyActions ctx pushItem st actions

/-! ## Local stream flushing -/

partial def flushQueue (ctx : TurnContext) (st : AdapterState) (h3Id : Nat) :
    IO AdapterState := do
  match getLocal? st h3Id with
  | none => pure st
  | some streamState =>
      match streamState.driverSid with
      | none => pure st
      | some driverSid =>
          match streamState.queue with
          | [] => pure st
          | op :: rest =>
              match op with
              | .write bytes fin =>
                  match ← TurnContext.write ctx driverSid bytes fin with
                  | .ok accepted =>
                      if accepted.accepted < bytes.size then
                        let remaining :=
                          ByteArray.mk (bytes.toList.drop accepted.accepted).toArray
                        let next :=
                          { streamState with
                            queue := LocalOp.write remaining fin :: rest
                            queuedBytes := satSub streamState.queuedBytes accepted.accepted }
                        pure (setLocal st h3Id next)
                      else if fin && !accepted.finApplied then
                        pure (setLocal st h3Id
                          { streamState with queue := LocalOp.write ByteArray.empty true :: rest })
                      else
                        let next :=
                          { streamState with
                            queue := rest
                            queuedBytes := satSub streamState.queuedBytes bytes.size }
                        flushQueue ctx (setLocal st h3Id next) h3Id
                  | .deferred _ => pure st
                  | .refused (.engine .invalidState) =>
                      -- QUIC congestion admission refuses a write while the in-flight window is
                      -- full instead of parking it. Keep the queued write and its accounting
                      -- intact: the incoming ACK packets drive later live-hook turns, which retry
                      -- `flushStreams` once congestion window is available. This is not a
                      -- connection failure.
                      pure st
                  | .refused error =>
                      let next :=
                        { streamState with
                          queue := rest
                          queuedBytes := satSub streamState.queuedBytes bytes.size }
                      pure (setLocalFailure (setLocal st h3Id next) h3Id error)
              | .reset code =>
                  match ← TurnContext.reset ctx driverSid code with
                  | .ok () =>
                      let next := { streamState with queue := rest }
                      flushQueue ctx (setLocal st h3Id next) h3Id
                  | .error error =>
                      pure (setLocalFailure (setLocal st h3Id { streamState with queue := rest })
                        h3Id error)
              | .stopSending code =>
                  match ← TurnContext.stopSending ctx driverSid code with
                  | .ok () =>
                      let next := { streamState with queue := rest }
                      flushQueue ctx (setLocal st h3Id next) h3Id
                  | .error error =>
                      pure (setLocalFailure (setLocal st h3Id { streamState with queue := rest })
                        h3Id error)

partial def flushStream (ctx : TurnContext) (st : AdapterState) (h3Id : Nat) :
    IO AdapterState := do
  match getLocal? st h3Id with
  | none => pure st
  | some streamState =>
      if streamState.openPending && streamState.driverSid.isNone then
        match ← TurnContext.«open» ctx streamState.kind with
        | .ok driverSid =>
            let next := { streamState with driverSid := some driverSid, openPending := false }
            flushQueue ctx (setLocal st h3Id next) h3Id
        | .deferred _ => pure st
        | .refused error => pure (setLocalFailure st h3Id error)
      else
        flushQueue ctx st h3Id

partial def flushStreams (ctx : TurnContext) (st : AdapterState) : IO AdapterState := do
  let ids := st.localStreams.toList.map (fun streamState => streamState.h3Id)
  let mut current := st
  for h3Id in ids do
    current ← flushStream ctx current h3Id
  pure current

partial def drainPending (fuel : Nat) (ctx : TurnContext)
    (pushItem : LeanIn.Task.Item → BaseIO Unit) (st : AdapterState) : IO AdapterState := do
  match fuel, st.pendingEvents with
  | 0, _ => pure st
  | _, [] => pure st
  | fuel + 1, event :: rest =>
      let st := { st with pendingEvents := rest }
      let st ← applyEvent ctx pushItem st event
      let st ← flushStreams ctx st
      drainPending fuel ctx pushItem st

private def startFlushed (st : AdapterState) : Bool :=
  st.localStreams.toList.all fun streamState =>
    streamState.kind != .uni
      || (!streamState.openPending && streamState.driverSid.isSome && streamState.queue.isEmpty)

/-! ## Command processing -/

partial def processCommands (fuel : Nat) (ctx : TurnContext)
    (pushItem : LeanIn.Task.Item → BaseIO Unit) (batch : TurnBatch)
    (st : AdapterState) : IO AdapterState := do
  match fuel, st.commands with
  | 0, _ => pure st
  | _, [] => pure st
  | fuel + 1, command :: rest =>
      match command with
      | .ensureStarted reply =>
          if st.closed then
            resolveReply pushItem reply (.error (st.connectionFailure.getD .closed))
            processCommands fuel ctx pushItem batch { st with commands := rest }
          else if st.started && startFlushed st then
            resolveReply pushItem reply (.ok ())
            processCommands fuel ctx pushItem batch { st with commands := rest }
          else
            let st ←
              if st.started then pure st
              else
                let st ← applyEvent ctx pushItem st .start
                let st := { st with started := true }
                flushStreams ctx st
            let st ← drainPending 8 ctx pushItem st
            if st.started && startFlushed st then
              resolveReply pushItem reply (.ok ())
              processCommands fuel ctx pushItem batch { st with commands := rest }
            else
              pure st
      | .openRequest request deadline reply =>
          let st := { st with commands := rest }
          if st.closed || st.closing then
            resolveReply pushItem reply (.error .closed)
            processCommands fuel ctx pushItem batch st
          else if !st.started then
            resolveReply pushItem reply (.error (.requestRefused "connection not started"))
            processCommands fuel ctx pushItem batch st
          else
            let active := (st.requests.toList.filter (fun entry => !entry.terminal)).length
            if active ≥ st.config.limits.maxPendingRequests then
              resolveReply pushItem reply
                (.error (.requestRefused
                  s!"too many pending requests ({st.config.limits.maxPendingRequests})"))
              processCommands fuel ctx pushItem batch st
            else
              match Http.H3.Connection.step st.h3 (.submit request) with
              | .error protocolError =>
                  resolveReply pushItem reply (.error (.requestRefused protocolError.detail))
                  processCommands fuel ctx pushItem batch st
              | .ok (nextH3, actions) =>
                  let streamId? := actions.findSome? fun action =>
                    match action with
                    | .openBidiStream streamId => some streamId
                    | _ => none
                  match streamId? with
                  | none =>
                      resolveReply pushItem reply
                        (.error (.requestRefused "internal: submit produced no stream open"))
                      processCommands fuel ctx pushItem batch { st with h3 := nextH3 }
                  | some streamId =>
                      let st := { st with h3 := nextH3 }
                      let existing := (getRequest? st streamId).getD { streamId := streamId }
                      let st := setRequest st streamId { existing with deadline := deadline }
                      let st ← applyActions ctx pushItem st actions
                      let st ← flushStreams ctx st
                      let st ← drainPending 8 ctx pushItem st
                      resolveReply pushItem reply (.ok streamId)
                      processCommands fuel ctx pushItem batch st
      | .sendBody streamId bytes fin reply =>
          let st := { st with commands := rest }
          if st.closed || st.closing then
            resolveReply pushItem reply (.error .closed)
            processCommands fuel ctx pushItem batch st
          else
            let queued := match getLocal? st streamId with
              | some streamState => streamState.queuedBytes
              | none => 0
            let bound := st.config.limits.sendBufferBytes
            if queued + bytes.size > bound then
              resolveReply pushItem reply (.error (.bodyTooLarge bound))
              processCommands fuel ctx pushItem batch st
            else
              match Http.H3.Connection.step st.h3 (.sendBody streamId bytes fin) with
              | .error protocolError =>
                  resolveReply pushItem reply (.error (.requestRefused protocolError.detail))
                  processCommands fuel ctx pushItem batch st
              | .ok (nextH3, actions) =>
                  let st := { st with h3 := nextH3 }
                  let st ← applyActions ctx pushItem st actions
                  let st ← flushStreams ctx st
                  let st ← drainPending 8 ctx pushItem st
                  resolveReply pushItem reply (.ok ())
                  processCommands fuel ctx pushItem batch st
      | .cancel streamId reply =>
          let st := { st with commands := rest }
          let terminal? := match getRequest? st streamId with
            | some request => request.terminal
            | none => true
          if terminal? || st.closed then
            resolveReply pushItem reply (.ok ())
            processCommands fuel ctx pushItem batch st
          else
            match Http.H3.Connection.step st.h3 (.cancel streamId) with
            | .error protocolError =>
                resolveReply pushItem reply (.error (.requestRefused protocolError.detail))
                processCommands fuel ctx pushItem batch st
            | .ok (nextH3, actions) =>
                let st := { st with h3 := nextH3 }
                let st ← applyActions ctx pushItem st actions
                let st ← flushStreams ctx st
                let st ← drainPending 8 ctx pushItem st
                resolveReply pushItem reply (.ok ())
                processCommands fuel ctx pushItem batch st
      | .setDeadline streamId deadline reply =>
          let st := { st with commands := rest }
          match getRequest? st streamId with
          | some request =>
              if request.terminal then
                resolveReply pushItem reply (.ok ())
                processCommands fuel ctx pushItem batch st
              else
                let st := setRequest st streamId { request with deadline := deadline }
                resolveReply pushItem reply (.ok ())
                processCommands fuel ctx pushItem batch st
          | none =>
              resolveReply pushItem reply (.ok ())
              processCommands fuel ctx pushItem batch st
      | .close reply =>
          let st := { st with commands := rest }
          if st.closing || st.closed then
            resolveReply pushItem reply (.ok ())
            processCommands fuel ctx pushItem batch st
          else
            match Http.H3.Connection.step st.h3 .close with
            | .error _ =>
                let st := { st with closing := true, closed := true }
                resolveReply pushItem reply (.ok ())
                processCommands fuel ctx pushItem batch st
            | .ok (nextH3, actions) =>
                let st := { st with h3 := nextH3, closing := true }
                let st ← applyActions ctx pushItem st actions
                let st ← flushStreams ctx st
                let st ← drainPending 8 ctx pushItem st
                resolveReply pushItem reply (.ok ())
                processCommands fuel ctx pushItem batch st

/-! ## Inbound processing -/

partial def closeConnectionWith (ctx : TurnContext)
    (pushItem : LeanIn.Task.Item → BaseIO Unit) (st : AdapterState) (error : Error) :
    IO AdapterState := do
  if st.closed && st.connectionFailure.isSome then
    pure st
  else
    let failure := match st.connectionFailure with
      | some existing => existing
      | none => error
    let st := { st with closed := true, connectionFailure := some failure }
    if st.started && !st.connectionFailureFed then
      let st := { st with connectionFailureFed := true }
      let st ← applyEvent ctx pushItem st
        (.transportClosed .h3InternalError (Error.describe failure))
      let st ← flushStreams ctx st
      drainPending 8 ctx pushItem st
    else
      pure st

partial def handleTakeDataClosed (ctx : TurnContext)
    (pushItem : LeanIn.Task.Item → BaseIO Unit) (st : AdapterState) (h3Id : Nat)
    (cause : QuicDriver.DriverError) : IO AdapterState := do
  match cause with
  | .idleTimeout =>
      closeConnectionWith ctx pushItem st .idleTimeout
  | .engine .connectionClosed =>
      let conn ← TurnContext.connection ctx
      let error := match conn.closeInfo with
        | some info =>
            if info.source == Quic.Connection.Engine.CloseSource.idleTimeout then
              .idleTimeout
            else
              Error.ofCloseCode info.errorCode (Error.closeDetail info)
        | none => .connectionClosed 0 "connection closed"
      closeConnectionWith ctx pushItem st error
  | .engine _ =>
      closeConnectionWith ctx pushItem st (Error.ofDriver cause)
  | .transport _ =>
      closeConnectionWith ctx pushItem st (.connectionLost (reprStr cause))
  | .endpoint _ =>
      closeConnectionWith ctx pushItem st (.connectionLost (reprStr cause))
  | .streamReset code =>
      let st ← applyEvent ctx pushItem st (.streamReset h3Id code)
      let st ← flushStreams ctx st
      drainPending 8 ctx pushItem st
  | .streamStopped code =>
      let st ← applyEvent ctx pushItem st (.stopSending h3Id code)
      let st ← flushStreams ctx st
      drainPending 8 ctx pushItem st
  | _ =>
      match getRequest? st h3Id with
      | some request =>
          if request.terminal then pure st
          else
            let st ← applyEvent ctx pushItem st (.streamReset h3Id 0)
            let st ← flushStreams ctx st
            drainPending 8 ctx pushItem st
      | none => pure st

partial def readStream (fuel : Nat) (ctx : TurnContext)
    (pushItem : LeanIn.Task.Item → BaseIO Unit) (st : AdapterState)
    (driverSid : Quic.StreamId) : IO AdapterState := do
  if fuel == 0 then
    TurnContext.requestTurn ctx
    pure st
  else
    let h3Id := driverSid.value
    let budget? :=
      match getRequest? st h3Id with
      | some request =>
          if request.terminal then none
          else if request.bufferedBytes ≥ st.config.limits.maxBufferedResponseBytes then none
          else some (st.config.limits.maxBufferedResponseBytes - request.bufferedBytes)
      | none => some 65536
    match budget? with
    | none => pure st
    | some budget =>
        let maxBytes := min budget 65536
        if maxBytes == 0 then pure st
        else
          match ← TurnContext.takeData ctx driverSid maxBytes with
          | .empty => pure st
          | .data bytes fin =>
              let st ← applyEvent ctx pushItem st (.streamData h3Id bytes fin)
              let st ← flushStreams ctx st
              let st ← drainPending 8 ctx pushItem st
              if fin || (bytes.isEmpty && !fin) then pure st
              else readStream (fuel - 1) ctx pushItem st driverSid
          | .fin =>
              let st ← applyEvent ctx pushItem st (.streamFin h3Id)
              let st ← flushStreams ctx st
              drainPending 8 ctx pushItem st
          | .reset code =>
              let st ← applyEvent ctx pushItem st (.streamReset h3Id code)
              let st ← flushStreams ctx st
              drainPending 8 ctx pushItem st
          | .stopped code =>
              let st ← applyEvent ctx pushItem st (.stopSending h3Id code)
              let st ← flushStreams ctx st
              drainPending 8 ctx pushItem st
          | .closed cause =>
              handleTakeDataClosed ctx pushItem st h3Id cause

partial def ingestInbound (ctx : TurnContext)
    (pushItem : LeanIn.Task.Item → BaseIO Unit) (batch : TurnBatch)
    (st : AdapterState) : IO AdapterState := do
  if st.closed || !st.started then pure st
  else
    let mut current := st
    for event in batch.events do
      match event with
      | .streamOpened sid _kind =>
          current ← applyEvent ctx pushItem current (.streamOpened sid.value)
          current ← flushStreams ctx current
      | .streamReset sid code =>
          current ← applyEvent ctx pushItem current (.streamReset sid.value code)
          current ← flushStreams ctx current
      | .streamStopped sid code =>
          current ← applyEvent ctx pushItem current (.stopSending sid.value code)
          current ← flushStreams ctx current
      | _ => pure ()
    let mut sids : List Quic.StreamId := batch.readable
    let known ← TurnContext.streamIds ctx
    for driverSid in known do
      if !sids.contains driverSid then
        match ← TurnContext.streamSnapshot? ctx driverSid with
        | some snapshot =>
            if snapshot.recvAvailable > 0
                || (snapshot.finReceived && !snapshot.finDelivered) then
              sids := sids ++ [driverSid]
        | none => pure ()
    for driverSid in sids do
      if !current.closed then
        current ← readStream 32 ctx pushItem current driverSid
    pure current

partial def fireDeadlines (ctx : TurnContext)
    (pushItem : LeanIn.Task.Item → BaseIO Unit) (now : Quic.Time)
    (st : AdapterState) : IO AdapterState := do
  if !st.started || st.closed then pure st
  else
    let due := st.requests.toList.filterMap fun request =>
      if request.terminal then none
      else
        match request.deadline with
        | some deadline =>
            if decide (deadline ≤ now) then some request.streamId else none
        | none => none
    let mut current := st
    for streamId in due do
      match getRequest? current streamId with
      | some request =>
          if !request.terminal then
            match Http.H3.Connection.step current.h3 (.deadline streamId) with
            | .error _ => pure ()
            | .ok (nextH3, actions) =>
                let step := { current with h3 := nextH3 }
                let step ← applyActions ctx pushItem step actions
                let step ← flushStreams ctx step
                current ← drainPending 8 ctx pushItem step
      | none => pure ()
    pure current

private def scheduleWakes (ctx : TurnContext) (st : AdapterState) : IO AdapterState := do
  let needsTurn := !st.commands.isEmpty || !st.pendingEvents.isEmpty
  if needsTurn then
    TurnContext.requestTurn ctx
  let earliest := st.requests.toList.foldl (fun acc request =>
    if request.terminal then acc
    else
      match request.deadline with
      | some deadline =>
          match acc with
          | some current => some (min current deadline)
          | none => some deadline
      | none => acc) none
  let armed ←
    match earliest with
    | none => pure none
    | some deadline =>
        match st.armedDeadline with
        | some existing =>
            if existing == deadline then pure (some existing)
            else
              TurnContext.requestTurnAt ctx deadline
              pure (some deadline)
        | none =>
            TurnContext.requestTurnAt ctx deadline
            pure (some deadline)
  pure { st with armedDeadline := armed }

private def writeObservation (obsMutex : Std.Mutex Observation) (st : AdapterState) : IO Unit := do
  let active := (st.requests.toList.filter (fun request => !request.terminal)).length
  let buffered := st.requests.toList.foldl (fun total request => total + request.bufferedBytes) 0
  let _ ← obsMutex.atomically do
    modify fun observation =>
      { observation with
        started := st.started,
        closed := st.closed,
        activeRequests := active,
        pendingCommands := st.commands.length,
        bufferedResponseBytes := buffered }
  pure ()

partial def runTurn (stateRef : IO.Ref AdapterState)
    (obsMutex : Std.Mutex Observation)
    (pushItem : LeanIn.Task.Item → BaseIO Unit)
    (ctx : TurnContext) (batch : TurnBatch) : IO (Except QuicDriver.DriverError Unit) := do
  let mut st ← stateRef.get
  let conn ← TurnContext.connection ctx
  if !st.closed && (conn.closed || conn.status == Quic.Connection.Engine.Status.closed) then
    let error :=
      if st.closing then Error.closed
      else
        match conn.closeInfo with
        | some info =>
            if info.source == Quic.Connection.Engine.CloseSource.idleTimeout then
              .idleTimeout
            else
              Error.ofCloseCode info.errorCode (Error.closeDetail info)
        | none => .connectionClosed 0 "connection closed"
    let failure := match st.connectionFailure with
      | some existing => existing
      | none => error
    st := { st with closed := true, connectionFailure := some failure }
  if st.closed && st.started && !st.connectionFailureFed then
    st := { st with connectionFailureFed := true }
    let failure := st.connectionFailure.getD .closed
    st ← applyEvent ctx pushItem st (.transportClosed .h3InternalError (Error.describe failure))
  st ← processCommands 64 ctx pushItem batch st
  st ← drainPending 16 ctx pushItem st
  st ← ingestInbound ctx pushItem batch st
  st ← fireDeadlines ctx pushItem batch.now st
  st ← flushStreams ctx st
  st ← drainPending 16 ctx pushItem st
  st ← scheduleWakes ctx st
  stateRef.set st
  writeObservation obsMutex st
  pure (.ok ())

/-! ## Session startup -/

private def guardOwner (session : Session) : LeanIn.Task.EAsync Error Unit := do
  match ← captureDriver QuicDriver.OwnerLane.ofCurrent? with
  | .ok (some lane) =>
      if QuicDriver.OwnerLane.same lane session.ownerLane then pure ()
      else throw .wrongLane
  | _ => throw .wrongLane

private def requestTurn (session : Session) : LeanIn.Task.EAsync Error Unit := do
  match ← captureDriver (QuicDriver.ConnectionHandle.requestTurn session.driver) with
  | .ok () => pure ()
  | .error .handleClosed => pure ()
  | .error error => throw (Error.ofDriver error)

private def requestTurnAt (session : Session) (deadline : Quic.Time) :
    LeanIn.Task.EAsync Error Unit := do
  match ← captureDriver (QuicDriver.ConnectionHandle.requestTurnAt session.driver deadline) with
  | .ok () => pure ()
  | .error .handleClosed => pure ()
  | .error error => throw (Error.ofDriver error)

/-- Start one client session on the calling owner lane: validate the configuration, open the
driver endpoint and connection with the live-hook adapter, wait for the handshake to establish
(mapping TLS/ALPN/certificate refusals), and start the HTTP/3 control and QPACK streams. -/
def startSession (config : ClientConfig) : LeanIn.Task.EAsync Error Session := do
  match ← liftIO (ClientConfig.validate config) with
  | .error error => throw error
  | .ok () => pure ()
  let pushItem ← capturePush
  let ownerLane ←
    match ← captureDriver QuicDriver.OwnerLane.ofCurrent? with
    | .ok (some lane) => pure lane
    | _ => throw .wrongLane
  let initialState : AdapterState :=
    { h3 := Http.H3.Connection.State.new (ClientConfig.h3Config config)
      config := config }
  let stateRef ← liftIO (IO.mkRef initialState)
  let obsMutex ← liftIO (Std.Mutex.new ({} : Observation))
  let hook : QuicDriver.LiveTurnHook :=
    fun ctx batch => runTurn stateRef obsMutex pushItem ctx batch
  let options : QuicDriver.SessionOptions :=
    { liveHook := some hook, turnConfig := config.limits.turnConfig }
  let handle ←
    match ← captureDriver (QuicDriver.Client.startWithOptions
        (ClientConfig.toDriverConfig config) options) with
    | .ok handle => pure handle
    | .error error => throw (Error.ofDriver error)
  match ← captureDriver (QuicDriver.ConnectionHandle.waitEstablished handle) with
  | .ok () => pure ()
  | .error error =>
      let observation ← liftIO (QuicDriver.ConnectionHandle.observation handle)
      let _ ← captureDriver (QuicDriver.ConnectionHandle.shutdown handle)
      throw (Error.ofDriverWithClose error observation.closeInfo)
  let session : Session :=
    { ownerLane := ownerLane
      driver := handle
      stateRef := stateRef
      obsMutex := obsMutex
      pushItem := pushItem
      config := config }
  let reply ← liftIO (LeanIn.Task.Join.new : IO (Reply Unit))
  liftIO (stateRef.modify fun st =>
    { st with commands := st.commands ++ [.ensureStarted reply] })
  requestTurn session
  try
    awaitReply reply
    pure session
  catch error =>
    let _ ← captureDriver (QuicDriver.ConnectionHandle.shutdown handle)
    throw error

/-! ## Public operation implementations -/

/-- Open one request and return its allocated client bidirectional stream identifier, which the
public `RequestHandle` carries as its identity. -/
def openRequest (session : Session) (request : Request) (options : RequestOptions) :
    LeanIn.Task.EAsync Error Nat := do
  guardOwner session
  let h3Request ← match request.toH3 with
    | .ok h3 => pure h3
    | .error error => throw error
  let closed ← liftIO do
    let st ← session.stateRef.get
    pure (st.closed || st.closing)
  if closed then throw .closed
  let reply ← liftIO (LeanIn.Task.Join.new : IO (Reply Nat))
  liftIO (session.stateRef.modify fun st =>
    { st with commands := st.commands ++ [.openRequest h3Request options.deadline reply] })
  requestTurn session
  awaitReply reply

/-- Send an incremental request body chunk, optionally ending the request stream. -/
def sendBody (session : Session) (streamId : Nat) (bytes : ByteArray) (fin : Bool) :
    LeanIn.Task.EAsync Error Unit := do
  guardOwner session
  let reply ← liftIO (LeanIn.Task.Join.new : IO (Reply Unit))
  liftIO (session.stateRef.modify fun st =>
    { st with commands := st.commands ++ [.sendBody streamId bytes fin reply] })
  requestTurn session
  awaitReply reply

/-- Cancel one request handle. Cancelling an already terminal request is a benign no-op. -/
def cancelRequest (session : Session) (streamId : Nat) :
    LeanIn.Task.EAsync Error Unit := do
  guardOwner session
  let reply ← liftIO (LeanIn.Task.Join.new : IO (Reply Unit))
  liftIO (session.stateRef.modify fun st =>
    { st with commands := st.commands ++ [.cancel streamId reply] })
  requestTurn session
  awaitReply reply

/-- Replace or clear one request's explicit deadline. -/
def setDeadline (session : Session) (streamId : Nat) (deadline : Option Quic.Time) :
    LeanIn.Task.EAsync Error Unit := do
  guardOwner session
  let reply ← liftIO (LeanIn.Task.Join.new : IO (Reply Unit))
  liftIO (session.stateRef.modify fun st =>
    { st with commands := st.commands ++ [.setDeadline streamId deadline reply] })
  requestTurn session
  awaitReply reply

private inductive NextStep where
  | event (event : ResponseEvent)
  | finished
  | failed (error : Error)
  | wait (waiter : WaiterJoin)

private def publishObservation (session : Session) : LeanIn.Task.EAsync Error Unit := do
  let st ← liftIO session.stateRef.get
  liftIO (writeObservation session.obsMutex st)

private def requestTurnBestEffort (session : Session) : LeanIn.Task.EAsync Error Unit := do
  match ← captureDriver (QuicDriver.ConnectionHandle.requestTurn session.driver) with
  | .ok () => pure ()
  | .error _ => pure ()

/-- Return the next queued response event, wait for one if the request is still active, raise
the request's typed terminal failure, or return `none` after normal completion. -/
def nextEvent (session : Session) (streamId : Nat) :
    LeanIn.Task.EAsync Error (Option ResponseEvent) := do
  guardOwner session
  let step ← liftIO do
    let st ← session.stateRef.get
    match getRequest? st streamId with
    | none => pure (NextStep.failed .closed)
    | some request =>
        if request.events.size > 0 then
          let event := request.events[0]!
          let remaining := request.events.extract 1 request.events.size
          let request :=
            { request with
              events := remaining
              bufferedBytes := satSub request.bufferedBytes event.bufferedSize }
          session.stateRef.set (setRequest st streamId request)
          pure (NextStep.event event)
        else
          match request.failure with
          | some failure => pure (NextStep.failed failure)
          | none =>
              if request.completed then
                pure NextStep.finished
              else
                let waiter ← (LeanIn.Task.Join.new : IO WaiterJoin)
                let request := { request with waiters := request.waiters ++ [waiter] }
                session.stateRef.set (setRequest st streamId request)
                pure (NextStep.wait waiter)
  match step with
  | .failed error => throw error
  | .finished => pure none
  | .event event =>
      publishObservation session
      requestTurnBestEffort session
      pure (some event)
  | .wait waiter =>
      publishObservation session
      requestTurnBestEffort session
      let value ← awaitReply waiter
      publishObservation session
      pure value

/-- Request graceful close of the connection (`H3_NO_ERROR`), idempotent. -/
def closeClient (session : Session) : LeanIn.Task.EAsync Error Unit := do
  guardOwner session
  let already ← liftIO do
    let st ← session.stateRef.get
    pure (st.closing || st.closed)
  if already then pure ()
  else
    let reply ← liftIO (LeanIn.Task.Join.new : IO (Reply Unit))
    liftIO (session.stateRef.modify fun st =>
      { st with commands := st.commands ++ [.close reply] })
    requestTurn session
    awaitReply reply

/-- Close gracefully if not already closing and wait until the driver's connection reaches the
closed state. -/
def drainClient (session : Session) : LeanIn.Task.EAsync Error Unit := do
  guardOwner session
  closeClient session
  match ← captureDriver (QuicDriver.ConnectionHandle.waitClosed session.driver) with
  | .ok () => pure ()
  | .error error => throw (Error.ofDriver error)

private def abortLocal (session : Session) : IO Unit := do
  let st ← session.stateRef.get
  let failure := st.connectionFailure.getD .closed
  let commands := st.commands
  let mut st : AdapterState :=
    { st with
      closed := true
      closing := true
      commands := []
      connectionFailure := some failure }
  for command in commands do
    match command with
    | .ensureStarted reply => resolveReply session.pushItem reply (.error failure)
    | .openRequest _ _ reply => resolveReply session.pushItem reply (.error failure)
    | .sendBody _ _ _ reply => resolveReply session.pushItem reply (.error failure)
    | .cancel _ reply => resolveReply session.pushItem reply (.error failure)
    | .setDeadline _ _ reply => resolveReply session.pushItem reply (.error failure)
    | .close reply => resolveReply session.pushItem reply (.ok ())
  for streamId in st.requests.toList.map (fun request => request.streamId) do
    match getRequest? st streamId with
    | some request =>
        let waiters := request.waiters
        let outcome : Except Error (Option ResponseEvent) :=
          match request.failure with
          | some existing => .error existing
          | none => if request.terminal then .ok none else .error failure
        let request :=
          { request with
            terminal := true
            failure := match request.failure with
              | some existing => some existing
              | none => if request.terminal then request.failure else some failure
            events := #[]
            bufferedBytes := 0
            waiters := [] }
        for waiter in waiters do
          LeanIn.Task.Join.resolveFirst waiter session.pushItem outcome
        st := setRequest st streamId request
    | none => pure ()
  session.stateRef.set st
  writeObservation session.obsMutex st
  pure ()

/-- Stop the driver loop, close its endpoint, and fail any local parked waiters, idempotently. -/
def shutdownClient (session : Session) : LeanIn.Task.EAsync Error Unit := do
  guardOwner session
  let result ← captureDriver (QuicDriver.ConnectionHandle.shutdown session.driver)
  liftIO (abortLocal session)
  match result with
  | .ok () => pure ()
  | .error .handleClosed => pure ()
  | .error error => throw (Error.ofDriver error)

/-- Snapshot observation safe from any lane. -/
def observation (session : Session) : IO Observation := do
  let adapterObservation ← session.obsMutex.atomically do pure (← get)
  let driverObservation ← QuicDriver.ConnectionHandle.observation session.driver
  pure { adapterObservation with driver := driverObservation }

end Internal

end TransportQuic

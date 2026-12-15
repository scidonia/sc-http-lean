/-
  The HTTP/2 serving route over LeanIn's pinned group-carrier entrypoint.

  One accepted `PinnedConn` owns the protocol on its owner lane. A reader child spawned on that lane
  parks on the connection's receive and forwards octets into the connection's event channel; the
  owner lane reads frames from those octets in wire order, feeds each frame to the pure server core
  in `Http.H2.Server`, and performs the core's write actions itself so only the owner writes. The
  event channel is also the wake path for work completed off the owner lane, so a response whose
  handler completes while the client sends nothing further is framed and written without waiting
  for another client frame.

  Each request stream gets one bounded mailbox channel with one receiving computation: the stream's
  worker task, spawned on the shared executor. The owner offers the stream's typed work item and
  every body piece or trailers block with the channel's non-blocking `trySend`; when a mailbox is
  full the message stays in the owner's per-stream pending queue and that stream's receive credit
  stays withheld by the pure core, because no `bodyConsumed` event is reported for octets the
  handler has not received. Body pieces carry the stream offset the pure core assigned; the body
  cursor asserts each piece continues at the expected offset, so order is established by the offset
  relation rather than by channel delivery order. The typed work item implements
  `Dispatch.MailboxJob` here without touching `Dispatch.lean`, so the dispatch seam does not depend
  on how a handler is authored.

  Handler response sources run on `servePinned`'s blocking pool (`BlockingPool`/`spawnBlockingE`)
  through the pool the route's pinned entrypoint creates. A peer reset or a connection-level failure
  closes the stream's mailbox after setting its reset flag; the stream's single receiver drains
  every buffered message without starting work for a reset stream, and a handler's body cursor
  reports the reset instead of delivering queued body pieces. `failAll` closes every active stream
  and writes nothing further.
-/
import HttpServerLeanin.Dispatch
import HttpServerLeanin.Server
import Http.H2
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Blocking
import LeanIn.Runtime.Net
import LeanIn.Task.Error
import LeanIn.Task.Sync

namespace HttpServerLeanin

open Http
open HttpServerLeanin.Dispatch

/-! ## The public HTTP/2 handler surface -/

/-- One observation from an HTTP/2 request body cursor. Each body piece carries the cumulative
stream offset the server core assigned it, so a consumer can assert contiguous delivery without
relying on channel delivery order. -/
inductive H2BodyRead where
  /-- Body bytes at `offset`, and whether the frame that carried them ended the request. -/
  | piece (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  /-- The request's trailing headers, which ended the request side. -/
  | trailers (trailers : Array Http.Header)
  /-- The request body ended with no further bytes. -/
  | end
  /-- The request body could not be completed; the detail says why. -/
  | error (detail : String)
  deriving BEq

/-- A live cursor over one HTTP/2 request body. Each pull is a runtime computation over the
stream's mailbox: the handler's body reader is the mailbox's single receiving computation. -/
structure H2BodyReader where
  /-- The next observation from the body. -/
  next : LeanIn.Task.EAsync IO.Error H2BodyRead

/-- A request as `serveH2` delivers it to an `H2Handler`: its stream identity, its parsed head,
and a live cursor over the body octets in the cumulative offset order the pure core defined. -/
structure H2Request where
  /-- The client stream identifier this request occupies. -/
  streamId : UInt32
  /-- The parsed request head: method, scheme, authority, path and regular fields. -/
  head : Http.H2.Server.RequestHead
  /-- A live cursor over the request body. -/
  body : H2BodyReader

/-- An HTTP/2 handler: the caller's own handler context, the request, and the response
computation. The handler runs off the connection's owner lane; its body pulls are the stream
mailbox's receives and its response body source's IO work runs on the route's blocking pool. -/
abbrev H2Handler (Context : Type) :=
  Context → H2Request → LeanIn.Task.EAsync IO.Error Http.Server.Response

/-- The HTTP/2 route's options. `serverSettings` is what the server advertises in its initial
SETTINGS frame and applies to inbound frames. -/
structure H2Options where
  /-- The server's advertised HTTP/2 settings. -/
  serverSettings : Http.H2.ServerSettings := {}

/-- The typed work item one HTTP/2 stream's handler dispatch carries through its mailbox. The
dispatch core runs it through `Dispatch.MailboxJob` without knowing how the handler was written. -/
structure H2WorkItem where
  /-- The client stream identifier this work belongs to. -/
  streamId : UInt32
  /-- The parsed request head this stream's handler receives. -/
  head : Http.H2.Server.RequestHead
  /-- The stream's handler computation over its body cursor. -/
  run : LeanIn.Task.Async Unit

/-- The dispatch seam's class instance for the HTTP/2 stream work item: running the item executes
its typed handler computation. Declared in this module so `Dispatch.lean` stays unchanged. -/
instance : Dispatch.MailboxJob H2WorkItem where
  run item := item.run

namespace H2Internal

/-! ## Internal message and runtime types -/

/-- One observation the connection's event channel carries to the owner lane: raw connection
octets from the reader child, a closure from the reader, a request-body consumption report, a
handler's response head or body piece, or a response failure. -/
private inductive ServerEvent where
  | bytes (chunk : ByteArray)
  | eof (detail : Option String)
  | bodyConsumed (streamId : UInt32) (octets : Nat)
  | responseHead (streamId : UInt32) (status : Http.Status)
      (headers : Array Http.Header) (endStream : Bool)
  | responseChunk (streamId : UInt32) (piece : ByteArray) (last : Bool)
  | responseFailed (streamId : UInt32) (detail : String) (started : Bool)

/-- One message of a per-stream mailbox: the stream's work item, one body piece with its offset,
or its trailing headers. -/
private inductive StreamMessage where
  | work (item : H2WorkItem)
  | body (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  | trailers (trailers : Array Http.Header)

/-- A stream's single computation's cursor over its request body. It is the mailbox's one
receiving computation: every pull receives from the stream mailbox, asserts the cumulative offset
relation, reports consumed octets to the connection owner, and obeys a reset. -/
private structure BodyCursor where
  streamId : UInt32
  mailbox : LeanIn.Task.Sync.Channel StreamMessage
  events : LeanIn.Task.Sync.Channel ServerEvent
  reset : IO.Ref Bool
  initialEndStream : Bool
  expectedOffset : IO.Ref Nat
  finished : IO.Ref Bool
  failure : IO.Ref (Option String)

/-- The owner's per-stream runtime: the bounded mailbox, the reset flag shared with the stream's
receiver and body cursor, and the owner's pending messages for a mailbox that had no room. -/
private structure StreamRuntime where
  streamId : UInt32
  mailbox : LeanIn.Task.Sync.Channel StreamMessage
  reset : IO.Ref Bool
  pending : IO.Ref (List StreamMessage)
  /-- Whether this stream's work item has left the pending queue for its mailbox. Deliveries
  for a stream whose work item is still pending append behind it, so the mailbox always sees the
  work item first and a reset in the same frame batch can retire the stream before it is offered. -/
  started : IO.Ref Bool

private def streamMailboxCapacity : Nat := 8

private def eventChannelCapacity : Nat := 256

private def resetDetail : String := "the HTTP/2 stream was reset by the peer"

/-! ## The pinned owner-lane helpers -/

/-- A `partial` definition needs an inhabitant for its nonterminating fallback, and the pinned
effect is opaque to `Nonempty` synthesis. A failed pinned computation inhabits every pinned type;
the fallback is reached only when the recursion it guards does not terminate. -/
private instance : Inhabited (LeanIn.Runtime.Pinned α) :=
  ⟨LeanIn.Runtime.Pinned.fail default⟩

/-- Run one `IO` action on the connection's owner lane and resume the pinned step there. -/
private def ownerIO {α : Type} (pc : LeanIn.Runtime.PinnedConn) (action : IO α) :
    LeanIn.Runtime.Pinned α := do
  let result ← LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
    let outcome : Except IO.Error α ←
      try pure (.ok (← action)) catch error => pure (.error error)
    resume (match outcome with
      | .ok value => .value value
      | .error error => .error error)
  match result with
  | .value value => pure value
  | .error error => throw error
  | .abort error => throw error

/-- Receive one event on the owner lane. The event channel's completion crosses from the shared
route to the pinned owner through `Pinned.awaitShared`. -/
private def recvEvent (events : LeanIn.Task.Sync.Channel ServerEvent) :
    LeanIn.Runtime.Pinned (Option ServerEvent) := do
  let result ← LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv events)))
  match result with
  | .value event => pure (some event)
  | .closed => pure none
  | .empty => pure none

/-- Send one event from a pinned computation through the shared route. -/
private def sendEventPinned (events : LeanIn.Task.Sync.Channel ServerEvent)
    (event : ServerEvent) : LeanIn.Runtime.Pinned LeanIn.Task.Sync.SendResult := do
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.send events event)))

/-- The connection's reader: one pinned child on the owner lane that parks on the connection's
receive and forwards each chunk to the event channel. It stops when the connection ends or the
event channel closes. -/
private partial def readerLoop (pc : LeanIn.Runtime.PinnedConn)
    (events : LeanIn.Task.Sync.Channel ServerEvent) : LeanIn.Runtime.Pinned Unit := do
  let read : Except IO.Error (Option ByteArray) ←
    try
      pure (.ok (← LeanIn.Runtime.PinnedConn.recv pc (65536 : UInt64)))
    catch error =>
      pure (.error error)
  match read with
  | .error error => do
      let _ ← sendEventPinned events (.eof (some (toString error)))
      pure ()
  | .ok none => do
      let _ ← sendEventPinned events (.eof none)
      pure ()
  | .ok (some bytes) => do
      match ← sendEventPinned events (.bytes bytes) with
      | .sent => readerLoop pc events
      | .closed => pure ()
      | .full => pure ()

/-! ## The body cursor -/

private def eio {α : Type} (action : IO α) :
    LeanIn.Task.EAsync IO.Error α := monadLift action

/-- Drain every buffered message from a mailbox whose stream has ended. This is the only receiver
of a per-stream mailbox, so consuming the queued messages here leaves none unconsumed. -/
private partial def drainMailbox (mailbox : LeanIn.Task.Sync.Channel StreamMessage) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv mailbox) with
  | .value _ => drainMailbox mailbox
  | .closed => pure ()
  | .empty => pure ()

/-- One pull from the request body cursor: the stream mailbox's single receiving computation. -/
private partial def BodyCursor.next (cursor : BodyCursor) :
    LeanIn.Task.EAsync IO.Error H2BodyRead := do
  match ← eio cursor.failure.get with
  | some detail => pure (.error detail)
  | none =>
    if ← eio cursor.finished.get then
      pure .end
    else if cursor.initialEndStream then do
      eio (cursor.finished.set true)
      pure .end
    else if ← eio cursor.reset.get then do
      drainMailbox cursor.mailbox
      eio (cursor.finished.set true)
      eio (cursor.failure.set (some resetDetail))
      pure (.error resetDetail)
    else do
      match ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv cursor.mailbox) with
      | .value (.body offset bytes endStream) =>
          if ← eio cursor.reset.get then do
            drainMailbox cursor.mailbox
            eio (cursor.finished.set true)
            eio (cursor.failure.set (some resetDetail))
            pure (.error resetDetail)
          else do
            let expected ← eio cursor.expectedOffset.get
            if offset != expected then do
              let detail :=
                s!"the request body chunk at offset {offset} does not continue the previous chunk at {expected}"
              eio (cursor.failure.set (some detail))
              pure (.error detail)
            else do
              eio (cursor.expectedOffset.set (expected + bytes.size))
              if endStream then
                eio (cursor.finished.set true)
              let delivered ← LeanIn.Task.EAsync.ofAsync
                (LeanIn.Task.Sync.Channel.send cursor.events
                  (.bodyConsumed cursor.streamId bytes.size))
              match delivered with
              | .closed => pure (.error "the HTTP/2 connection ended")
              | _ => pure (.piece offset bytes endStream)
      | .value (.trailers trailers) =>
          if ← eio cursor.reset.get then do
            drainMailbox cursor.mailbox
            eio (cursor.finished.set true)
            eio (cursor.failure.set (some resetDetail))
            pure (.error resetDetail)
          else do
            eio (cursor.finished.set true)
            pure (.trailers trailers)
      | .value (.work _) =>
          let detail := "the request body cursor received a stream work item"
          eio (cursor.failure.set (some detail))
          pure (.error detail)
      | .closed =>
          let wasReset ← eio cursor.reset.get
          eio (cursor.finished.set true)
          if wasReset then do
            eio (cursor.failure.set (some resetDetail))
            pure (.error resetDetail)
          else do
            let detail := "the request body ended before the request side closed"
            eio (cursor.failure.set (some detail))
            pure (.error detail)
      | .empty =>
          let detail := "the request body mailbox was empty while the stream is open"
          eio (cursor.failure.set (some detail))
          pure (.error detail)

/-! ## Response delivery from a stream worker -/

/-- Send one response event if the stream has not been reset. Returns whether the event channel
accepted it. -/
private def sendResponseEvent (_streamId : UInt32) (events : LeanIn.Task.Sync.Channel ServerEvent)
    (reset : IO.Ref Bool) (event : ServerEvent) : LeanIn.Task.Async Bool := do
  if ← LeanIn.Task.Async.ofIO reset.get then
    pure false
  else
    let delivered ← LeanIn.Task.Sync.Channel.send events event
    pure (delivered == .sent)

/-- Pull a response body source on the route's blocking pool and send its pieces to the owner
lane with one-piece lookahead so the final chunk carries the last flag. The held piece is `none`
before the first pull. A reset stops the pull before another piece is requested. -/
private partial def pumpBody (streamId : UInt32)
    (events : LeanIn.Task.Sync.Channel ServerEvent) (reset : IO.Ref Bool)
    (pool : LeanIn.Runtime.BlockingPool) (hooks : LeanIn.Runtime.Hooks)
    (reader : Http.BodyReader) (held : Option ByteArray) : LeanIn.Task.Async Unit := do
  if ← LeanIn.Task.Async.ofIO reset.get then
    pure ()
  else do
    let pulled ← LeanIn.Runtime.spawnBlockingE pool hooks reader.next
    if ← LeanIn.Task.Async.ofIO reset.get then
      pure ()
    else
      match pulled with
      | .error error => do
          let _ ← sendResponseEvent streamId events reset
            (.responseFailed streamId (toString error) true)
          pure ()
      | .ok (.error detail) => do
          let _ ← sendResponseEvent streamId events reset
            (.responseFailed streamId detail true)
          pure ()
      | .ok .end =>
          match held with
          | some piece => do
              let _ ← sendResponseEvent streamId events reset
                (.responseChunk streamId piece true)
              pure ()
          | none => do
              let _ ← sendResponseEvent streamId events reset
                (.responseChunk streamId ByteArray.empty true)
              pure ()
      | .ok (.piece piece) =>
          match held with
          | none => pumpBody streamId events reset pool hooks reader (some piece)
          | some previous => do
              let sent ← sendResponseEvent streamId events reset
                (.responseChunk streamId previous false)
              match sent with
              | true => pumpBody streamId events reset pool hooks reader (some piece)
              | false => pure ()

/-- Send a handler's response to the owner lane: the response head, then the body source's
pieces pulled on the route's blocking pool. A request method HEAD or a bodyless status sends the
head with `END_STREAM` and never opens the source. -/
private def deliverResponse (streamId : UInt32) (method : Http.Method)
    (response : Http.Server.Response) (events : LeanIn.Task.Sync.Channel ServerEvent)
    (reset : IO.Ref Bool) (pool : LeanIn.Runtime.BlockingPool)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.Async Unit := do
  if ← LeanIn.Task.Async.ofIO reset.get then
    pure ()
  else if response.status.code < 100 || response.status.code > 999 then do
    let _ ← sendResponseEvent streamId events reset
      (.responseFailed streamId
        s!"the response status {response.status.code} is outside 100 through 999"
        false)
    pure ()
  else if response.status.isInformational then do
    let _ ← sendResponseEvent streamId events reset
      (.responseFailed streamId
        s!"the response status {response.status.code} is informational; this route writes one final response"
        false)
    pure ()
  else do
    let headOnly :=
      method == .head || response.status.isNoBody || response.status.code == 205
    match response.body with
    | none => do
        let _ ← sendResponseEvent streamId events reset
          (.responseHead streamId response.status response.headers true)
        pure ()
    | some source =>
        if headOnly then do
          let _ ← sendResponseEvent streamId events reset
            (.responseHead streamId response.status response.headers true)
          pure ()
        else do
          let sent ← sendResponseEvent streamId events reset
            (.responseHead streamId response.status response.headers false)
          if sent then do
            let opened ← LeanIn.Runtime.spawnBlockingE pool hooks source.openReader
            if ← LeanIn.Task.Async.ofIO reset.get then
              pure ()
            else
              match opened with
              | .error error => do
                  let _ ← sendResponseEvent streamId events reset
                    (.responseFailed streamId (toString error) true)
                  pure ()
              | .ok reader =>
                  pumpBody streamId events reset pool hooks reader none
          else pure ()

/-- Run one stream's handler work item: call the handler with its request head and body cursor,
then deliver its response to the owner lane. A handler failure before any response byte is
reported as a response failure for the owner to answer; a reset suppresses the response. -/
private def runHandlerWork {Context : Type} (streamId : UInt32)
    (head : Http.H2.Server.RequestHead) (context : Context)
    (handler : H2Handler Context) (body : H2BodyReader)
    (events : LeanIn.Task.Sync.Channel ServerEvent) (reset : IO.Ref Bool)
    (pool : LeanIn.Runtime.BlockingPool) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.Async Unit := do
  if ← LeanIn.Task.Async.ofIO reset.get then
    pure ()
  else do
    let request : H2Request := { streamId := streamId, head := head, body := body }
    let outcome : Except IO.Error Http.Server.Response ← handler context request
    if ← LeanIn.Task.Async.ofIO reset.get then
      pure ()
    else
      match outcome with
      | .error error => do
          let _ ← sendResponseEvent streamId events reset
            (.responseFailed streamId (toString error) false)
          pure ()
      | .ok response =>
          deliverResponse streamId head.method response events reset pool hooks

/-- Consume every buffered message of a mailbox that is already closed. -/
private partial def drainClosedMailbox (mailbox : LeanIn.Task.Sync.Channel StreamMessage) :
    LeanIn.Task.Async Unit := do
  match ← LeanIn.Task.Sync.Channel.recv mailbox with
  | .value _ => drainClosedMailbox mailbox
  | .closed => pure ()
  | .empty => pure ()

/-- Drain the messages of a stream whose handler work has finished: request body pieces still
arriving after an early response are consumed and reported so receive credit returns, until the
stream's mailbox closes or its reset flag stops the loop. -/
private partial def drainAfterWork (streamId : UInt32)
    (mailbox : LeanIn.Task.Sync.Channel StreamMessage)
    (reset : IO.Ref Bool) (events : LeanIn.Task.Sync.Channel ServerEvent) :
    LeanIn.Task.Async Unit := do
  if ← LeanIn.Task.Async.ofIO reset.get then
    drainClosedMailbox mailbox
  else
    match ← LeanIn.Task.Sync.Channel.recv mailbox with
    | .value message =>
        match message with
        | .body _ bytes _ =>
            if bytes.size > 0 then do
              let _ ← LeanIn.Task.Sync.Channel.send events
                (.bodyConsumed streamId bytes.size)
              pure ()
            else pure ()
            drainAfterWork streamId mailbox reset events
        | _ => drainAfterWork streamId mailbox reset events
    | .closed => pure ()
    | .empty => pure ()

/-- One stream's single receiving computation: receive the mailbox's work item, run it through
the dispatch seam's `MailboxJob` class, then keep consuming later request messages until the
stream closes. A work item queued behind a reset is not started; the mailbox is drained instead. -/
private partial def streamWorker (streamId : UInt32)
    (mailbox : LeanIn.Task.Sync.Channel StreamMessage)
    (reset : IO.Ref Bool) (events : LeanIn.Task.Sync.Channel ServerEvent) :
    LeanIn.Task.Async Unit := do
  match ← LeanIn.Task.Sync.Channel.recv mailbox with
  | .value (.work item) =>
      if ← LeanIn.Task.Async.ofIO reset.get then
        drainClosedMailbox mailbox
      else do
        let _ ← Dispatch.MailboxJob.run item
        drainAfterWork streamId mailbox reset events
  | .value _ =>
      if ← LeanIn.Task.Async.ofIO reset.get then
        drainClosedMailbox mailbox
      else
        streamWorker streamId mailbox reset events
  | .closed => pure ()
  | .empty => pure ()

/-! ## Owner-side stream bookkeeping -/

private def findRuntime (streamsRef : IO.Ref (Array StreamRuntime)) (streamId : UInt32) :
    IO (Option StreamRuntime) := do
  let streams ← streamsRef.get
  pure (streams.findSome? fun runtime =>
    if runtime.streamId == streamId then some runtime else none)

/-- Create one request stream's mailbox, body cursor and work item, offer the work item through
the mailbox with `trySend` only, and spawn the single worker that receives from it. -/
private def openStreamIO {Context : Type} {cap : Nat}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (hooks : LeanIn.Runtime.Hooks) (context : Context) (handler : H2Handler Context)
    (events : LeanIn.Task.Sync.Channel ServerEvent)
    (streamsRef : IO.Ref (Array StreamRuntime))
    (streamId : UInt32) (head : Http.H2.Server.RequestHead) (endStream : Bool) : IO Unit := do
  match ← findRuntime streamsRef streamId with
  | some _ =>
      throw (IO.userError
        s!"HttpServerLeanin.serveH2: stream {streamId} already has a dispatcher")
  | none => pure ()
  let mailbox ← LeanIn.Task.Sync.Channel.new StreamMessage streamMailboxCapacity
  let reset ← IO.mkRef false
  let expectedOffset ← IO.mkRef (0 : Nat)
  let finished ← IO.mkRef false
  let failure ← IO.mkRef (none : Option String)
  let cursor : BodyCursor :=
    { streamId := streamId, mailbox := mailbox, events := events, reset := reset
      initialEndStream := endStream, expectedOffset := expectedOffset, finished := finished
      failure := failure }
  let body : H2BodyReader := { next := cursor.next }
  let work := runHandlerWork streamId head context handler body events reset pool hooks
  let item : H2WorkItem := { streamId := streamId, head := head, run := work }
  -- The work item starts in the owner's pending queue and is offered once the current batch of
  -- complete frames has been processed: a reset arriving in the same batch retires the stream
  -- before its mailbox ever holds the work item, so its receiver sees only the close and never
  -- starts the handler for a reset request.
  let pending ← IO.mkRef ([StreamMessage.work item] : List StreamMessage)
  let started ← IO.mkRef false
  let runtime : StreamRuntime :=
    { streamId := streamId, mailbox := mailbox, reset := reset, pending := pending
      started := started }
  streamsRef.modify fun streams => streams.push runtime
  let worker := streamWorker streamId mailbox reset events
  let _ ← LeanIn.Runtime.spawnShared executor worker
  pure ()

/-- Offer one stream message with the channel's non-blocking `trySend`. A full mailbox keeps the
message in the stream's owner-side pending queue in order; a closed mailbox drops it with the
stream. The owner never parks on a mailbox. -/
private def deliverMessageIO {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (streamsRef : IO.Ref (Array StreamRuntime)) (streamId : UInt32)
    (message : StreamMessage) : IO Unit := do
  match ← findRuntime streamsRef streamId with
  | none => pure ()
  | some runtime =>
      if !(← runtime.started.get) then
        runtime.pending.modify fun pending => pending ++ [message]
      else
        let push := LeanIn.Runtime.sharedPush executor
        match ← LeanIn.Task.Sync.Channel.trySend runtime.mailbox message push with
        | .sent => pure ()
        | .full => runtime.pending.modify fun pending => pending ++ [message]
        | .closed => pure ()

/-- Retry each stream's pending messages against its mailbox with `trySend`, preserving their
order, stopping at the first message the mailbox still cannot take. -/
private def retryPendingIO {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (streamsRef : IO.Ref (Array StreamRuntime)) : IO Unit := do
  let push := LeanIn.Runtime.sharedPush executor
  let streams ← streamsRef.get
  for runtime in streams do
    let mut more := true
    while more do
      let pending ← runtime.pending.get
      match pending with
      | [] => more := false
      | message :: rest =>
          match ← LeanIn.Task.Sync.Channel.trySend runtime.mailbox message push with
          | .sent =>
              (match message with
              | .work _ => runtime.started.set true
              | _ => pure ())
              runtime.pending.set rest
          | .full => more := false
          | .closed =>
              runtime.pending.set []
              more := false

/-- Close one stream's mailbox. A reset sets the stream's reset flag before closing so its single
receiver stops without starting queued work and drains every buffered message with the stream. -/
private def closeStreamIO (streamsRef : IO.Ref (Array StreamRuntime)) (streamId : UInt32)
    (isReset : Bool) : IO Unit := do
  let streams ← streamsRef.get
  match streams.findSome? fun runtime =>
      if runtime.streamId == streamId then some runtime else none with
  | none => pure ()
  | some runtime =>
      if isReset then
        runtime.reset.set true
      runtime.pending.set []
      streamsRef.modify fun streams =>
        streams.filter fun runtime => runtime.streamId != streamId
      LeanIn.Task.Sync.Channel.close runtime.mailbox

/-- Write one core action's frames or deliveries. Returns the failure that ends the connection,
or `none` when the action completed. -/
private partial def performAction {Context : Type} {cap : Nat}
    (pc : LeanIn.Runtime.PinnedConn) (executor : LeanIn.Runtime.Executor cap)
    (pool : LeanIn.Runtime.BlockingPool) (hooks : LeanIn.Runtime.Hooks)
    (context : Context) (handler : H2Handler Context)
    (events : LeanIn.Task.Sync.Channel ServerEvent)
    (streamsRef : IO.Ref (Array StreamRuntime)) (state : Http.H2.Server.State)
    (action : Http.H2.Server.Action) :
    LeanIn.Runtime.Pinned (Option Http.H2.Server.ServerError) := do
  match action with
  | .writeFrame frame =>
      let maxFrame := Http.H2.Server.State.maxSendFrameSize state
      match Http.H2.Codec.encode frame maxFrame with
      | .error error =>
          pure (some (.invalidEvent
            s!"the server core emitted a frame the codec refused: {reprStr error}"))
      | .ok bytes =>
          let sent : Except IO.Error Unit ←
            try
              LeanIn.Runtime.PinnedConn.send pc bytes
              pure (.ok ())
            catch error =>
              pure (.error error)
          match sent with
          | .ok () => pure none
          | .error error => pure (some (.transport (.writeFailed (toString error))))
  | .deliverHead streamId head endStream =>
      let result ←
        try
          ownerIO pc (openStreamIO executor pool hooks context handler events streamsRef
            streamId head endStream)
          pure (none : Option Http.H2.Server.ServerError)
        catch error =>
          pure (some (.invalidEvent
            s!"could not dispatch stream {streamId}: {toString error}"))
      pure result
  | .deliverBody streamId offset bytes endStream =>
      let result ←
        try
          ownerIO pc (deliverMessageIO executor streamsRef streamId
            (.body offset bytes endStream))
          pure (none : Option Http.H2.Server.ServerError)
        catch error =>
          pure (some (.invalidEvent
            s!"could not deliver body octets for stream {streamId}: {toString error}"))
      pure result
  | .deliverTrailers streamId trailers =>
      let result ←
        try
          ownerIO pc (deliverMessageIO executor streamsRef streamId (.trailers trailers))
          pure (none : Option Http.H2.Server.ServerError)
        catch error =>
          pure (some (.invalidEvent
            s!"could not deliver trailers for stream {streamId}: {toString error}"))
      pure result
  | .publish streamId outcome =>
      let isReset :=
        match outcome with
        | .error _ => true
        | .ok () => false
      let result ←
        try
          ownerIO pc (closeStreamIO streamsRef streamId isReset)
          pure (none : Option Http.H2.Server.ServerError)
        catch error =>
          pure (some (.invalidEvent
            s!"could not retire stream {streamId}: {toString error}"))
      pure result

private partial def performActions {Context : Type} {cap : Nat}
    (pc : LeanIn.Runtime.PinnedConn) (executor : LeanIn.Runtime.Executor cap)
    (pool : LeanIn.Runtime.BlockingPool) (hooks : LeanIn.Runtime.Hooks)
    (context : Context) (handler : H2Handler Context)
    (events : LeanIn.Task.Sync.Channel ServerEvent)
    (streamsRef : IO.Ref (Array StreamRuntime)) (state : Http.H2.Server.State)
    (actions : List Http.H2.Server.Action) :
    LeanIn.Runtime.Pinned (Option Http.H2.Server.ServerError) := do
  match actions with
  | [] => pure none
  | action :: rest =>
      match ← performAction pc executor pool hooks context handler events streamsRef state action with
      | some error => pure (some error)
      | none =>
          performActions pc executor pool hooks context handler events streamsRef state rest

/-! ## Handshake and frame loop -/

private inductive FrameParse where
  | incomplete
  | malformed (error : Http.H2.Codec.FrameError)
  | ok (frame : Http.H2.Codec.Frame) (consumed : Nat)

/-- Decode one complete frame from the start of `buffer`, refusing an incomplete header or payload
as `.incomplete` and a structural refusal or oversized frame as `.malformed`. -/
private def parseOneFrame (buffer : ByteArray) (maxFrameSize : Nat) : FrameParse :=
  match Http.H2.Codec.decodeHeader buffer 0 with
  | .error .incompleteHeader => .incomplete
  | .error error => .malformed error
  | .ok header =>
      if header.length > maxFrameSize then
        .malformed (.frameTooLarge header.length maxFrameSize)
      else if buffer.size < 9 + header.length then
        .incomplete
      else
        match Http.H2.Codec.decode buffer 0 maxFrameSize with
        | .error error => .malformed error
        | .ok (frame, consumed) => .ok frame consumed

/-- Encode and write the server's handshake answer frames on the owner lane. -/
private partial def sendAnswerFrames (pc : LeanIn.Runtime.PinnedConn)
    (frames : List Http.H2.Codec.Frame) : LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  match frames with
  | [] => pure (.ok ())
  | frame :: rest =>
      match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
      | .error error =>
          pure (.error (.userError
            s!"cannot encode the HTTP/2 handshake answer: {reprStr error}"))
      | .ok bytes =>
          let sent : Except IO.Error Unit ←
            try
              LeanIn.Runtime.PinnedConn.send pc bytes
              pure (.ok ())
            catch error =>
              pure (.error error)
          match sent with
          | .error error => pure (.error error)
          | .ok () => sendAnswerFrames pc rest

/-- Read the client's 24-octet connection preface and initial SETTINGS frame from the event
channel, validate them through `acceptClientHandshake`, and write the server's SETTINGS and the
SETTINGS acknowledgement. Returns the initial client settings and the octets already read past the
handshake. -/
private partial def readHandshake (pc : LeanIn.Runtime.PinnedConn)
    (events : LeanIn.Task.Sync.Channel ServerEvent)
    (serverSettings : Http.H2.ServerSettings) (buffer : ByteArray) :
    LeanIn.Runtime.Pinned (Option (Http.H2.Server.ClientSettings × ByteArray)) := do
  if buffer.size < 24 then
    match ← recvEvent events with
    | some (.bytes chunk) => readHandshake pc events serverSettings (buffer ++ chunk)
    | _ => pure none
  else do
    let preface := buffer.extract 0 24
    match Http.H2.Server.validateClientPreface preface with
    | .error _ => pure none
    | .ok () => do
        let after := buffer.extract 24 buffer.size
        match parseOneFrame after serverSettings.maxFrameSize with
        | .incomplete =>
            match ← recvEvent events with
            | some (.bytes chunk) =>
                readHandshake pc events serverSettings (buffer ++ chunk)
            | _ => pure none
        | .malformed _ => pure none
        | .ok frame consumed =>
            match Http.H2.Server.acceptClientHandshake serverSettings preface frame with
            | .error _ => pure none
            | .ok (client, answer) =>
                match ← sendAnswerFrames pc answer.toList with
                | .error _ => pure none
                | .ok () =>
                    pure (some (client, after.extract consumed after.size))

/-- What scanning the owner's byte buffer for frames produced: no complete frame yet with the
remaining partial buffer, or the typed connection failure and the state it applies to. -/
private inductive FrameProgress where
  | needMore (state : Http.H2.Server.State) (buffer : ByteArray)
  | failed (state : Http.H2.Server.State) (error : Http.H2.Server.ServerError)

/-- Process every complete frame in `buffer` in wire order through `step`, performing each
step's actions before reading the next frame. -/
private partial def processFrames {Context : Type} {cap : Nat}
    (pc : LeanIn.Runtime.PinnedConn) (executor : LeanIn.Runtime.Executor cap)
    (pool : LeanIn.Runtime.BlockingPool) (hooks : LeanIn.Runtime.Hooks)
    (context : Context) (handler : H2Handler Context)
    (events : LeanIn.Task.Sync.Channel ServerEvent)
    (streamsRef : IO.Ref (Array StreamRuntime))
    (state : Http.H2.Server.State) (buffer : ByteArray) :
    LeanIn.Runtime.Pinned FrameProgress := do
  let maxFrame := Http.H2.Server.State.maxReceiveFrameSize state
  match parseOneFrame buffer maxFrame with
  | .incomplete => do
      -- The batch of complete frames is drained: offer every stream's queued work item and
      -- pending deliveries in order before waiting for more connection input.
      ownerIO pc (retryPendingIO executor streamsRef)
      pure (.needMore state buffer)
  | .malformed error => pure (.failed state (.protocol (.malformedFrame error)))
  | .ok frame consumed =>
      let rest := buffer.extract consumed buffer.size
      match Http.H2.Server.step state (.frame frame) with
      | .error error => pure (.failed state error)
      | .ok (nextState, actions) =>
          match ← performActions pc executor pool hooks context handler events streamsRef
              nextState actions.toList with
          | some error => pure (.failed nextState error)
          | none =>
              processFrames pc executor pool hooks context handler events streamsRef nextState rest

/-- Stop the connection on a connection-level failure: apply the pure core's `failAll`, close
every active stream's mailbox with its reset flag set so its single receiver drains and stops, and
close the event channel. No frame is written after a failure. -/
private def finishFailure
    (pc : LeanIn.Runtime.PinnedConn)
    (events : LeanIn.Task.Sync.Channel ServerEvent)
    (streamsRef : IO.Ref (Array StreamRuntime))
    (state : Http.H2.Server.State) (error : Http.H2.Server.ServerError) :
    LeanIn.Runtime.Pinned Unit := do
  let _ := Http.H2.Server.failAll state error
  ownerIO pc do
    let streams ← streamsRef.get
    for runtime in streams do
      runtime.reset.set true
      runtime.pending.set []
      LeanIn.Task.Sync.Channel.close runtime.mailbox
    streamsRef.set #[]
    LeanIn.Task.Sync.Channel.close events
  pure ()

/-- The owner lane's protocol loop: scan the buffer, wait for the next event when no frame is
complete, apply handler events through the pure core, and perform every returned action. -/
private partial def ownerLoop {Context : Type} {cap : Nat}
    (pc : LeanIn.Runtime.PinnedConn) (executor : LeanIn.Runtime.Executor cap)
    (pool : LeanIn.Runtime.BlockingPool) (hooks : LeanIn.Runtime.Hooks)
    (context : Context) (handler : H2Handler Context)
    (events : LeanIn.Task.Sync.Channel ServerEvent)
    (streamsRef : IO.Ref (Array StreamRuntime))
    (state : Http.H2.Server.State) (buffer : ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  match ← processFrames pc executor pool hooks context handler events streamsRef state buffer with
  | .failed failedState error => finishFailure pc events streamsRef failedState error
  | .needMore currentState remaining =>
      match ← recvEvent events with
      | none =>
          finishFailure pc events streamsRef currentState (.transport .closed)
      | some (.bytes chunk) =>
          ownerLoop pc executor pool hooks context handler events streamsRef currentState
            (remaining ++ chunk)
      | some (.eof detail) =>
          let error : Http.H2.Server.ServerError :=
            .transport (match detail with
              | none => .closed
              | some text => .readFailed text)
          finishFailure pc events streamsRef currentState error
      | some event =>
          let decoded : Except Http.H2.Server.ServerError Http.H2.Server.Event :=
            match event with
            | .bodyConsumed streamId octets => .ok (.bodyConsumed streamId octets)
            | .responseHead streamId status headers endStream =>
                .ok (.responseHead streamId status headers endStream)
            | .responseChunk streamId piece last =>
                .ok (.responseChunk streamId piece last)
            | .responseFailed streamId _detail false =>
                .ok (.responseHead streamId { code := 500 } #[] true)
            | .responseFailed _ detail true => .error (.invalidEvent detail)
            | .bytes _ => .error (.invalidEvent "the byte event reached the handler dispatch")
            | .eof _ => .error (.invalidEvent "the end-of-stream event reached the handler dispatch")
          match decoded with
          | .error error =>
              finishFailure pc events streamsRef currentState error
          | .ok serverEvent =>
              match Http.H2.Server.step currentState serverEvent with
              | .error error =>
                  finishFailure pc events streamsRef currentState error
              | .ok (nextState, actions) =>
                  match ← performActions pc executor pool hooks context handler events streamsRef
                      nextState actions.toList with
                  | some error =>
                      finishFailure pc events streamsRef nextState error
                  | none => do
                      ownerIO pc (retryPendingIO executor streamsRef)
                      ownerLoop pc executor pool hooks context handler events streamsRef nextState
                        remaining

/-- Serve one accepted HTTP/2 connection on its owner lane: create the event channel and reader
child, perform the handshake, and run the frame loop. -/
private def serveConnection {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (context : Context) (handler : H2Handler Context) (options : H2Options)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  let hooks ← ownerIO pc LeanIn.Runtime.Hooks.new
  let events ← ownerIO pc (LeanIn.Task.Sync.Channel.new ServerEvent eventChannelCapacity)
  let streamsRef ← ownerIO pc (IO.mkRef (#[] : Array StreamRuntime))
  let _ ← LeanIn.Runtime.Pinned.spawn (readerLoop pc events)
  match ← readHandshake pc events options.serverSettings ByteArray.empty with
  | none =>
      ownerIO pc (LeanIn.Task.Sync.Channel.close events)
      pure ()
  | some (client, rest) =>
      let state := Http.H2.Server.initialState options.serverSettings client
      ownerLoop pc executor pool hooks context handler events streamsRef state rest

end H2Internal

/-- Serve HTTP/2 on LeanIn's pinned group-carrier route. The group binds `address` on `p`
carriers of `executor`, and every accepted connection is a `PinnedConn` body owned by the loop
that accepted it. One connection owns the HTTP/2 protocol on its owner lane: it answers the
client's connection preface and initial SETTINGS with the server's SETTINGS and SETTINGS
acknowledgement, reads frames in wire order through the pure `Http.H2.Server` core, and writes
every frame the core emits (only the owner writes). Each request stream's handler work is offered
to that stream's bounded mailbox as an `H2WorkItem` implementing `Dispatch.MailboxJob`, with a
single receiving computation per stream; the owner offers with `trySend` only, and a stalled
worker's stream withholds its receive credit instead of parking the owner. Request body pieces
carry the core's cumulative stream offsets and the body cursor asserts contiguity. A response body
source's IO work runs on the route's blocking pool. A peer reset or connection-level failure
applies `failAll`: each active stream's mailbox is closed and drained with its reset flag set,
and nothing further is written. The route is h2c only, with no admission bound; `handlerContext`
is the caller's own value, `count?`, `forceHandoff` and `announce` are the group startup controls
`serve` exposes. -/
def serveH2 {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2Handler Context)
    (options : H2Options := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  servePinned executor p address count? forceHandoff announce (fun pool pc =>
    H2Internal.serveConnection executor pool handlerContext handler options pc)

end HttpServerLeanin

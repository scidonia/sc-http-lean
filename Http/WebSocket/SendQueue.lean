/-
  Pure outbound queue state for a long-lived WebSocket client.

  This module is pure: no `IO`, `Task`, `Mutex`, `Promise`, and no carrier or runtime types. It
  owns the bounded application mailbox, control priority, close fencing, batch selection, and
  outbound message fragmentation that the adapters otherwise repeat.

  Application messages are enqueued FIFO with monotone sequence numbers (`seq > 0`) and are
  bounded by both message count and payload bytes. A rejected enqueue leaves the state unchanged
  and is reported as `.full`, or `.closed` once the close fence is set. Control frames live in
  their own queues with `seq = 0`: ping and pong are priority controls selected ahead of the
  application queue, while close and close echo sit behind admitted application messages.

  Committing a close sets the fence atomically so further application enqueues are refused, and
  records one close entry. The close entry is only selectable once the application queue is
  empty, so an admitted application message is never sent after the close frame. `takeBatch`
  drains one bounded batch in wire order: priority controls first FIFO, then application messages
  FIFO, and fenced close entries only when no application message remains. `coalesce` describes
  whether the adapter merges the batch's distinct frames into one carrier write; it never merges
  messages and does not change the order or contents of the returned entries.
-/
import Http.WebSocket.Frame

namespace Http.WebSocket

/-! ## Configuration and message shape -/

/-- Bounds and coalescing policy for one outbound send queue. -/
structure SendQueueConfig where
  /-- The most queued application messages before an enqueue is refused as `.full`. -/
  maxQueuedMessages : Nat := 256
  /-- The most queued payload octets before an enqueue is refused as `.full`. -/
  maxQueuedBytes : Nat := 1048576
  /-- The most entries one `takeBatch` selects; zero still makes progress on a non-empty queue. -/
  maxBatchMessages : Nat := 32
  /-- The most payload octets one `takeBatch` selects; the batch always takes at least one entry
  from a non-empty queue even when zero or smaller than the leading entry. -/
  maxBatchBytes : Nat := 1048576
  /-- Whether the adapter coalesces a batch's distinct frames into one carrier write. Messages are
  never merged, and batch selection is independent of this flag. -/
  coalesce : Bool := true
deriving Repr, BEq, DecidableEq

/-- The kind of an application message offered to the queue. -/
inductive OutboundKind where
  /-- A text message. -/
  | text
  /-- A binary message. -/
  | binary
deriving Repr, BEq, DecidableEq

/-- One application message: exactly one WebSocket message/frame sequence. -/
structure OutboundMessage where
  /-- Whether the message is text or binary. -/
  kind : OutboundKind := .binary
  /-- The message payload octets. -/
  payload : ByteArray := ByteArray.empty
deriving Repr, BEq, DecidableEq, Inhabited

/-- The kind of one queued wire entry, including control entries. -/
inductive QueueKind where
  /-- A text application message. -/
  | text
  /-- A binary application message. -/
  | binary
  /-- A ping control frame. -/
  | ping
  /-- A pong control frame. -/
  | pong
  /-- A locally committed close frame. -/
  | close
  /-- A close echo answering the peer's close frame. -/
  | closeEcho
deriving Repr, BEq, DecidableEq, Inhabited

namespace QueueKind

/-- Whether this kind is a control frame. -/
def isControl : QueueKind → Bool
  | .ping | .pong | .close | .closeEcho => true
  | .text | .binary => false

/-- Whether this kind is an application message. -/
def isApplication : QueueKind → Bool
  | .text | .binary => true
  | .ping | .pong | .close | .closeEcho => false

/-- Whether this kind is a priority control selected ahead of application messages. -/
def isPriorityControl : QueueKind → Bool
  | .ping | .pong => true
  | .text | .binary | .close | .closeEcho => false

/-- Whether this kind is a fenced close entry selected only once application messages drain. -/
def isClose : QueueKind → Bool
  | .close | .closeEcho => true
  | .text | .binary | .ping | .pong => false

/-- The frame opcode this kind encodes to. A close echo carries the close opcode. -/
def opcode : QueueKind → Opcode
  | .text => .text
  | .binary => .binary
  | .ping => .ping
  | .pong => .pong
  | .close => .close
  | .closeEcho => .close

end QueueKind

/-- One queued entry selected for a write batch. -/
structure QueueEntry where
  /-- The kind of entry, including control entries. -/
  kind : QueueKind
  /-- The unmasked payload octets. -/
  payload : ByteArray
  /-- The accepted application sequence number, or `0` for a control entry. -/
  seq : Nat := 0
deriving Repr, BEq, DecidableEq, Inhabited

/-! ## Queue state -/

/-- The pure queue state of one outbound mailbox. -/
structure QueueState where
  /-- Admitted application messages in FIFO order. -/
  application : Array QueueEntry := #[]
  /-- Priority control entries (ping and pong) in FIFO order. -/
  controls : Array QueueEntry := #[]
  /-- Close and close-echo entries in FIFO order, selected only when `application` is empty. -/
  closes : Array QueueEntry := #[]
  /-- Total payload octets held by all three queues. -/
  queuedBytes : Nat := 0
  /-- The next application sequence number to assign; starts at `1`. -/
  nextSeq : Nat := 1
  /-- The highest application sequence number already written to the carrier. -/
  writtenSeq : Nat := 0
  /-- Whether new application enqueues are refused. -/
  closeFence : Bool := false
  /-- Whether a close entry has been committed. -/
  closeCommitted : Bool := false
deriving Repr, BEq, DecidableEq

/-- The empty queue: no entries, `nextSeq = 1`, `writtenSeq = 0`, no close fence. -/
def QueueState.empty : QueueState := {}

namespace QueueState

/-- Whether the close fence is set. -/
def isCloseFenced (state : QueueState) : Bool := state.closeFence

/-- Whether every queue is empty. A fenced close entry counts as undrained until selected. -/
def isDrained (state : QueueState) : Bool :=
  state.application.isEmpty && state.controls.isEmpty && state.closes.isEmpty

end QueueState

/-- The number of queued application messages. Control entries are not counted against the
mailbox's message bound. -/
def pending (state : QueueState) : Nat := state.application.size

/-- The total payload octets held by every queue in the state. -/
def queuedBytes (state : QueueState) : Nat := state.queuedBytes

/-- Whether the close fence is set, refusing new application enqueues. -/
def isCloseFenced (state : QueueState) : Bool := state.closeFence

/-- Whether every queue is empty. -/
def isDrained (state : QueueState) : Bool :=
  state.application.isEmpty && state.controls.isEmpty && state.closes.isEmpty

/-! ## Enqueue, control, and close transitions -/

/-- The outcome of an application enqueue attempt. -/
inductive EnqueueOutcome where
  /-- The message was admitted with this monotone sequence number. -/
  | accepted (seq : Nat)
  /-- The queue is at its message or byte bound; the state is unchanged. -/
  | full
  /-- The close fence is set; the state is unchanged. -/
  | closed
deriving Repr, BEq, DecidableEq

/-- Try to enqueue one application message. The close fence refuses first with `.closed`; the
message-count and byte bounds refuse next with `.full`. An admitted message takes the next
sequence number starting at `1` and leaves the state otherwise unchanged. -/
def tryEnqueue (config : SendQueueConfig) (state : QueueState)
    (message : OutboundMessage) : EnqueueOutcome × QueueState :=
  if state.closeFence then
    (.closed, state)
  else if state.application.size ≥ config.maxQueuedMessages
      || state.queuedBytes + message.payload.size > config.maxQueuedBytes then
    (.full, state)
  else
    let seq := state.nextSeq
    let kind : QueueKind :=
      match message.kind with
      | .text => .text
      | .binary => .binary
    let entry : QueueEntry := { kind := kind, payload := message.payload, seq := seq }
    (.accepted seq,
     { state with
       application := state.application.push entry
       queuedBytes := state.queuedBytes + message.payload.size
       nextSeq := seq + 1 })

/-- Enqueue one control entry without application sequence numbering or bounds. Ping and pong go
to the priority control queue; close and close echo go to the fenced close queue. A kind that is
not a control is a no-op. -/
def enqueueControl (state : QueueState) (kind : QueueKind) (payload : ByteArray) : QueueState :=
  if !kind.isControl then
    state
  else
    let entry : QueueEntry := { kind := kind, payload := payload, seq := 0 }
    if kind.isPriorityControl then
      { state with
        controls := state.controls.push entry
        queuedBytes := state.queuedBytes + payload.size }
    else
      { state with
        closes := state.closes.push entry
        queuedBytes := state.queuedBytes + payload.size }

/-- Commit the local close: set the close fence and enqueue one close entry. The first commit
wins; a repeated commit leaves the state unchanged, so at most one close entry is enqueued. -/
def commitClose (state : QueueState) (payload : ByteArray) : QueueState :=
  if state.closeCommitted then
    state
  else
    { state with
      closeFence := true
      closeCommitted := true
      closes := state.closes.push { kind := .close, payload := payload, seq := 0 }
      queuedBytes := state.queuedBytes + payload.size }

/-- Atomically attempt an application enqueue and commit the close. The enqueue sees the
pre-fence state, so an accepted message is admitted ahead of the close and drains first; the
close fence is set regardless of the enqueue outcome. -/
def commitCloseAndEnqueue (config : SendQueueConfig) (state : QueueState)
    (message : OutboundMessage) (closePayload : ByteArray) :
    EnqueueOutcome × QueueState :=
  let (outcome, admitted) := tryEnqueue config state message
  (outcome, commitClose admitted closePayload)

/-! ## Batch selection and write accounting -/

/-- Drain one bounded batch in wire order: priority controls (ping, pong) FIFO first, then
application messages FIFO, and close entries only when the application queue is empty after the
batch's application selection. Never selects a close ahead of an admitted application message.

At most `maxBatchMessages` entries are taken for a non-zero bound, and at most `maxBatchBytes`
payload octets are taken after the first entry. A non-empty queue always yields at least one entry
even when `maxBatchMessages` is zero or `maxBatchBytes` is zero or smaller than the leading
payload, so a caller cannot livelock on a tight bound. `coalesce` does not alter selection: the
returned entries stay distinct messages in order, and the adapter decides whether they become one
carrier write. -/
def takeBatch (config : SendQueueConfig) (state : QueueState) :
    QueueState × Array QueueEntry :=
  let entryLimit := max 1 config.maxBatchMessages
  let byteLimit := config.maxBatchBytes
  Id.run do
    let mut out : Array QueueEntry := #[]
    let mut bytes := 0
    let mut queued := state.queuedBytes
    let mut stop := false
    -- Priority controls first, FIFO.
    let controls := state.controls
    let mut controlIndex := 0
    while controlIndex < controls.size && !stop do
      let entry := controls[controlIndex]!
      if out.size == 0
          || (out.size < entryLimit && bytes + entry.payload.size ≤ byteLimit) then
        out := out.push entry
        bytes := bytes + entry.payload.size
        queued := queued - entry.payload.size
        controlIndex := controlIndex + 1
      else
        stop := true
    let controlsRemain := controls.extract controlIndex controls.size
    -- Application messages next, FIFO.
    let application := state.application
    let mut applicationIndex := 0
    while applicationIndex < application.size && !stop do
      let entry := application[applicationIndex]!
      if out.size == 0
          || (out.size < entryLimit && bytes + entry.payload.size ≤ byteLimit) then
        out := out.push entry
        bytes := bytes + entry.payload.size
        queued := queued - entry.payload.size
        applicationIndex := applicationIndex + 1
      else
        stop := true
    let applicationRemain := application.extract applicationIndex application.size
    -- Close entries only once no application message remains queued.
    let closes := state.closes
    let mut closeIndex := 0
    if applicationRemain.isEmpty then
      while closeIndex < closes.size && !stop do
        let entry := closes[closeIndex]!
        if out.size == 0
            || (out.size < entryLimit && bytes + entry.payload.size ≤ byteLimit) then
          out := out.push entry
          bytes := bytes + entry.payload.size
          queued := queued - entry.payload.size
          closeIndex := closeIndex + 1
        else
          stop := true
    let closesRemain := closes.extract closeIndex closes.size
    return ({ state with
                controls := controlsRemain
                application := applicationRemain
                closes := closesRemain
                queuedBytes := queued },
            out)

/-- Record that the given selected entries were written to the carrier. `writtenSeq` advances to
the highest application sequence number among the entries, never moving backwards; control
entries carry sequence `0` and do not change it. -/
def markWritten (state : QueueState) (entries : Array QueueEntry) : QueueState :=
  let highest := entries.foldl (fun acc entry =>
    if entry.seq > 0 then max acc entry.seq else acc) state.writtenSeq
  { state with writtenSeq := highest }

/-! ## Outbound fragmentation -/

/-- Split one outbound application message into RFC 6455 frames.

`fragmentBytes = 0` produces one final frame. A positive bound produces a first data frame
(`fin = false`, the message's text or binary opcode), continuation frames while more than
`fragmentBytes` octets remain, and a final frame (`fin = true`) carrying the remainder or, when
the payload is empty or fits within the bound, a single final data frame. Every non-final
fragment carries exactly `fragmentBytes` payload octets. Control frames are never produced here
and are never fragmented. -/
def fragmentOutbound (kind : OutboundKind) (payload : ByteArray)
    (fragmentBytes : Nat) : Array Frame :=
  let opcode : Opcode :=
    match kind with
    | .text => .text
    | .binary => .binary
  if fragmentBytes == 0 || payload.size ≤ fragmentBytes then
    #[{ fin := true, opcode := opcode, payload := payload }]
  else
    Id.run do
      let mut frames : Array Frame := #[]
      let mut start := 0
      let mut first := true
      while start < payload.size do
        let remaining := payload.size - start
        let count := min fragmentBytes remaining
        let piece := payload.extract start (start + count)
        let fin := start + count ≥ payload.size
        let frameOpcode := if first then opcode else .continuation
        frames := frames.push { fin := fin, opcode := frameOpcode, payload := piece }
        first := false
        start := start + count
      return frames

end Http.WebSocket

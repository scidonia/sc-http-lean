/-
  The pure WebSocket server session shared by the H1.1 handover adapters.

  This module is pure: no `IO`, no `Task`, no `Mutex`, no `Promise`, no `LeanIn`, and no carrier
  or runtime types. It owns the server-side decisions the handover continuation would otherwise
  repeat: pending input accumulation, masked-client header preflight before a payload is retained,
  framing and reassembly handoff through the shared `Http.WebSocket.Message` layer, message and
  fragment bounds, close state (local commit, peer close, echo once, ended), close-code mapping
  for protocol, UTF-8 and limit failures, server close payload construction against the
  server-sent close-code set (1010 refused), and outbound `Http.WebSocket.SendQueue` transitions
  with server close fencing so no frame is enqueued or selected after a close is committed.

  The receive direction is the server's: every client frame must be masked, so header preflight
  probes the pending header octets with `Http.WebSocket.decodeClient`. Reserved bits, reserved
  opcodes, a missing mask bit, fragmented or extended-length control frames, non-canonical length
  forms and the 64-bit high bit are therefore refused from the header before any payload octet is
  retained or awaited. Message-layer refusals are classified so a protocol violation maps to 1002,
  a UTF-8 violation to 1007 and a bound refusal to 1009; an internal or handler failure uses 1011
  through `internalErrorCloseCode`. A cancelled, deadline-exhausted or transport-ended session has
  no server-sent close code here because the adapter decides whether a close frame is writable at
  that point.
-/
import Http.WebSocket.Frame
import Http.WebSocket.Message
import Http.WebSocket.SendQueue

namespace Http.WebSocket
namespace ServerSession

/-! ## Configuration -/

/-- The pure receive bounds one server session applies. -/
structure Config where
  /-- The reassembled message byte and fragment-count bounds. -/
  bounds : Message.Bounds := {}
  /-- The most unread octets the pending input may hold before the buffer bound refuses. -/
  maxPendingBytes : Nat := 1048576
deriving Repr, BEq

/-! ## Neutral failure algebra -/

/-- Why a pure server decision refused an operation, before an adapter maps it onto its own
outcome channel. The transport cause is a value the adapter supplies while preserving the class. -/
inductive Failure where
  /-- A protocol violation that is not a frame-codec error. -/
  | protocol (message : String)
  /-- A frame-codec refusal, preserving the typed `FrameError`. -/
  | frame (error : FrameError)
  /-- A message passed the configured byte bound. -/
  | messageLimit (bound : Nat)
  /-- A fragmented message passed the configured fragment-count bound. -/
  | fragmentLimit (bound : Nat)
  /-- The pending input passed the configured buffer bound. -/
  | bufferLimit (bound : Nat)
  /-- The caller's stop token ended the operation. -/
  | cancelled
  /-- The operation's time budget expired. -/
  | deadlineExpired
  /-- A neutral transport-shaped failure whose cause stays in the adapter. -/
  | transport (message : String)
deriving Repr, BEq, DecidableEq

/-- The message text `Message.step` and `Message.advance` use when a joined text payload is not
valid UTF-8. It is mirrored here so the message layer keeps its existing vocabulary and the server
can still classify the refusal as the UTF-8 close code 1007 rather than a generic 1002. -/
private def textUtf8FailureMessage : String := "a text message is not valid UTF-8"

/-- Map a message-layer refusal onto the server failure algebra. -/
def Failure.ofMessageRefusal : Message.Refusal → Failure
  | .protocol message => .protocol message
  | .messageLimit bound => .messageLimit bound
  | .fragmentLimit bound => .fragmentLimit bound

/-- The server close code for a failure: 1002 for a protocol or frame violation, 1007 for a UTF-8
violation (an invalid text message or an invalid close reason), and 1009 for any bound refusal.
Cancellation, deadline expiry and transport ending carry no close code; the adapter decides
whether a close frame is writable for those. -/
def Failure.closeCode : Failure → Option Nat
  | .protocol message =>
      if message == textUtf8FailureMessage then some 1007 else some 1002
  | .frame (.invalidCloseReason _) => some 1007
  | .frame _ => some 1002
  | .messageLimit _ => some 1009
  | .fragmentLimit _ => some 1009
  | .bufferLimit _ => some 1009
  | .cancelled => none
  | .deadlineExpired => none
  | .transport _ => none

/-- The close code a server sends when the handler or the server itself fails: 1011. -/
def internalErrorCloseCode : Nat := 1011

/-! ## Server close payload construction -/

/-- Build an unfragmented close frame the server may send: an empty payload for `none`,
otherwise the big-endian status code followed by the UTF-8 reason. A reason without a status
code, a code outside the server-sent set — which excludes 1010 — and a payload over 125 octets
are refused. -/
def serverCloseFrame (code : Option Nat) (reason : String) : Except FrameError Frame :=
  match code with
  | none =>
      if reason.isEmpty then
        pure { fin := true, opcode := .close, payload := ByteArray.empty }
      else
        throw .closeReasonWithoutCode
  | some code =>
      if !validServerCloseCode code then
        throw (.invalidCloseCode code)
      else
        let reasonBytes := String.toUTF8 reason
        let payload := (ByteArray.empty.push (UInt8.ofNat (code / 256))).push (UInt8.ofNat code)
          ++ reasonBytes
        if payload.size > 125 then
          throw (.controlPayloadTooLarge .close payload.size)
        else
          pure { fin := true, opcode := .close, payload := payload }

/-- The close payload the server may send for `code` and `reason`. -/
def serverClosePayload (code : Option Nat) (reason : String) : Except FrameError ByteArray := do
  let frame ← serverCloseFrame code reason
  pure frame.payload

/-! ## State -/

/-- The pure server session state. -/
structure State where
  /-- Bytes already read from the channel that do not yet form one complete masked frame. -/
  pending : Message.Pending := {}
  /-- The fragmented message being collected, if one is. -/
  reassembly : Message.Reassembly := {}
  /-- This side committed a close frame. -/
  localClose : Bool := false
  /-- The peer's close frame was observed. -/
  peerClosed : Bool := false
  /-- The peer's parsed close frame. -/
  peerCloseInfo : Option CloseInfo := none
  /-- Whether the one close echo answering a peer close has been committed. -/
  peerCloseEchoed : Bool := false
  /-- The close handshake or frame layer has ended; no new application work is admitted. -/
  ended : Bool := false
  /-- A close or close-echo entry was selected for a carrier write. -/
  closeSent : Bool := false
  /-- The outbound send queue state. -/
  queue : QueueState := {}
deriving BEq

namespace State

/-- The empty session state. -/
def empty : State := {}

/-- The initial session state after a carrier takeover: bytes the route read past the request
head become the initial pending input. -/
def initial (prefetched : ByteArray) : State :=
  if prefetched.isEmpty then {}
  else { pending := { chunks := #[prefetched], bytes := prefetched.size } }

/-- Whether the frame layer ended. -/
def ended? (state : State) : Bool := state.ended

/-- Whether this side committed a close frame. -/
def localClose? (state : State) : Bool := state.localClose

/-- Whether the peer's close frame was observed. -/
def peerClosed? (state : State) : Bool := state.peerClosed

/-- The peer's parsed close frame, when one was observed. -/
def peerCloseInfo? (state : State) : Option CloseInfo := state.peerCloseInfo

/-- Whether buffered input is a partial frame or a fragmented message still in progress. -/
def insideMessage (state : State) : Bool :=
  state.reassembly.fragmented.isSome || state.pending.bytes > 0

/-- Append one carrier read's bytes to the pending input. The buffer bound is checked separately
by `checkLeadingHeader`. -/
def appendPending (state : State) (bytes : ByteArray) : State :=
  if bytes.isEmpty then state
  else { state with pending := state.pending.append bytes }

/-- Consume exactly `count` octets from the front of the pending input. -/
def consumePending (state : State) (count : Nat) : State :=
  { state with pending := state.pending.consume count }

/-- Replace the fragmented-message state by the reassembly the message layer returned. -/
def setReassembly (state : State) (reassembly : Message.Reassembly) : State :=
  { state with reassembly := reassembly }

/-- Whether the outbound side refuses every new frame: ended, close already sent, or the send
queue's close fence is set. -/
def outboundFenced (state : State) : Bool :=
  state.ended || state.closeSent || state.queue.closeFence

/-- Record that the frame layer ended. -/
def markEnded (state : State) : State :=
  { state with ended := true }

/-- Record that a failure ended the frame layer and reset the in-progress reassembly. -/
def markFailed (state : State) : State :=
  { state with ended := true, reassembly := {} }

end State

/-! ## Masked-client pending header preflight -/

/-- Whether the pending queue holds the leading frame's complete header. The header of a masked
client frame is the two fixed octets plus the 2- or 8-octet extended length; the mask key and
payload follow it. -/
private def headerPrefix? (pending : Message.Pending) : Option ByteArray :=
  match pending.prefix? 2 with
  | none => none
  | some fixed =>
      let length7 := fixed.get! 1 &&& 0x7F
      if length7.toNat < 126 then
        some fixed
      else if length7.toNat == 126 then
        pending.prefix? 4
      else
        pending.prefix? 10

/-- The FIN bit, opcode and announced payload length of a header the decoder accepted. -/
private def announced? (header : ByteArray) : Option Message.Announcement := Id.run do
  if header.size < 2 then
    return none
  let opcode ←
    match Opcode.ofCode? (header.get! 0 &&& 0x0F) with
    | some opcode => pure opcode
    | none => return none
  let fin := (header.get! 0 &&& 0x80) != 0
  let length7 := header.get! 1 &&& 0x7F
  if length7.toNat < 126 then
    return some (Message.Announcement.mk fin opcode length7.toNat)
  if length7.toNat == 126 then
    if header.size < 4 then
      return none
    return some (Message.Announcement.mk fin opcode
      ((header.get! 2).toNat * 256 + (header.get! 3).toNat))
  if header.size < 10 then
    return none
  let mut length : Nat := 0
  for i in [0:8] do
    length := length * 256 + (header.get! (2 + i)).toNat
  return some (Message.Announcement.mk fin opcode length)

/-- Validate the header octets already assembled with the shared client-frame decoder. Every rule
those octets settle — reserved bits, reserved opcodes, the required mask bit, control
fragmentation and length form, and the canonical length form — is refused here, without slicing
or retaining the mask key or payload. -/
private def validateHeaderOctets (pending : Message.Pending) (extent : Nat) :
    Except FrameError Unit := do
  match pending.prefix? extent with
  | some probe =>
      match Http.WebSocket.decodeClient probe with
      | .error error => throw error
      | .ok _ => pure ()
  | none => pure ()

/-- Validate the leading masked frame's header with the shared client-frame decoder and report
what it announces. `Http.WebSocket.decodeClient` enforces the mask bit, the reserved bits, the
reserved opcodes, the control-frame rules and the canonical length form, so every one of those
is refused before any payload octet is retained or awaited. `none` means the header is not
complete yet. -/
def announcement? (pending : Message.Pending) :
    Except FrameError (Option Message.Announcement) := do
  match pending.prefix? 2 with
  | none =>
      if pending.bytes > 0 then
        validateHeaderOctets pending 1
  | some fixed =>
      let length7 := fixed.get! 1 &&& 0x7F
      let probeLength :=
        if length7.toNat < 126 then 2
        else if length7.toNat == 126 then min pending.bytes 4
        else min pending.bytes 10
      validateHeaderOctets pending probeLength
  match headerPrefix? pending with
  | none => pure none
  | some header => pure (announced? header)

/-- The wire length of the leading masked frame once its header is complete: the header, the
four-octet mask key and the announced payload. -/
private def maskedFrameLength? (header : ByteArray) : Option Nat :=
  match announced? header with
  | some announcement => some (header.size + 4 + announcement.payloadLength)
  | none => none

/-- The leading frame's exact octets, copied from the queue's active position once the queue holds
all of them. -/
private def frameBytes (pending : Message.Pending) (wireLength : Nat) : ByteArray :=
  if pending.head < pending.chunks.size
      && pending.chunks[pending.head]!.size - pending.offset >= wireLength then
    (pending.chunks[pending.head]!).extract pending.offset (pending.offset + wireLength)
  else Id.run do
    let mut out : Array UInt8 := Array.mkEmpty wireLength
    let mut index := pending.head
    let mut skip := pending.offset
    while out.size < wireLength && index < pending.chunks.size do
      let chunk := pending.chunks[index]!
      index := index + 1
      let start := skip
      skip := 0
      let count := min (chunk.size - start) (wireLength - out.size)
      for i in [0:count] do
        out := out.push chunk[start + i]!
    return ByteArray.mk out

/-- The leading masked frame's exact octets once the accumulated input holds all of it, including
the four-octet mask key. -/
def readyFrame? (pending : Message.Pending) : Option ByteArray :=
  match headerPrefix? pending with
  | none => none
  | some header =>
      match maskedFrameLength? header with
      | none => none
      | some wireLength =>
          if pending.bytes < wireLength then none
          else some (frameBytes pending wireLength)

/-- Decode one complete leading masked client frame and consume exactly its wire octets, or
return `none` when the frame is not complete yet. A malformed header or frame is a typed
`FrameError`; a frame that cannot complete was already caught by the header preflight. -/
def decodeReadyFrame? (pending : Message.Pending) :
    Except FrameError (Option (Frame × Message.Pending)) := do
  match readyFrame? pending with
  | none => pure none
  | some bytes =>
      match Http.WebSocket.decodeClient bytes with
      | .error error => throw error
      | .ok .incomplete => pure none
      | .ok (.complete frame _) => pure (some (frame, pending.consume bytes.size))

/-- Check the leading frame before its payload is awaited or retained. A malformed header is
refused first, so a protocol failure keeps precedence over a bound failure; then the data-frame
sequence and the message/fragment bounds are judged from the announced header; finally the
pending buffer bound refuses unread input that exceeds it. Control frames pass the data checks
unchanged. -/
def checkLeadingHeader (config : Config) (state : State) : Option Failure :=
  match announcement? state.pending with
  | .error error => some (.frame error)
  | .ok none =>
      if state.pending.bytes > config.maxPendingBytes then
        some (.bufferLimit config.maxPendingBytes)
      else none
  | .ok (some header) =>
      match Message.sequenceRefusal? state.reassembly header.opcode with
      | some message => some (.protocol message)
      | none =>
          match Message.boundRefusal? config.bounds state.reassembly header with
          | some refusal => some (Failure.ofMessageRefusal refusal)
          | none =>
              if state.pending.bytes > config.maxPendingBytes then
                some (.bufferLimit config.maxPendingBytes)
              else none

/-! ## Close transitions -/

/-- Record the peer's parsed close frame without echoing it yet. A repeated observation leaves the
first recorded info in place. -/
def observePeerClose (state : State) (info : CloseInfo) : State :=
  if state.peerClosed then state
  else { state with peerClosed := true, peerCloseInfo := some info }

/-- Commit one close queue entry and set the send queue's close fence. The first commit wins, so
at most one close or close-echo entry is queued. -/
private def commitCloseEntry (state : State) (kind : QueueKind) (payload : ByteArray) : State :=
  if state.queue.closeCommitted then state
  else
    let entry : QueueEntry := { kind := kind, payload := payload, seq := 0 }
    { state with
      queue := { state.queue with
        closeFence := true
        closeCommitted := true
        closes := state.queue.closes.push entry
        queuedBytes := state.queue.queuedBytes + payload.size } }

/-- The payload the server echoes for a peer close: the peer's code and reason when the
server-sent code set accepts them, otherwise an empty close payload, so a peer-sent 1010 is never
echoed by a server. -/
def peerCloseEchoPayload (info : CloseInfo) : ByteArray :=
  match serverClosePayload info.code info.reason with
  | .ok payload => payload
  | .error _ => ByteArray.empty

/-- Answer a peer close once with a close echo entry and set the close fence. A peer close that
arrives after this side committed its own close needs no echo, and a repeated observation does not
echo again. -/
def echoPeerClose (state : State) : State :=
  if state.peerCloseEchoed || state.localClose || state.ended then state
  else
    let payload :=
      match state.peerCloseInfo with
      | none => ByteArray.empty
      | some info => peerCloseEchoPayload info
    commitCloseEntry { state with peerCloseEchoed := true } .closeEcho payload

/-- Handle a newly observed peer close: record it, echo it once when this side has not committed a
close, and mark the frame layer ended when this side had already committed its close. -/
def handlePeerClose (state : State) (info : CloseInfo) : State :=
  let state := observePeerClose state info
  if state.localClose then
    { state with ended := true }
  else
    echoPeerClose state

/-- Commit this side's close frame once. If the peer already closed, respond with the close echo
instead and end the handshake; a repeated commit leaves the state unchanged. -/
def commitLocalClose (state : State) (code : Option Nat) (reason : String) :
    Except FrameError State := do
  if state.localClose || state.ended then pure state
  else if state.peerClosed then
    let state := echoPeerClose state
    pure { state with localClose := true, ended := true }
  else
    let frame ← serverCloseFrame code reason
    let queue :=
      if state.queue.closeCommitted then state.queue
      else Http.WebSocket.commitClose state.queue frame.payload
    pure { state with localClose := true, queue := queue }

/-! ## Outbound send queue transitions -/

/-- The outcome of one server outbound enqueue attempt. -/
inductive SendResult where
  /-- The entry was admitted; an application message carries its sequence number, a control
  entry carries `0`. -/
  | accepted (seq : Nat)
  /-- The queue is at its message or byte bound; the state is unchanged. -/
  | full
  /-- The close fence is set, a close was already sent, or the session ended; the state is
  unchanged. -/
  | closed
  /-- One message alone exceeds the queue byte bound (or a control payload exceeds 125 octets);
  the state is unchanged. -/
  | tooLarge (bound : Nat)
deriving Repr, BEq, DecidableEq

/-- Try to enqueue one application message. The close fence, a sent close and an ended session
refuse with `.closed` first; a single message over the queue byte bound refuses with
`.tooLarge`; the shared `SendQueue` admission then applies its message and byte bounds. -/
def enqueueApplication (config : SendQueueConfig) (state : State)
    (message : OutboundMessage) : SendResult × State :=
  if state.outboundFenced then
    (.closed, state)
  else if message.payload.size > config.maxQueuedBytes then
    (.tooLarge config.maxQueuedBytes, state)
  else
    match Http.WebSocket.tryEnqueue config state.queue message with
    | (.accepted seq, queue) => (.accepted seq, { state with queue := queue })
    | (.full, queue) => (.full, { state with queue := queue })
    | (.closed, queue) => (.closed, { state with queue := queue })

/-- Enqueue one outbound text message. -/
def enqueueText (config : SendQueueConfig) (state : State) (value : String) :
    SendResult × State :=
  enqueueApplication config state { kind := .text, payload := String.toUTF8 value }

/-- Enqueue one outbound binary message. -/
def enqueueBinary (config : SendQueueConfig) (state : State) (payload : ByteArray) :
    SendResult × State :=
  enqueueApplication config state { kind := .binary, payload := payload }

/-- Enqueue one control entry. A fenced or ended session refuses with `.closed`; a control
payload over 125 octets refuses with `.tooLarge 125`. -/
private def enqueueControl (state : State) (kind : QueueKind) (payload : ByteArray) :
    SendResult × State :=
  if state.outboundFenced then
    (.closed, state)
  else if payload.size > 125 then
    (.tooLarge 125, state)
  else
    let queue := Http.WebSocket.enqueueControl state.queue kind payload
    (.accepted 0, { state with queue := queue })

/-- Enqueue one outbound ping control frame. -/
def enqueuePing (state : State) (payload : ByteArray) : SendResult × State :=
  enqueueControl state .ping payload

/-- Enqueue one outbound pong control frame. -/
def enqueuePong (state : State) (payload : ByteArray) : SendResult × State :=
  enqueueControl state .pong payload

/-- Drain one bounded batch from the send queue in wire order, account for the written entries,
and set `closeSent` once a close or close-echo entry is selected. No entry is selected after a
close entry, and a new enqueue is refused once the close fence, a sent close or the ended state
is set. When the peer close was already observed and this close entry is written, the handshake
ends. -/
def takeBatch (config : SendQueueConfig) (state : State) :
    Array QueueEntry × State :=
  let (queue, entries) := Http.WebSocket.takeBatch config state.queue
  let queue := Http.WebSocket.markWritten queue entries
  let closeWritten := entries.any (fun entry => entry.kind.isClose)
  let closeSent := state.closeSent || closeWritten
  let ended := state.ended || (closeWritten && state.peerClosed)
  (entries, { state with queue := queue, closeSent := closeSent, ended := ended })

/-! ## Receive frame transitions -/

/-- What one completed receive frame asks the adapter to do next. -/
inductive Action where
  /-- Continue receiving; no application event is delivered. -/
  | continue
  /-- A complete text message was reassembled and validated. -/
  | deliverText (value : String)
  /-- A complete binary message was reassembled. -/
  | deliverBinary (value : ByteArray)
  /-- A ping was observed. Its pong was enqueued automatically before this action when the
  session is not fenced. -/
  | ping (payload : ByteArray)
  /-- A pong was observed. -/
  | pong (payload : ByteArray)
  /-- The peer's close frame was observed. On a first close the echo was committed before this
  action when this side had not already committed a close. -/
  | peerClose (info : CloseInfo)
deriving Repr, BEq, DecidableEq

/-- Apply one decoded complete client frame.

A ping is observed and its pong enqueued automatically unless the outbound side is fenced; a
pong is observed; a close is validated against the client-sent close rules, recorded once, echoed
once when this side has not committed a close, and a repeated close produces no second echo. A
data frame is delivered through `Message.step` while neither side has closed, and validated
without delivery through `Message.advance` while the close handshake is in progress or ended, so
post-close data never reaches the application. -/
def stepFrame (config : Config) (state : State) (frame : Frame) :
    Except Failure (State × Action) :=
  match frame.opcode with
  | .ping =>
      let (_, state) := enqueuePong state frame.payload
      pure (state, .ping frame.payload)
  | .pong => pure (state, .pong frame.payload)
  | .close =>
      match Http.WebSocket.closeInfoFromClient frame with
      | .error error => throw (.frame error)
      | .ok info =>
          if state.peerClosed then
            pure (state, .continue)
          else
            pure (handlePeerClose state info, .peerClose info)
  | .text | .binary | .continuation =>
      if state.peerClosed || state.localClose || state.ended then
        match Message.advance config.bounds state.reassembly frame with
        | .error refusal => throw (Failure.ofMessageRefusal refusal)
        | .ok reassembly => pure ({ state with reassembly := reassembly }, .continue)
      else
        match Message.step config.bounds state.reassembly frame with
        | .error refusal => throw (Failure.ofMessageRefusal refusal)
        | .ok (reassembly, message?) =>
            let state := { state with reassembly := reassembly }
            match message? with
            | some (.text value) => pure (state, .deliverText value)
            | some (.binary value) => pure (state, .deliverBinary value)
            | some (.close _ _) => pure (state, .continue)
            | none => pure (state, .continue)

end ServerSession
end Http.WebSocket

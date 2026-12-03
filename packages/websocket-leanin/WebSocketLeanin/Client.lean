/-
  The RFC 6455 client over one taken-over `TransportLeanin` carrier.

  The upgrade is an ordinary HTTP exchange: the request carries `Upgrade: websocket`, the
  transport renders the generated `Connection: Upgrade`, and only a `101` whose accept, upgrade,
  and connection fields validate is accepted. `Stream.takeover?` then transfers the open carrier
  with the exact bytes already read after the head, which are this client's first frame input.

  Every read and write after the handoff is the `Takeover`'s, so the caller's `Controls` still
  own the read's stop token and relative bound. Frames are decoded by the shared
  `Http.WebSocket` codec; this module owns the message layer: fragmentation sequencing, a message
  bound and a fragment count — the latter also bounding empty fragments — judged from each frame's
  header before its payload is decoded or even awaited, reads accumulated as chunks and copied
  once, exactly one frame's length, when that frame is ready, UTF-8 validation over the joined
  text, ping-to-pong, and the close handshake.

  The module also exposes test-only seams, which are not supported public API and which no
  production path may call: `WebSocketLeanin.InternalTesting.clientFromTakeover` builds a client
  over a supplied `Takeover` after the same initialization `connect` performs, and
  `WebSocketLeanin.InternalTesting.finalizeUpgradeFailure` reports an upgrade refusal through the
  same finalizer `connect` uses, for a supplied `Stream`. A check uses them to drive the frame
  layer over a carrier it built, and to drive the refusal path with a stream whose close fails.
-/
import Http.Value
import Http.WebSocket.Frame
import Http.WebSocket.Handshake
import LeanIn.Net.WebSocket.Crypto
import Std.Sync.Mutex
import TransportLeanin
import WebSocketLeanin.Config
import WebSocketLeanin.Error

namespace WebSocketLeanin

open Http

/-- This package's carved error channel. -/
abbrev EA := LeanIn.Task.EAsync Error

/-- One application message or close observation. A close's `code` is the peer's wire code when
it sent one. -/
inductive Message where
  /-- A complete text message, already validated as UTF-8. -/
  | text (value : String)
  /-- A complete binary message. -/
  | binary (value : ByteArray)
  /-- The peer's close frame, with its status code and reason when present. -/
  | close (code : Option Nat) (reason : String)
deriving BEq

private structure State where
  /-- Bytes already read from the carrier that do not yet form one complete frame, in arrival
  order. A read appends its own chunk, and a complete frame is copied out of the front of the
  queue, so many small reads and coalesced frames cost one copy per frame instead of one growth
  copy per read. -/
  pending : Array ByteArray := #[]
  /-- The first chunk that still holds an unconsumed octet. Chunks before it have been consumed,
  and their slots are dropped when the queue is compacted. -/
  head : Nat := 0
  /-- How many octets of `pending[head]` have been consumed; later chunks are untouched. -/
  offset : Nat := 0
  /-- The total unconsumed octets in the queue, so a frame's completeness is judged without
  summing. -/
  pendingBytes : Nat := 0
  /-- A receive owns the admission bit. -/
  reading : Bool := false
  /-- The frame layer ended: this side has closed, the carrier has ended, or a failure ended the
  client. A failed carrier release still leaves this set, so no later read or write resumes
  protocol processing. -/
  ended : Bool := false
  /-- The carrier's release completed; a later `close` is a no-op. A failed release leaves this
  unset, so a later `close` retries it even though the frame layer has ended. -/
  closed : Bool := false
  /-- The peer's close frame was observed. -/
  peerClosed : Bool := false
  /-- The opcode of the fragmented message being collected, when one is. -/
  fragmented : Option Http.WebSocket.Opcode := none
  /-- The fragments collected so far, in arrival order. An empty fragment payload is not stored:
  it contributes no octet to the joined message. -/
  fragments : Array ByteArray := #[]
  /-- The total payload octets already collected for the fragmented message. -/
  fragmentBytes : Nat := 0
  /-- The data frames collected for the fragmented message, counting the initial non-final frame
  and every continuation including an empty one. -/
  fragmentCount : Nat := 0

/-- A WebSocket client over one taken-over HTTP carrier. -/
structure Client where
  private mk ::
  private takeover : TransportLeanin.Takeover
  private state : Std.Mutex State
  private maxMessage : Nat
  private maxFragments : Nat

/-! ## Small lifts and state transitions -/

private def liftIO {α : Type} (action : IO α) : EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- Run one carrier operation and keep its own typed constructor below `.transport`. -/
private def liftTransport {α : Type} (action : TransportLeanin.EA α) : EA α :=
  ⟨fun k ctx => action.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error cause => .error (.transport cause)) ctx') ctx⟩

private def readState (client : Client) : IO State := client.state.atomically do
  return (← get)

/-- Consume exactly `count` unconsumed octets, advancing `head` and `offset` past them. The
remaining chunks stay where they are, so consuming a frame never copies the queue's unconsumed
tail. A drained queue drops its descriptors, and a long queue is compacted only once at least half
its slots are dead, so dropping descriptors stays amortized linear in the chunks read. -/
private def consumePending (client : Client) (count : Nat) : IO Unit :=
  client.state.atomically do
    let state ← get
    let mut index := state.head
    let mut skip := state.offset
    let mut remaining := count
    while remaining > 0 && index < state.pending.size do
      let chunk := state.pending[index]!
      let available := chunk.size - skip
      if remaining < available then
        skip := skip + remaining
        remaining := 0
      else
        remaining := remaining - available
        index := index + 1
        skip := 0
    let pendingBytes := state.pendingBytes - count
    if index >= state.pending.size then
      set { state with pending := #[], head := 0, offset := 0, pendingBytes }
    else if index >= 32 && index * 2 >= state.pending.size then
      set { state with
        pending := state.pending.extract index state.pending.size
        head := 0
        offset := skip
        pendingBytes }
    else
      set { state with head := index, offset := skip, pendingBytes }

private def appendPending (client : Client) (bytes : ByteArray) : IO Unit :=
  client.state.atomically do
    let state ← get
    if bytes.isEmpty then
      pure ()
    else
      set { state with
        pending := state.pending.push bytes
        pendingBytes := state.pendingBytes + bytes.size }

private def setFragments (client : Client) (fragmented : Option Http.WebSocket.Opcode)
    (fragments : Array ByteArray) (total : Nat) (count : Nat) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with fragmented, fragments, fragmentBytes := total, fragmentCount := count }

/-- Record that the frame layer ended: this side closed, the carrier ended, or a failure ended
the client. -/
private def markEnded (client : Client) (peer : Bool) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with ended := true, peerClosed := state.peerClosed || peer }

/-- Record that the carrier's release completed. -/
private def markClosed (client : Client) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with ended := true, closed := true }

private def markFailed (client : Client) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with
      ended := true
      fragmented := none
      fragments := #[]
      fragmentBytes := 0
      fragmentCount := 0 }

private def admitRead (client : Client) : IO (Except Error Bool) :=
  client.state.atomically do
    let state ← get
    if state.ended then
      return .ok false
    if state.reading then
      return .error .busy
    set { state with reading := true }
    return .ok true

private def releaseRead (client : Client) : IO Unit :=
  client.state.atomically do
    let state ← get
    set { state with reading := false }

/-- Release the taken-over carrier, recording success. A release failure is returned as a value
so the caller can report it beside the failure that ended the operation; a transport failure
thrown by the release is returned the same way. The carrier's own close is retryable, so a
second `close` may reserve the release again. -/
private def releaseCarrier (client : Client) : EA (Option TransportLeanin.Error) := do
  let outcome ←
    try
      liftTransport (TransportLeanin.Takeover.close client.takeover)
    catch error =>
      pure (some (match error with
        | .transport cause => cause
        | other => .cleanupFailed (Error.toString other)))
  match outcome with
  | some cleanup => pure (some cleanup)
  | none => do
      liftIO (markClosed client)
      pure none

/-- The failure to report: `error` alone, or both causes when releasing the carrier also failed. -/
private def withCleanup (error : Error) (cleanup : Option TransportLeanin.Error) : Error :=
  match cleanup with
  | some cause => .cleanupFailed error cause
  | none => error

/-- Mark the client failed, release its carrier, and report the failure together with a failed
release rather than replacing either cause. -/
private def failWith {α : Type} (client : Client) (error : Error) : EA α := do
  liftIO (markFailed client)
  let cleanup ← releaseCarrier client
  throw (withCleanup error cleanup)

private def failProtocol {α : Type} (client : Client) (message : String) : EA α :=
  failWith client (.protocol message)

/-- The accumulated input chunks joined in one linear pass. Empty input is empty, and a single
chunk is returned as it is, so the common one-read exchange copies nothing here; input split
across many reads is copied once, when a whole frame is ready, rather than once per chunk. -/
private def joinChunks (chunks : Array ByteArray) : ByteArray :=
  if chunks.isEmpty then ByteArray.empty
  else if chunks.size == 1 then chunks[0]!
  else Id.run do
    let total := chunks.foldl (fun acc chunk => acc + chunk.size) 0
    let mut joined : Array UInt8 := Array.mkEmpty total
    for chunk in chunks do
      for i in [0:chunk.size] do
        joined := joined.push chunk[i]!
    return ByteArray.mk joined

/-- Copy the first `needed` unconsumed octets of the pending queue, or `none` while fewer have
arrived. The copy starts at the queue's active position and never exceeds the requested extent,
so a header is judged without copying a frame's payload or the queue's tail. -/
private def queuePrefix (state : State) (needed : Nat) : Option ByteArray := Id.run do
  let mut out : Array UInt8 := Array.mkEmpty needed
  let mut index := state.head
  let mut skip := state.offset
  while out.size < needed && index < state.pending.size do
    let chunk := state.pending[index]!
    index := index + 1
    let start := skip
    skip := 0
    let count := min (chunk.size - start) (needed - out.size)
    for i in [0:count] do
      out := out.push chunk[start + i]!
  return if out.size == needed then some (ByteArray.mk out) else none

/-- The header octets of the leading frame, once its length field is complete.

The header is the two fixed octets followed by the 2- or 8-octet extended length; the payload
starts after it. Decoding exactly this prefix with the shared codec applies every header rule —
the reserved bits, the opcode, the mask bit, control-frame fragmentation and length forms, and the
canonical length form — without slicing a payload, so a header can be judged while a complete
frame's payload has not arrived. -/
private def headerPrefix? (state : State) : Option ByteArray :=
  match queuePrefix state 2 with
  | none => none
  | some fixed =>
      let length7 := fixed.get! 1 &&& 0x7F
      if length7.toNat < 126 then
        some fixed
      else if length7.toNat == 126 then
        queuePrefix state 4
      else
        queuePrefix state 10

/-- A frame header the shared decoder accepted: its FIN bit, opcode, and announced payload
length. -/
private structure Announcement where
  fin : Bool
  opcode : Http.WebSocket.Opcode
  payloadLength : Nat

/-- The FIN bit, opcode, and announced payload length of a frame header. The header is validated
by `validatedAnnouncement?` before this is read, so these are the values the shared decoder
accepted. -/
private def announced? (header : ByteArray) : Option Announcement := Id.run do
  if header.size < 2 then
    return none
  let opcode ←
    match Http.WebSocket.Opcode.ofCode? (header.get! 0 &&& 0x0F) with
    | some opcode => pure opcode
    | none => return none
  let fin := (header.get! 0 &&& 0x80) != 0
  let length7 := header.get! 1 &&& 0x7F
  if length7.toNat < 126 then
    return some (Announcement.mk fin opcode length7.toNat)
  if length7.toNat == 126 then
    if header.size < 4 then
      return none
    return some (Announcement.mk fin opcode
      ((header.get! 2).toNat <<< 8 ||| (header.get! 3).toNat))
  if header.size < 10 then
    return none
  let mut length : Nat := 0
  for i in [0:8] do
    length := (length <<< 8) ||| (header.get! (2 + i)).toNat
  return some (Announcement.mk fin opcode length)

/-- The wire length of the leading frame once its header is complete. A server's frame is
unmasked, and a masked frame is refused by the header preflight before this is used, so the
header plus the announced payload is the frame's whole length. -/
private def frameWireLength? (header : ByteArray) : Option Nat :=
  match announced? header with
  | some announcement => some (header.size + announcement.payloadLength)
  | none => none

/-- The leading frame's exact octets, copied from the queue's active position once the queue holds
all of them. A frame contained in the active chunk is one slice of it; a frame spread over chunks
is copied once into a buffer of exactly its own length, never the whole queue. -/
private def frameBytes (state : State) (wireLength : Nat) : ByteArray :=
  if state.head < state.pending.size
      && state.pending[state.head]!.size - state.offset >= wireLength then
    (state.pending[state.head]!).extract state.offset (state.offset + wireLength)
  else Id.run do
    let mut out : Array UInt8 := Array.mkEmpty wireLength
    let mut index := state.head
    let mut skip := state.offset
    while out.size < wireLength && index < state.pending.size do
      let chunk := state.pending[index]!
      index := index + 1
      let start := skip
      skip := 0
      let count := min (chunk.size - start) (wireLength - out.size)
      for i in [0:count] do
        out := out.push chunk[start + i]!
    return ByteArray.mk out

/-- The leading frame's exact bytes once the accumulated input holds all of it. -/
private def readyFrame? (state : State) : Option ByteArray :=
  match headerPrefix? state with
  | none => none
  | some header =>
      match frameWireLength? header with
      | none => none
      | some wireLength =>
          if state.pendingBytes < wireLength then none
          else some (frameBytes state wireLength)

/-- Add one fragment payload to the collected array unless it is empty. An empty fragment still
counts against the fragment bound, but contributes no octet and needs no slot of its own. -/
private def retainFragment (fragments : Array ByteArray) (piece : ByteArray) :
    Array ByteArray :=
  if piece.size == 0 then fragments else fragments.push piece

/-- Refuse `payload` as a protocol failure unless it is valid UTF-8. A text message is validated
over its whole joined payload, so this runs once a text message is complete rather than on each
fragment. -/
private def validateText (client : Client) (payload : ByteArray) : EA Unit :=
  match String.fromUTF8? payload with
  | some _ => pure ()
  | none => failProtocol client "a text message is not valid UTF-8"

/-! ## Sending one client frame -/

private def describeFrameError : Http.WebSocket.FrameError → String
  | error => reprStr error

private def sendFrame (client : Client) (frame : Http.WebSocket.Frame) : EA Unit := do
  let state ← liftIO (readState client)
  if state.ended then
    throw (.transport (.receiveFailed "the websocket client is closed"))
  let mask ← liftIO (IO.getRandomBytes 4)
  let bytes ←
    match Http.WebSocket.encode mask frame with
    | .error error => failWith client (.protocol (describeFrameError error))
    | .ok bytes => pure bytes
  try
    liftTransport (TransportLeanin.Takeover.write client.takeover bytes)
  catch error =>
    liftIO (markFailed client)
    let cleanup ← releaseCarrier client
    throw (withCleanup error cleanup)

/-! ## Receiving and reassembly -/

/-- Validate header octets with the shared codec. The extent is the part of the header already
assembled; every rule those octets settle is refused here, and the uncertainty the codec still
has — the frame's payload — is left to the full decode. -/
private def validateHeaderOctets (client : Client) (state : State) (extent : Nat) : EA Unit := do
  match queuePrefix state extent with
  | some probe =>
      match Http.WebSocket.decode probe with
      | .error error => failProtocol client (describeFrameError error)
      | .ok _ => pure ()
  | none => pure ()

/-- Validate the leading frame's header with the shared codec and report what it announces. A
malformed header is refused before any bound is measured, so a protocol failure keeps precedence
over a bound failure. Only header octets are assembled and probed — the first octet alone, then
the two fixed octets with their length field — so no mask key or payload octet reaches the codec
and the announced length is judged before any of the frame's payload has arrived. A 7-bit length
of zero is the one header whose exact two octets are already a complete frame, so it is judged
from its first octet and its second octet's mask bit instead, keeping the whole-frame decode
behind the bound checks. -/
private def validatedAnnouncement? (client : Client) (state : State) :
    EA (Option Announcement) := do
  -- Judge whatever prefix of the header is already held, so a rule the leading octets settle is
  -- refused before a read waits for the rest of the header. The probe stops at the header's end:
  -- a complete short frame's payload must not be decoded here, or its payload octets would decide
  -- a protocol failure before the announced length is measured.
  match queuePrefix state 2 with
  | none =>
      if state.pendingBytes > 0 then
        validateHeaderOctets client state 1
  | some fixed =>
      let length7 := fixed.get! 1 &&& 0x7F
      if length7.toNat == 0 then do
        validateHeaderOctets client state 1
        if (fixed.get! 1 &&& 0x80) != 0 then
          failProtocol client (describeFrameError .maskedFrame)
      else
        let probeLength :=
          if length7.toNat < 126 then 2
          else if length7.toNat == 126 then min state.pendingBytes 4
          else min state.pendingBytes 10
        validateHeaderOctets client state probeLength
  match headerPrefix? state with
  | none => pure none
  | some header => pure (announced? header)

/-- Why the message layer refuses this data frame before it is decoded, or `none` when the frame
may be applied. A continuation needs a fragmented message, and a new data frame cannot interrupt
one; control frames interleave and are not part of a message's sequence. -/
private def sequenceRefusal? (state : State) (opcode : Http.WebSocket.Opcode) :
    Option String :=
  match opcode with
  | .text | .binary =>
      match state.fragmented with
      | some _ => some "a new data frame arrived during fragmentation"
      | none => none
  | .continuation =>
      match state.fragmented with
      | none => some "a continuation frame has no message"
      | some _ => none
  | .close | .ping | .pong => none

/-- Why a data frame's announced header cannot join the message being collected, judged from the
header alone: the byte bound first, then the fragment count, matching the order a full frame is
checked in. A frame starting a message is measured from zero; a continuation adds to the octets
and frames already collected, so empty continuations count too. A data frame that arrives inside
another fragmented message is a sequencing failure, not a bound one, and is not measured here. -/
private def boundRefusal? (client : Client) (state : State) (header : Announcement) :
    Option Error :=
  match header.opcode with
  | .continuation =>
      match state.fragmented with
      | none => none
      | some _ =>
          if state.fragmentBytes + header.payloadLength > client.maxMessage then
            some (.messageLimit client.maxMessage)
          else if state.fragmentCount + 1 > client.maxFragments then
            some (.fragmentLimit client.maxFragments)
          else none
  | .text | .binary =>
      if state.fragmented.isSome then
        none
      else if header.payloadLength > client.maxMessage then
        some (.messageLimit client.maxMessage)
      else if !header.fin && 1 > client.maxFragments then
        some (.fragmentLimit client.maxFragments)
      else none
  | .close | .ping | .pong => none

mutual

/-- Read one complete frame's worth of input, or return the message it completes.

The leading header is validated first and the announced data length and fragment count are
measured against what the message still allows — the configured message bound and frame count for
a new message, less what a fragmented message already holds — so an oversized or over-counted
frame is refused from its header, before the payload is decoded or even awaited. A frame that
breaks the message sequence stays a protocol failure rather than becoming a bound failure. -/
private partial def pump (client : Client) : EA (Option Message) := do
  let state ← liftIO (readState client)
  if state.ended then
    return none
  match ← validatedAnnouncement? client state with
  | some header => do
      match sequenceRefusal? state header.opcode with
      | some message => failProtocol client message
      | none =>
          match boundRefusal? client state header with
          | some error => failWith client error
          | none => pure ()
  | none => pure ()
  match readyFrame? state with
  | none => readMore client
  | some bytes =>
      match Http.WebSocket.decode bytes with
      | .error error => failProtocol client (describeFrameError error)
      | .ok (.complete frame _) => do
          liftIO (consumePending client bytes.size)
          handleFrame client state frame
      | .ok .incomplete => readMore client

/-- One carrier read. A clean end with no partial frame and no fragmented message closes the
carrier and reports end of stream; an end inside either is a typed transport failure. -/
private partial def readMore (client : Client) : EA (Option Message) := do
  let observed ←
    try
      liftTransport (TransportLeanin.Takeover.read? client.takeover)
    catch error =>
      liftIO (markFailed client)
      let cleanup ← releaseCarrier client
      throw (withCleanup error cleanup)
  match observed with
  | some bytes => do
      liftIO (appendPending client bytes)
      pump client
  | none => do
      let state ← liftIO (readState client)
      if state.fragmented.isSome || state.pendingBytes > 0 then
        failWith client (.transport (.receiveFailed "the carrier ended inside a message"))
      else do
        liftIO (markEnded client false)
        match ← releaseCarrier client with
        | some cause => throw (.transport cause)
        | none => pure none

private partial def handleFrame (client : Client) (state : State)
    (frame : Http.WebSocket.Frame) : EA (Option Message) := do
  match frame.opcode with
  | .ping =>
      sendFrame client { fin := true, opcode := .pong, payload := frame.payload }
      pump client
  | .pong => pump client
  | .close =>
      match Http.WebSocket.closeInfo frame with
      | .error error => failProtocol client (describeFrameError error)
      | .ok info => do
          -- Echo the close with no status: a received code such as 1010 is not a client-sendable
          -- wire code, and RFC 6455 accepts a close frame without a payload.
          sendFrame client { fin := true, opcode := .close, payload := ByteArray.empty }
          liftIO (markEnded client true)
          match ← releaseCarrier client with
          | some cause => throw (.transport cause)
          | none => pure (some (.close info.code info.reason))
  | .text =>
      match state.fragmented with
      | some _ => failProtocol client "a new data frame arrived during fragmentation"
      | none =>
          if frame.fin then
            if frame.payload.size > client.maxMessage then
              failWith client (.messageLimit client.maxMessage)
            else
              match String.fromUTF8? frame.payload with
              | some text => pure (some (.text text))
              | none => failProtocol client "a text message is not valid UTF-8"
          else
            if frame.payload.size > client.maxMessage then
              failWith client (.messageLimit client.maxMessage)
            else if 1 > client.maxFragments then
              failWith client (.fragmentLimit client.maxFragments)
            else do
              liftIO (setFragments client (some .text) (retainFragment #[] frame.payload)
                frame.payload.size 1)
              pump client
  | .binary =>
      match state.fragmented with
      | some _ => failProtocol client "a new data frame arrived during fragmentation"
      | none =>
          if frame.fin then
            if frame.payload.size > client.maxMessage then
              failWith client (.messageLimit client.maxMessage)
            else
              pure (some (.binary frame.payload))
          else
            if frame.payload.size > client.maxMessage then
              failWith client (.messageLimit client.maxMessage)
            else if 1 > client.maxFragments then
              failWith client (.fragmentLimit client.maxFragments)
            else do
              liftIO (setFragments client (some .binary) (retainFragment #[] frame.payload)
                frame.payload.size 1)
              pump client
  | .continuation =>
      match state.fragmented with
      | none => failProtocol client "a continuation frame has no message"
      | some opcode =>
          let total := state.fragmentBytes + frame.payload.size
          let count := state.fragmentCount + 1
          if total > client.maxMessage then
            failWith client (.messageLimit client.maxMessage)
          else if count > client.maxFragments then
            failWith client (.fragmentLimit client.maxFragments)
          else if frame.fin then
            let fragments := retainFragment state.fragments frame.payload
            let joined := joinChunks fragments
            liftIO (setFragments client none #[] 0 0)
            if opcode == .text then
              match String.fromUTF8? joined with
              | some text => pure (some (.text text))
              | none => failProtocol client "a text message is not valid UTF-8"
            else
              pure (some (.binary joined))
          else do
            liftIO (setFragments client (some opcode)
              (retainFragment state.fragments frame.payload) total count)
            pump client

end

/-! ## Closing -/

mutual

/-- Wait for the peer's answering close frame after this side has written its own. A data frame
that arrives while the connection is ending is not delivered, but it is validated as one received
normally — text is retained by fragment and its joined payload checked as UTF-8 — and still counts
against the same message and fragment bounds; a ping is still answered. Any malformed frame is a
protocol failure, and a missing close (end of carrier, transport failure, or expired bound) is
typed after the carrier is released. A frame's header is validated, and a data frame's announced
length and fragment count are measured against the accumulated message, before the payload is
decoded, so an over-counted or oversized frame is refused from its header rather than after a
copy, and a fragmented message's accounting resets once a completed message validates. -/
private partial def awaitClose (client : Client) : EA Unit := do
  let state ← liftIO (readState client)
  if state.ended then
    pure ()
  else do
    match ← validatedAnnouncement? client state with
    | some header => do
        if !header.opcode.isControl then
          match sequenceRefusal? state header.opcode with
          | some message => failProtocol client message
          | none =>
              match boundRefusal? client state header with
              | some error => failWith client error
              | none => pure ()
        else pure ()
    | none => pure ()
    match readyFrame? state with
    | none => readMoreClose client
    | some bytes =>
        match Http.WebSocket.decode bytes with
        | .error error => failProtocol client (describeFrameError error)
        | .ok (.complete frame _) => do
            liftIO (consumePending client bytes.size)
            match frame.opcode with
            | .close =>
                match Http.WebSocket.closeInfo frame with
                | .error error => failProtocol client (describeFrameError error)
                | .ok _ => do
                    liftIO (markEnded client true)
                    match ← releaseCarrier client with
                    | some cause => throw (.transport cause)
                    | none => pure ()
            | .ping => do
                sendFrame client { fin := true, opcode := .pong, payload := frame.payload }
                awaitClose client
            | .pong => awaitClose client
            | .text | .binary =>
                if frame.fin then do
                  if frame.opcode == .text then
                    validateText client frame.payload
                  liftIO (setFragments client none #[] 0 0)
                  awaitClose client
                else do
                  let fragments :=
                    if frame.opcode == .text then retainFragment #[] frame.payload
                    else #[]
                  liftIO (setFragments client (some frame.opcode) fragments
                    frame.payload.size 1)
                  awaitClose client
            | .continuation =>
                let total := state.fragmentBytes + frame.payload.size
                let count := state.fragmentCount + 1
                match state.fragmented with
                | some .text =>
                    if frame.fin then do
                      validateText client (joinChunks
                        (retainFragment state.fragments frame.payload))
                      liftIO (setFragments client none #[] 0 0)
                      awaitClose client
                    else do
                      liftIO (setFragments client (some .text)
                        (retainFragment state.fragments frame.payload) total count)
                      awaitClose client
                | some opcode =>
                    if frame.fin then do
                      liftIO (setFragments client none #[] 0 0)
                      awaitClose client
                    else do
                      liftIO (setFragments client (some opcode) state.fragments total count)
                      awaitClose client
                | none => failProtocol client "a continuation frame has no message"
        | .ok .incomplete => readMoreClose client

/-- One carrier read while waiting for the peer's close. End of carrier before the close frame is
a typed protocol failure, because the handshake the caller asked for did not complete. -/
private partial def readMoreClose (client : Client) : EA Unit := do
  let observed ←
    try
      liftTransport (TransportLeanin.Takeover.read? client.takeover)
    catch error =>
      liftIO (markFailed client)
      let cleanup ← releaseCarrier client
      throw (withCleanup error cleanup)
  match observed with
  | some bytes => do
      liftIO (appendPending client bytes)
      awaitClose client
  | none => failProtocol client "the carrier ended without the peer's close frame"

end

/-! ## The public client -/

private def describeHandshakeError : Http.WebSocket.Handshake.HandshakeError → String
  | error => reprStr error

private def transportUrl? (url : Url) : Except String Url :=
  match url.scheme.toLower with
  | "ws" => .ok { url with scheme := "http" }
  | "wss" => .ok { url with scheme := "https" }
  | other => .error s!"unsupported websocket scheme: {other}"

private def upgradeHeaders? (key : String) (protocol : Option String) :
    Except String (Array Header) := do
  let upgrade ←
    match Header.of? "Upgrade" "websocket" with
    | .ok header => pure header
    | .error error => throw s!"invalid Upgrade header: {reprStr error}"
  let connection ←
    match Header.of? "Sec-WebSocket-Key" key with
    | .ok header => pure header
    | .error error => throw s!"invalid Sec-WebSocket-Key header: {reprStr error}"
  let version ←
    match Header.of? "Sec-WebSocket-Version" "13" with
    | .ok header => pure header
    | .error error => throw s!"invalid Sec-WebSocket-Version header: {reprStr error}"
  let mut headers := #[upgrade, connection, version]
  match protocol with
  | some selected =>
      let header ←
        match Header.of? "Sec-WebSocket-Protocol" selected with
        | .ok header => pure header
        | .error error => throw s!"invalid Sec-WebSocket-Protocol header: {reprStr error}"
      headers := headers.push header
  | none => pure ()
  return headers

/-- Release a stream's carrier, returning a release failure as a value so it can be reported
beside the protocol failure that ended the upgrade. A transport failure thrown by the release is
returned the same way. -/
private def releaseStream (stream : TransportLeanin.Stream) :
    EA (Option TransportLeanin.Error) := do
  try
    liftTransport (TransportLeanin.Stream.close stream)
    pure none
  catch error =>
    pure (some (match error with
      | .transport cause => cause
      | other => .cleanupFailed (Error.toString other)))

/-- Release a stream that will not be handed over and report `error` beside any release failure,
keeping both causes. Every upgrade refusal after the stream exists ends here, so one release path
decides what a refusal reports. -/
private def failUpgrade {α : Type} (stream : TransportLeanin.Stream) (error : Error) : EA α := do
  let cleanup ← releaseStream stream
  throw (withCleanup error cleanup)

/-- Build a client over a taken-over carrier: its prefetched bytes are the initial pending input,
and the configured message and fragment limits apply. This is the one construction path `connect`
and the test seam share. -/
private def fromTakeover (takeover : TransportLeanin.Takeover) (config : Config) : EA Client := do
  let state ← liftIO (Std.Mutex.new ({
    pending := if takeover.prefetched.isEmpty then #[] else #[takeover.prefetched]
    head := 0
    offset := 0
    pendingBytes := takeover.prefetched.size } : State))
  pure ⟨takeover, state, config.maxMessageBytes, config.maxMessageFragments⟩

/-- Connect to `url`, complete a validated upgrade, and take over its carrier.

`url` must name `ws` or `wss`; those map to the carrier's `http` and verified `https`. The
handshake key is 16 random octets encoded with the shared base64; the caller's subprotocol, when
present, is offered and must be echoed exactly. A failed status or field validation, and a
response that does not hand over its carrier, release the carrier before the typed protocol error
is reported. -/
def connect (config : Config) (url : String) (controls : TransportLeanin.Controls) :
    EA Client := do
  let parsed ←
    match Url.parse? url with
    | some parsed => pure parsed
    | none => throw (.protocol s!"invalid websocket URL: {url}")
  let transportUrl ←
    match transportUrl? parsed with
    | .ok transportUrl => pure transportUrl
    | .error message => throw (.protocol message)
  let nonce ← liftIO (IO.getRandomBytes 16)
  let key := LeanIn.Net.WebSocket.Crypto.base64 nonce
  let headers ←
    match upgradeHeaders? key config.subprotocol with
    | .ok headers => pure headers
    | .error message => throw (.protocol message)
  let request : Request := { method := .get, url := transportUrl, headers }
  let stream ← liftTransport (TransportLeanin.openStream config.transport request controls)
  let response : Response := {
    version := stream.response.version,
    status := stream.response.status,
    headers := stream.response.headers }
  match Http.WebSocket.Handshake.validateResponse key config.subprotocol response with
  | .error error =>
      failUpgrade stream (.protocol (describeHandshakeError error))
  | .ok () => pure ()
  match ← liftTransport (TransportLeanin.Stream.takeover? stream) with
  | some takeover => fromTakeover takeover config
  | none =>
      failUpgrade stream (.protocol "the upgrade response did not hand over its carrier")

/-- Send one text message as a single masked text frame. -/
def sendText (client : Client) (value : String) : EA Unit :=
  sendFrame client { fin := true, opcode := .text, payload := value.toUTF8 }

/-- Send one binary message as a single masked binary frame, byte for byte. -/
def sendBinary (client : Client) (value : ByteArray) : EA Unit :=
  sendFrame client { fin := true, opcode := .binary, payload := value }

/-- Receive one message, answering a ping with a pong and sequencing fragments under the bound.

`none` means the carrier has ended or the client has already closed; a closed client does not
re-enter the admission. A second concurrent receive is `.busy` and leaves the carrier to the
first. A protocol, bound, or transport failure closes the carrier and is reported once. -/
def receive? (client : Client) : EA (Option Message) := do
  match ← liftIO (admitRead client) with
  | .error .busy => throw .busy
  | .error error => throw error
  | .ok false => pure none
  | .ok true =>
      try
        let message ← pump client
        liftIO (releaseRead client)
        pure message
      catch error =>
        liftIO (releaseRead client)
        throw error

/-- Close the client: send a close frame, await the peer's answering close frame under the
caller's controls, and release the carrier. The wait is the ordinary cancelable carrier read, so
a set stop and an expired relative bound are typed and release the carrier. A peer that ends the
carrier without a close frame is a typed protocol failure. Idempotent once the carrier is
released, and a no-op after the peer's close frame has already released it; a peer-initiated close
is echoed exactly once by `receive?`, never again here. A failed carrier release is reported as a
typed transport failure and leaves the close retryable: the client stays non-resumable, and a
later `close` retries only the release. A reason without a code, a code outside the client-sendable
wire set, and a reason over the control-frame size are protocol refusals. -/
def close (client : Client) (code : Option Nat := some 1000) (reason : String := "") :
    EA Unit := do
  let state ← liftIO (readState client)
  if state.closed then
    pure ()
  else if state.ended then do
    -- The handshake already ended and its release failed; retry only the release.
    match ← releaseCarrier client with
    | some cause => throw (.transport cause)
    | none => pure ()
  else
    match ← liftIO (admitRead client) with
    | .error .busy => throw .busy
    | .error error => throw error
    | .ok false => pure ()
    | .ok true =>
        try
          let frame ←
            match Http.WebSocket.closeFrame code reason with
            | .ok frame => pure frame
            | .error error =>
                failWith client (.protocol (describeFrameError error))
          let mask ← liftIO (IO.getRandomBytes 4)
          let bytes ←
            match Http.WebSocket.encode mask frame with
            | .error error => failWith client (.protocol (describeFrameError error))
            | .ok bytes => pure bytes
          try
            liftTransport (TransportLeanin.Takeover.write client.takeover bytes)
          catch error =>
            liftIO (markFailed client)
            let cleanup ← releaseCarrier client
            throw (withCleanup error cleanup)
          awaitClose client
          liftIO (releaseRead client)
        catch error =>
          liftIO (releaseRead client)
          throw error

/-! ## The injection seam -/

namespace InternalTesting

/-- Build a client over an already taken-over carrier. This is a test-only seam: it exists so a
check can drive the frame layer over a `Takeover` it built itself, it is not supported public API,
and no production path may call it. Initialization is exactly `connect`'s: the takeover's
prefetched bytes are the initial pending input, and the configured message and fragment limits
apply. -/
def clientFromTakeover (takeover : TransportLeanin.Takeover) (config : Config) : EA Client :=
  fromTakeover takeover config

/-- Report a refused upgrade through the same finalizer `connect` uses, releasing the supplied
stream and preserving both the primary refusal and any cleanup failure. This is a test-only seam:
it exists so a check can drive the refusal path with a `Stream` whose close fails, it is not
supported public API, and no production path may call it. It returns no client. -/
def finalizeUpgradeFailure (stream : TransportLeanin.Stream) (error : Error) : EA Unit :=
  failUpgrade stream error

end InternalTesting

end WebSocketLeanin

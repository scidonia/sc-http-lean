/-
  The RFC 6455 message layer shared by the WebSocket clients.

  This module is pure: no `IO`, no `LeanIn`, and no `Std.Async`. It owns the two pieces every
  client repeats otherwise. `Pending` accumulates the bytes a carrier read returned and reports
  when the leading frame is complete; `announcement?` validates the header octets the codec can
  already judge and reports the FIN bit, opcode and announced payload length of the leading frame,
  so a client can refuse an over-bound frame from its header before any payload arrives or is
  awaited. `Reassembly` owns fragments; `step` applies one complete data frame, validates the
  joined text as UTF-8 and returns a message when one completes, while `advance` applies a data
  frame that arrives during the close handshake, where a completed message is validated but not
  delivered.

  `boundRefusal?` and `sequenceRefusal?` are exposed because both clients check them before they
  await a payload: a bound is a refusal of the header, and a sequencing violation stays a protocol
  failure rather than becoming a bound failure. A client maps the typed `Refusal` onto its own
  error channel; this module names no carrier and performs no effect.

  Fragments are stored as the chunks they arrived in and joined once, when the completed message
  is materialised. An empty fragment contributes no octet and takes no slot, but it still counts
  against the fragment bound: the count, not the payload total, is what bounds the frames a peer
  can make a client process.
-/
import Http.WebSocket.Frame

namespace Http.WebSocket

/-- One application message or close observation. A close's `code` is the peer's wire code when it
sent one. -/
inductive Message where
  /-- A complete text message, already validated as UTF-8. -/
  | text (value : String)
  /-- A complete binary message. -/
  | binary (value : ByteArray)
  /-- The peer's close frame, with its status code and reason when present. -/
  | close (code : Option Nat) (reason : String)
deriving BEq

namespace Message

/-- The bounds one message is held to. -/
structure Bounds where
  /-- The largest reassembled data message a client accepts. A frame that announces more than
  this, and a fragmented message whose fragments together exceed it, are refused from the header
  before the bytes are retained. -/
  maxMessageBytes : Nat := 1048576
  /-- The most data fragments one fragmented message may carry, counting the initial non-final
  frame and every continuation frame, including an empty one. -/
  maxMessageFragments : Nat := 65536
deriving Repr, BEq

/-- Why the message layer refused a frame or a completed message. The clients map these onto
their own error channel; the class is preserved so a bound refusal never becomes a protocol
failure or the other way around. -/
inductive Refusal where
  /-- The peer's frame or its place in the message sequence broke RFC 6455. -/
  | protocol (message : String)
  /-- A message passed the byte bound; `bound` is that bound. -/
  | messageLimit (bound : Nat)
  /-- A fragmented message passed the fragment-count bound; `bound` is that count. -/
  | fragmentLimit (bound : Nat)
deriving Repr, BEq

/-- A frame header the shared decoder accepted: its FIN bit, opcode and announced payload length.
The header is validated by `Pending.announcement?` before this is read. -/
structure Announcement where
  /-- The FIN bit: whether this is the last (or only) fragment of a message. -/
  fin : Bool
  /-- The frame opcode. -/
  opcode : Http.WebSocket.Opcode
  /-- The announced payload length, in octets. -/
  payloadLength : Nat
deriving Repr, BEq

/-- The fragmented message being collected. -/
structure Reassembly where
  /-- The opcode of the fragmented message being collected, when one is. -/
  fragmented : Option Http.WebSocket.Opcode := none
  /-- The fragments collected so far, in arrival order. An empty fragment payload is not stored:
  it contributes no octet to the joined message. -/
  fragments : Array ByteArray := #[]
  /-- The total payload octets already collected for the fragmented message. -/
  bytes : Nat := 0
  /-- The data frames collected for the fragmented message, counting the initial non-final frame
  and every continuation including an empty one. -/
  count : Nat := 0
deriving BEq

/-- The empty reassembly: no message is being collected. -/
def Reassembly.empty : Reassembly := {}

/-- Add one fragment payload to the collected array unless it is empty. An empty fragment still
counts against the fragment bound, but contributes no octet and needs no slot of its own. -/
private def retainFragment (fragments : Array ByteArray) (piece : ByteArray) :
    Array ByteArray :=
  if piece.size == 0 then fragments else fragments.push piece

/-- The accumulated fragments joined in one linear pass. Empty input is empty, and a single
fragment is returned as it is, so a message that arrived in one frame copies nothing here; a
message split across many frames is copied once, when it completes. -/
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

/-- Validate a text payload as UTF-8. A text message is validated over its whole joined payload,
so this runs once a text message is complete rather than on each fragment, because a fragment
boundary may fall inside a code point. -/
private def textOf (payload : ByteArray) : Except Refusal String :=
  match String.fromUTF8? payload with
  | some value => pure value
  | none => throw (.protocol "a text message is not valid UTF-8")

/-- Why the message layer refuses this data frame's place in the sequence, or `none` when the
frame may be applied. A continuation needs a fragmented message, and a new data frame cannot
interrupt one; control frames interleave and are not part of a message's sequence. -/
def sequenceRefusal? (reassembly : Reassembly) (opcode : Http.WebSocket.Opcode) : Option String :=
  match opcode with
  | .text | .binary =>
      match reassembly.fragmented with
      | some _ => some "a new data frame arrived during fragmentation"
      | none => none
  | .continuation =>
      match reassembly.fragmented with
      | none => some "a continuation frame has no message"
      | some _ => none
  | .close | .ping | .pong => none

/-- Why a data frame's announced header cannot join the message being collected, judged from the
header alone: the byte bound first, then the fragment count, matching the order a full frame is
checked in. A frame starting a message is measured from zero; a continuation adds to the octets
and frames already collected, so empty continuations count too. A data frame that arrives inside
another fragmented message is a sequencing failure, not a bound one, and is not measured here. -/
def boundRefusal? (bounds : Bounds) (reassembly : Reassembly)
    (announcement : Announcement) : Option Refusal :=
  match announcement.opcode with
  | .continuation =>
      match reassembly.fragmented with
      | none => none
      | some _ =>
          if reassembly.bytes + announcement.payloadLength > bounds.maxMessageBytes then
            some (.messageLimit bounds.maxMessageBytes)
          else if reassembly.count + 1 > bounds.maxMessageFragments then
            some (.fragmentLimit bounds.maxMessageFragments)
          else none
  | .text | .binary =>
      if reassembly.fragmented.isSome then
        none
      else if announcement.payloadLength > bounds.maxMessageBytes then
        some (.messageLimit bounds.maxMessageBytes)
      else if !announcement.fin && 1 > bounds.maxMessageFragments then
        some (.fragmentLimit bounds.maxMessageFragments)
      else none
  | .close | .ping | .pong => none

/-- The sequencing and bound checks a data frame passes before it is applied. -/
private def checkDataFrame (bounds : Bounds) (reassembly : Reassembly)
    (frame : Http.WebSocket.Frame) : Except Refusal Unit := do
  match sequenceRefusal? reassembly frame.opcode with
  | some message => throw (.protocol message)
  | none => pure ()
  let announcement : Announcement :=
    { fin := frame.fin, opcode := frame.opcode, payloadLength := frame.payload.size }
  match boundRefusal? bounds reassembly announcement with
  | some refusal => throw refusal
  | none => pure ()

/-- Apply one complete data frame and report the reassembly that replaces the caller's.

A completed message is materialised: a fragmented text message's fragments are joined and the
joined payload validated as UTF-8, and a fragmented binary message's fragments are joined byte for
byte. An incomplete frame updates the collected fragments and returns `none`. A control frame is
not an application message; a caller that reached this function with one has a sequencing defect,
which is reported as a protocol refusal rather than silently ignored.

The declared values are checked here as well as from the header, so this function is safe to call
on any decoded data frame: a bound refusal is the same `Refusal` the header check reports. -/
def step (bounds : Bounds) (reassembly : Reassembly) (frame : Http.WebSocket.Frame) :
    Except Refusal (Reassembly × Option Http.WebSocket.Message) := do
  checkDataFrame bounds reassembly frame
  match frame.opcode with
  | .text =>
      if frame.fin then
        let text ← textOf frame.payload
        pure (Reassembly.empty, some (.text text))
      else
        pure ({ fragmented := some .text,
                fragments := retainFragment #[] frame.payload,
                bytes := frame.payload.size,
                count := 1 }, none)
  | .binary =>
      if frame.fin then
        pure (Reassembly.empty, some (.binary frame.payload))
      else
        pure ({ fragmented := some .binary,
                fragments := retainFragment #[] frame.payload,
                bytes := frame.payload.size,
                count := 1 }, none)
  | .continuation =>
      match reassembly.fragmented with
      | none => throw (.protocol "a continuation frame has no message")
      | some opcode =>
          if frame.fin then
            let fragments := retainFragment reassembly.fragments frame.payload
            if opcode == .text then
              let text ← textOf (joinChunks fragments)
              pure (Reassembly.empty, some (.text text))
            else
              pure (Reassembly.empty, some (.binary (joinChunks fragments)))
          else
            pure ({ fragmented := some opcode,
                    fragments := retainFragment reassembly.fragments frame.payload,
                    bytes := reassembly.bytes + frame.payload.size,
                    count := reassembly.count + 1 }, none)
  | .close | .ping | .pong =>
      throw (.protocol "a control frame is not an application message")

/-- Apply one complete data frame that arrives while a close handshake is running: the frame is
validated under the same sequencing, bound and UTF-8 rules, but a completed message is not
delivered. A completed binary message is not joined, because nothing will read it; a completed
text message is still joined and validated, because RFC 6455 makes UTF-8 validity part of the
message's acceptance rather than of its delivery. -/
def advance (bounds : Bounds) (reassembly : Reassembly) (frame : Http.WebSocket.Frame) :
    Except Refusal Reassembly := do
  checkDataFrame bounds reassembly frame
  match frame.opcode with
  | .text =>
      if frame.fin then do
        let _ ← textOf frame.payload
        pure Reassembly.empty
      else
        pure { fragmented := some .text,
                fragments := retainFragment #[] frame.payload,
                bytes := frame.payload.size,
                count := 1 }
  | .binary =>
      if frame.fin then pure Reassembly.empty
      else
        pure { fragmented := some .binary,
                fragments := #[],
                bytes := frame.payload.size,
                count := 1 }
  | .continuation =>
      match reassembly.fragmented with
      | none => throw (.protocol "a continuation frame has no message")
      | some opcode =>
          let total := reassembly.bytes + frame.payload.size
          let count := reassembly.count + 1
          if frame.fin then do
            if opcode == .text then
              let _ ← textOf (joinChunks (retainFragment reassembly.fragments frame.payload))
            pure Reassembly.empty
          else if opcode == .text then
            pure { fragmented := some .text,
                    fragments := retainFragment reassembly.fragments frame.payload,
                    bytes := total,
                    count }
          else
            pure { fragmented := some opcode,
                    fragments := reassembly.fragments,
                    bytes := total,
                    count }
  | .close | .ping | .pong =>
      throw (.protocol "a control frame is not an application message")

/-! ## Input accumulation -/

/-- Bytes already read from the carrier that do not yet form one complete frame, in arrival
order. `chunks` holds the read results, `head` and `offset` mark the first unconsumed octet, and
`bytes` is the total unconsumed octet count so a frame's completeness is judged without summing.
A read appends its own chunk, and a complete frame is copied out of the front of the queue, so
many small reads and coalesced frames cost one copy per frame instead of one growth copy per
read. -/
structure Pending where
  /-- The read results, in arrival order. -/
  chunks : Array ByteArray := #[]
  /-- The first chunk that still holds an unconsumed octet. -/
  head : Nat := 0
  /-- How many octets of `chunks[head]` have been consumed; later chunks are untouched. -/
  offset : Nat := 0
  /-- The total unconsumed octets in the queue. -/
  bytes : Nat := 0
deriving BEq

/-- The empty queue. -/
def Pending.empty : Pending := {}

namespace Pending

/-- Append one carrier read's bytes. An empty read changes nothing. -/
def append (pending : Pending) (bytes : ByteArray) : Pending :=
  if bytes.isEmpty then pending
  else
    { pending with
      chunks := pending.chunks.push bytes,
      bytes := pending.bytes + bytes.size }

/-- Consume exactly `count` unconsumed octets, advancing `head` and `offset` past them. The
remaining chunks stay where they are, so consuming a frame never copies the queue's unconsumed
tail. A drained queue drops its descriptors, and a long queue is compacted only once at least half
its slots are dead, so dropping descriptors stays amortized linear in the chunks read. -/
def consume (pending : Pending) (count : Nat) : Pending := Id.run do
  let mut index := pending.head
  let mut skip := pending.offset
  let mut remaining := count
  while remaining > 0 && index < pending.chunks.size do
    let chunk := pending.chunks[index]!
    let available := chunk.size - skip
    if remaining < available then
      skip := skip + remaining
      remaining := 0
    else
      remaining := remaining - available
      index := index + 1
      skip := 0
  let bytes := pending.bytes - count
  if index >= pending.chunks.size then
    return { chunks := #[], head := 0, offset := 0, bytes }
  else if index >= 32 && index * 2 >= pending.chunks.size then
    return { chunks := pending.chunks.extract index pending.chunks.size,
             head := 0,
             offset := skip,
             bytes }
  else
    return { pending with head := index, offset := skip, bytes }

/-- Copy the first `needed` unconsumed octets of the queue, or `none` while fewer have arrived.
The copy starts at the queue's active position and never exceeds the requested extent, so a
header is judged without copying a frame's payload or the queue's tail. -/
def prefix? (pending : Pending) (needed : Nat) : Option ByteArray := Id.run do
  let mut out : Array UInt8 := Array.mkEmpty needed
  let mut index := pending.head
  let mut skip := pending.offset
  while out.size < needed && index < pending.chunks.size do
    let chunk := pending.chunks[index]!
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
private def headerPrefix? (pending : Pending) : Option ByteArray :=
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

/-- The FIN bit, opcode and announced payload length of a frame header. The header is validated
by `announcement?` before this is read, so these are the values the shared decoder accepted. -/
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
private def frameBytes (pending : Pending) (wireLength : Nat) : ByteArray :=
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

/-- The leading frame's exact bytes once the accumulated input holds all of it. -/
def readyFrame? (pending : Pending) : Option ByteArray :=
  match headerPrefix? pending with
  | none => none
  | some header =>
      match frameWireLength? header with
      | none => none
      | some wireLength =>
          if pending.bytes < wireLength then none
          else some (frameBytes pending wireLength)

/-- Validate header octets with the shared codec. The extent is the part of the header already
assembled; every rule those octets settle is refused here, and the uncertainty the codec still
has — the frame's payload — is left to the full decode. -/
private def validateHeaderOctets (pending : Pending) (extent : Nat) :
    Except Http.WebSocket.FrameError Unit := do
  match pending.prefix? extent with
  | some probe =>
      match Http.WebSocket.decode probe with
      | .error error => throw error
      | .ok _ => pure ()
  | none => pure ()

/-- Validate the leading frame's header with the shared codec and report what it announces. A
malformed header is refused before any bound is measured, so a protocol failure keeps precedence
over a bound failure. Only header octets are assembled and probed — the first octet alone, then
the two fixed octets with their length field — so no mask key or payload octet reaches the codec
and the announced length is judged before any of the frame's payload has arrived. A 7-bit length
of zero is the one header whose exact two octets are already a complete frame, so it is judged
from its first octet and its second octet's mask bit instead, keeping the whole-frame decode
behind the bound checks. `none` means the header is not complete yet. -/
def announcement? (pending : Pending) : Except Http.WebSocket.FrameError (Option Announcement) := do
  match pending.prefix? 2 with
  | none =>
      if pending.bytes > 0 then
        validateHeaderOctets pending 1
  | some fixed =>
      let length7 := fixed.get! 1 &&& 0x7F
      if length7.toNat == 0 then do
        validateHeaderOctets pending 1
        if (fixed.get! 1 &&& 0x80) != 0 then
          throw .maskedFrame
      else
        let probeLength :=
          if length7.toNat < 126 then 2
          else if length7.toNat == 126 then min pending.bytes 4
          else min pending.bytes 10
        validateHeaderOctets pending probeLength
  match headerPrefix? pending with
  | none => pure none
  | some header => pure (announced? header)

end Pending

end Message

end Http.WebSocket

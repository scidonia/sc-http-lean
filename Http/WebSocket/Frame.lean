/-
  RFC 6455 frames, both directions.

  A frame is a pure value: the FIN bit, an opcode, and the payload octets. The mask is not part
  of the value: it is a property of the direction, not of a frame. A client masks every frame it
  sends, so `encode` takes the caller's key and always sets the mask bit; the key must be four
  octets, and RFC 6455 §5.3 requires it to be fresh and unpredictable for every frame. This
  module generates nothing: drawing the key is the caller's job, and the encoder uses exactly the
  four octets it is given. A server must not mask the frames it sends (RFC 6455 §5.1), so
  `encodeServer` takes no key and clears the mask bit.

  Decoding is directional. `decode` is the client's receive direction: a server must not mask, so
  it refuses any masked input with `FrameError.maskedFrame`. `decodeClient` is the server's
  receive direction: a client must mask, so it requires the mask bit, reads the four-octet key,
  and unmasks each payload octet with the key octet at the same payload-relative position modulo
  four before returning the frame; an unmasked input is `FrameError.unmaskedFrame`.

  Fragmentation is represented exactly as the wire represents it: a first fragment has FIN clear
  and the data opcode, a middle fragment has FIN clear and the continuation opcode, and the last
  fragment has FIN set and the continuation opcode. This codec is stateless and frame-local. It
  does not check that a continuation frame follows a first fragment, does not join fragments, and
  does not reject a new data frame inside a fragmented message; that sequencing belongs to the
  message layer that reads the frames.

  The payload length forms are the canonical ones: 7 bits for 0 through 125, the 16-bit form for
  126 through 65535, and the 64-bit form for 65536 and above. RFC 6455 §5.2 requires the minimal
  form, so decoding refuses a longer form that announces a length a shorter form could carry. The
  64-bit form's most significant bit must be clear. No arbitrary payload bound is imposed here;
  the decoder compares the announced length with the bytes it actually holds before it slices,
  so a truncated frame is `DecodeResult.incomplete` rather than an allocation.

  Control frames are never fragmented and carry at most 125 octets, so a control opcode with FIN
  clear, or with a 16- or 64-bit length form, is refused. A close frame's payload is either empty
  or a two-octet status code followed by a UTF-8 reason (RFC 6455 §5.5.1): a one-octet payload,
  a status code outside the accepted set, and a reason that is not valid UTF-8 are all refused.
  A client-sent close may carry 1000 through 1003, 1007 through 1014, or 3000 through 4999;
  reserved 1004, 1005, 1006, and 1015, the unassigned 1016 through 2999, and values outside
  1000–4999 are refused. A server-sent close accepts that set less 1010, which RFC 6455 §7.4.1
  defines for a client and not for a server. The set belongs to the sending direction: `closeFrame`
  and `encode`, which write a client frame, and `decodeClient` and `closeInfoFromClient`, which
  read one, accept 1010; `encodeServer`, which writes a server frame, and `decode` and
  `closeInfo`, which read one, refuse it. A text message's payload is not UTF-8 validated at
  this level, because a fragment boundary may fall inside a code point; the message layer checks
  the joined text.

  Every refusal is a constructor of `FrameError`. There is no fallback parsing and no plausible
  default: a frame this codec cannot read exactly is either not yet complete (`incomplete`) or a
  typed error.
-/

/-- A readable rendering of a byte array's octets, so pure values that carry payload bytes can
derive `Repr`. -/
instance : Repr ByteArray where
  reprPrec bytes _ := reprStr bytes.toList

namespace Http.WebSocket

/-! ## Opcodes -/

/-- A frame opcode (RFC 6455 §5.2). The reserved data and control opcodes have no constructor:
they are refused when decoding, and no caller can present one for encoding. -/
inductive Opcode where
  | continuation
  | text
  | binary
  | close
  | ping
  | pong
deriving Repr, BEq, DecidableEq

namespace Opcode

/-- The four-bit opcode value as it appears in the first frame octet. -/
def toCode : Opcode → UInt8
  | .continuation => 0x0
  | .text => 0x1
  | .binary => 0x2
  | .close => 0x8
  | .ping => 0x9
  | .pong => 0xA

/-- The opcode a four-bit value denotes, or `none` for a reserved opcode. -/
def ofCode? (code : UInt8) : Option Opcode :=
  if code == 0x0 then some .continuation
  else if code == 0x1 then some .text
  else if code == 0x2 then some .binary
  else if code == 0x8 then some .close
  else if code == 0x9 then some .ping
  else if code == 0xA then some .pong
  else none

/-- Whether the opcode is a control opcode. Control frames are never fragmented and carry at
most 125 payload octets (RFC 6455 §5.5). -/
def isControl : Opcode → Bool
  | .close | .ping | .pong => true
  | .continuation | .text | .binary => false

end Opcode

/-! ## Frame values -/

/-- One RFC 6455 frame.

`fin` is the FIN bit. A first fragment has `fin = false` and the data opcode (`text` or `binary`),
a middle fragment has `fin = false` and `continuation`, and the last fragment has `fin = true` and
`continuation`. A message layer groups them; this value does not. `payload` is the unmasked
payload octets, which for a close frame are the validated status code and reason bytes. -/
structure Frame where
  /-- The FIN bit: whether this is the last (or only) fragment of a message. -/
  fin : Bool
  /-- The frame opcode. -/
  opcode : Opcode
  /-- The unmasked payload octets. For a close frame, `encode`, `encodeServer`, `decode` and
  `decodeClient` hold these to the close payload rules, and `closeInfo` and `closeInfoFromClient`
  interpret them. -/
  payload : ByteArray
deriving BEq, DecidableEq

/-! ## Typed refusals -/

/-- Which extended length form a frame used. The decoder refuses a form that is not the minimal
one for the announced length. -/
inductive LengthForm where
  /-- The 16-bit extended length form. -/
  | extended16
  /-- The 64-bit extended length form. -/
  | extended64
deriving Repr, BEq, DecidableEq

/-- Why a frame cannot be encoded or decoded as RFC 6455 requires. -/
inductive FrameError where
  /-- A client mask key is not exactly four octets. -/
  | invalidMaskKey (size : Nat)
  /-- A payload is longer than a 64-bit length field with its most significant bit clear can
  announce (2^63 - 1 octets). -/
  | payloadTooLarge (limit : Nat)
  /-- A reserved (RSV) bit is set and no extension has claimed it. No extension is negotiated by
  this codec. -/
  | reservedBits (bits : UInt8)
  /-- The opcode is reserved. RFC 6455 §5.2 reserves `0x3`–`0x7` and `0xB`–`0xF`. -/
  | reservedOpcode (code : UInt8)
  /-- A frame received from the server has the mask bit set. RFC 6455 §5.1: a server must not
  mask, and a client must fail the connection when it detects a masked frame. -/
  | maskedFrame
  /-- A frame received from the client has the mask bit clear. RFC 6455 §5.1: a client must mask
  every frame it sends, and a server must fail the connection when it receives an unmasked
  frame. -/
  | unmaskedFrame
  /-- A control frame has FIN clear. RFC 6455 §5.5: control frames must not be fragmented. -/
  | fragmentedControl (opcode : Opcode)
  /-- A control frame used a 16- or 64-bit length form. RFC 6455 §5.5: a control payload is at
  most 125 octets, which the 7-bit form always carries. -/
  | controlLengthForm (opcode : Opcode)
  /-- A control frame's payload is longer than 125 octets. -/
  | controlPayloadTooLarge (opcode : Opcode) (length : Nat)
  /-- A 64-bit length's most significant bit is set. RFC 6455 §5.2 requires it to be clear. -/
  | lengthHighBitSet (length : Nat)
  /-- A length used an extended form that is not the minimal one for its value. RFC 6455 §5.2
  requires the minimal number of octets. -/
  | nonCanonicalLength (form : LengthForm) (length : Nat)
  /-- A close payload is exactly one octet. RFC 6455 §5.5.1: a close payload is either empty or a
  two-octet status code followed by an optional reason. -/
  | closePayloadTooShort (length : Nat)
  /-- A close status code is outside the accepted set: 1000–1003, 1007–1014, and 3000–4999 are
  accepted for a client-sent close; a server-sent close uses that set without 1010. -/
  | invalidCloseCode (code : Nat)
  /-- A close reason is not valid UTF-8. RFC 6455 §5.5.1 requires a UTF-8 reason. -/
  | invalidCloseReason (reasonLength : Nat)
  /-- A close reason was supplied without a status code. A reason follows the two-octet code, so
  it cannot be written on its own. -/
  | closeReasonWithoutCode
  /-- `closeInfo` was given a frame whose opcode is not `close`. -/
  | notCloseFrame (opcode : Opcode)
deriving Repr, BEq, DecidableEq

/-! ## Close handling -/

/-- A close frame's decoded status. `code` is `none` for an empty close payload; `reason` is the
empty string in that case. -/
structure CloseInfo where
  /-- The two-octet status code, when the payload carried one. -/
  code : Option Nat
  /-- The UTF-8 reason, empty when the payload carried no reason. -/
  reason : String
deriving Repr, BEq, DecidableEq

/-- Whether a status code may appear in a close frame this client sends. RFC 6455 §7.4.1 defines
1000–1003 and 1007–1011; 1012–1014 are registered with IANA; 1010 is a client-sent code; 3000–4999
are registered or private use. 1004 is reserved, 1005/1006 and 1015 must not appear on the wire,
and 1016–2999 are unassigned. -/
def validClientCloseCode (code : Nat) : Bool :=
  (1000 ≤ code && code ≤ 1003) || (1007 ≤ code && code ≤ 1014) || (3000 ≤ code && code ≤ 4999)

/-- Whether a status code may appear in a close frame this client receives. The client-sent set
less 1010: RFC 6455 §7.4.1 defines 1010 for a client that expected an extension the server did
not negotiate, so a server does not send it and a received 1010 is refused. -/
def validServerCloseCode (code : Nat) : Bool :=
  validClientCloseCode code && code != 1010

/-- Validate and interpret a close frame's payload for one direction. An empty payload is a close
with no status; otherwise the first two octets are the big-endian status code and the rest is a
UTF-8 reason. `sending` selects the client-sent or the server-sent code set; 1010 differs between
them. -/
private def closePayloadInfo (sending : Bool) (payload : ByteArray) :
    Except FrameError CloseInfo :=
  if payload.size == 0 then
    pure { code := none, reason := "" }
  else if payload.size == 1 then
    throw (.closePayloadTooShort 1)
  else
    let code := (payload.get! 0).toNat * 256 + (payload.get! 1).toNat
    let allowed := if sending then validClientCloseCode code else validServerCloseCode code
    if !allowed then
      throw (.invalidCloseCode code)
    else
      let reasonBytes := payload.extract 2 payload.size
      match String.fromUTF8? reasonBytes with
      | none => throw (.invalidCloseReason reasonBytes.size)
      | some reason => pure { code := some code, reason := reason }

/-- Interpret a close frame received from the server. The frame must carry the `close` opcode;
its payload is validated again under the received-code rules, so a frame built by hand is held to
the same rules as one read from the wire, including the refusal of a server-sent 1010. -/
def closeInfo (frame : Frame) : Except FrameError CloseInfo :=
  if frame.opcode != .close then
    throw (.notCloseFrame frame.opcode)
  else
    closePayloadInfo false frame.payload

/-- Interpret a close frame received from a client. The frame must carry the `close` opcode; its
payload is validated again under the client-sent rules, so 1010 — which a client may send and a
server may receive — is accepted. -/
def closeInfoFromClient (frame : Frame) : Except FrameError CloseInfo :=
  if frame.opcode != .close then
    throw (.notCloseFrame frame.opcode)
  else
    closePayloadInfo true frame.payload

/-- Build an unfragmented close frame: an empty payload for `none`, otherwise the big-endian
status code followed by the UTF-8 reason. A reason without a status code, a status code outside
the accepted set, and a payload over 125 octets are refused. -/
def closeFrame (code : Option Nat) (reason : String) : Except FrameError Frame :=
  match code with
  | none =>
    if reason.isEmpty then
      pure { fin := true, opcode := .close, payload := ByteArray.empty }
    else
      throw .closeReasonWithoutCode
  | some code =>
    if !validClientCloseCode code then
      throw (.invalidCloseCode code)
    else
      let reasonBytes := String.toUTF8 reason
      let payload := (ByteArray.empty.push (UInt8.ofNat (code / 256))).push (UInt8.ofNat code)
        ++ reasonBytes
      if payload.size > 125 then
        throw (.controlPayloadTooLarge .close payload.size)
      else
        pure { fin := true, opcode := .close, payload := payload }

/-! ## Byte helpers -/

/-- Read `count` big-endian octets starting at `start`, as a `Nat`. The caller has already
checked that the octets are present. -/
private def readBigEndian (bytes : ByteArray) (start count : Nat) : Nat := Id.run do
  let mut value := 0
  for i in [0:count] do
    value := value * 256 + (bytes.get! (start + i)).toNat
  return value

/-- Append `count` big-endian octets of `value`. `UInt8.ofNat` keeps the low octet where the
quotient is wider than one octet, which is exactly the octet this position carries. -/
private def pushBigEndian (out : ByteArray) (value count : Nat) : ByteArray := Id.run do
  let mut out := out
  let mut index := count
  while index > 0 do
    index := index - 1
    out := out.push (UInt8.ofNat (value / (256 ^ index)))
  return out

/-- XOR each payload octet with the key octet at the same payload-relative position modulo four.
Masking and unmasking are the same operation, so this also turns a plain payload into a masked
one. The position is counted from the first payload octet, not from the start of the frame. -/
private def xorPayload (key payload : ByteArray) : ByteArray := Id.run do
  let mut out := ByteArray.emptyWithCapacity payload.size
  for i in [0:payload.size] do
    out := out.push (payload.get! i ^^^ key.get! (i % 4))
  return out

/-! ## Encoding a frame -/

/-- The first frame octet: FIN in the high bit, the opcode in the low four. -/
private def firstOctet (frame : Frame) : UInt8 :=
  (if frame.fin then (0x80 : UInt8) else 0x00) ||| Opcode.toCode frame.opcode

/-- Write the minimal length form for `length`. `secondMask` is ORed into the second octet:
`0x80` for a masked frame and `0x00` for an unmasked one. -/
private def pushLengthField (out : ByteArray) (length : Nat) (secondMask : UInt8) :
    ByteArray :=
  if length ≤ 125 then
    out.push (secondMask ||| UInt8.ofNat length)
  else if length ≤ 65535 then
    pushBigEndian (out.push (secondMask ||| UInt8.ofNat 126)) length 2
  else
    pushBigEndian (out.push (secondMask ||| UInt8.ofNat 127)) length 8

/-- Append one masked client frame to `out`. The mask key must be exactly four octets; the mask
bit is always set, the key is written in full, and every payload octet is XORed with the key octet
at the same payload-relative position modulo four. The length form is the minimal one for the
payload. -/
private def pushMasked (out : ByteArray) (maskKey : ByteArray) (frame : Frame) : ByteArray :=
  Id.run do
    let length := frame.payload.size
    let mut out := out
    out := out.push (firstOctet frame)
    out := pushLengthField out length 0x80
    out := out.push (maskKey.get! 0)
    out := out.push (maskKey.get! 1)
    out := out.push (maskKey.get! 2)
    out := out.push (maskKey.get! 3)
    for i in [0:length] do
      out := out.push (frame.payload.get! i ^^^ maskKey.get! (i % 4))
    return out

/-- The wire length of one masked client frame with a payload of `length` octets. -/
private def maskedLength (length : Nat) : Nat :=
  if length ≤ 125 then 6 + length
  else if length ≤ 65535 then 8 + length
  else 14 + length

/-- Write a masked client frame. The mask key must be exactly four octets; the mask bit is always
set, the key is written in full, and every payload octet is XORed with the key octet at the same
position modulo four. The length form is the minimal one for the payload. -/
private def encodeMasked (maskKey : ByteArray) (frame : Frame) : ByteArray :=
  pushMasked (ByteArray.emptyWithCapacity (maskedLength frame.payload.size)) maskKey frame

/-- Write an unmasked server frame. The mask bit is always clear, no key is written, and the
payload follows the header unchanged. The length form is the minimal one for the payload. -/
private def encodePlain (frame : Frame) : ByteArray := Id.run do
  let length := frame.payload.size
  let mut out := ByteArray.emptyWithCapacity (2 + 8 + length)
  out := out.push (firstOctet frame)
  out := pushLengthField out length 0x00
  for i in [0:length] do
    out := out.push (frame.payload.get! i)
  return out

/-- Read the payload length and header size from the octets after the first two, or report that
the input is still too short. The canonical-form checks and the 64-bit high-bit check happen as
soon as the announced value is available, so a frame that can never become valid is refused even
when its payload has not arrived. -/
private def readLength (bytes : ByteArray) (length7 : UInt8) :
    Except FrameError (Option (Nat × Nat)) := do
  if length7.toNat < 126 then
    pure (some (length7.toNat, 2))
  else if length7.toNat == 126 then
    if bytes.size < 4 then
      pure none
    else
      let announced := readBigEndian bytes 2 2
      if announced < 126 then
        throw (.nonCanonicalLength .extended16 announced)
      else
        pure (some (announced, 4))
  else
    if bytes.size < 10 then
      pure none
    else
      let high := bytes.get! 2
      let announced := readBigEndian bytes 2 8
      if (high &&& 0x80) != 0 then
        throw (.lengthHighBitSet announced)
      else if announced < 65536 then
        throw (.nonCanonicalLength .extended64 announced)
      else
        pure (some (announced, 10))

/-- The frame-level rules both encoding directions share: the 64-bit payload bound, a control
frame's FIN and payload bound, and a close payload's validity under the code set of the sending
direction. `clientSends` selects that direction: `true` for a client frame, whose set includes
1010, and `false` for a server frame, whose set excludes it. -/
private def checkEncodable (clientSends : Bool) (frame : Frame) : Except FrameError Unit := do
  let length := frame.payload.size
  if length > 0x7FFFFFFFFFFFFFFF then
    throw (.payloadTooLarge 0x7FFFFFFFFFFFFFFF)
  if Opcode.isControl frame.opcode then
    if !frame.fin then
      throw (.fragmentedControl frame.opcode)
    if length > 125 then
      throw (.controlPayloadTooLarge frame.opcode length)
  if frame.opcode == .close then
    let _ ← closePayloadInfo clientSends frame.payload

/-- Encode one client frame, always masked.

`maskKey` is the caller's four-octet key. RFC 6455 §5.3 requires a fresh, unpredictable key for
every frame; this pure function neither draws nor reuses one. A key of any other size is
`FrameError.invalidMaskKey`. A control frame with FIN clear or a payload over 125 octets is
refused, and a close frame's payload is held to the close rules before any byte is written. -/
def encode (maskKey : ByteArray) (frame : Frame) : Except FrameError ByteArray := do
  if maskKey.size != 4 then
    throw (.invalidMaskKey maskKey.size)
  checkEncodable true frame
  pure (encodeMasked maskKey frame)

/-- Encode one server frame, always unmasked.

RFC 6455 §5.1 forbids a server from masking, so no key is taken and the mask bit is clear. The
frame-level rules are `encode`'s — a control frame must not be fragmented and carries at most 125
octets, and a close payload is held to the close rules — but the close code set is the
server-sent one, so 1010 is refused. -/
def encodeServer (frame : Frame) : Except FrameError ByteArray := do
  checkEncodable false frame
  pure (encodePlain frame)

/-- Encode a batch of client frames into one owned buffer, in order.

Each pair is a mask key and a frame, and every pair is validated exactly as `encode` validates
it: the key must be four octets, control frames must be unfragmented and at most 125 payload
octets, and close payloads are held to the close rules. The result is byte-identical to the
concatenation of encoding each pair in turn with `encode`, and the first failing pair's error is
reported with no partial output. An empty batch encodes to an empty buffer. -/
def encodeBatch (pairs : Array (ByteArray × Frame)) : Except FrameError ByteArray :=
  Id.run do
    let mut capacity := 0
    for pair in pairs do
      if pair.1.size != 4 then
        return .error (.invalidMaskKey pair.1.size)
      match checkEncodable true pair.2 with
      | .error error => return .error error
      | .ok _ => capacity := capacity + maskedLength pair.2.payload.size
    let mut out := ByteArray.emptyWithCapacity capacity
    for pair in pairs do
      out := pushMasked out pair.1 pair.2
    return .ok out

/-! ## Decoding a server frame -/

/-- The result of one decode step. `complete` carries the frame and the unconsumed suffix of the
input; a caller reads further frames from that suffix. `incomplete` means the input does not yet
hold the whole frame: the caller retains the bytes and appends more. Neither outcome consumes a
partial frame. A frame that can never become valid is an `Except` error instead. -/
inductive DecodeResult where
  /-- One whole frame and the bytes after it. -/
  | complete (frame : Frame) (rest : ByteArray)
  /-- The input ends before the frame does. -/
  | incomplete
deriving BEq

/-- Decode one frame sent by a server.

The input is the client's receive direction, so the frame must be unmasked; a masked frame is
`FrameError.maskedFrame`. Nonzero RSV bits, reserved opcodes, a 64-bit length with its high bit
set, a non-minimal length form, a fragmented control frame, a control frame with an extended
length form, and an invalid close payload are typed errors. A violation the first octet already
settles is refused even when the rest of the frame has not arrived; a truncated frame that could
still become valid is `DecodeResult.incomplete`, and no payload is sliced before the announced
length is known to fit in the input. -/
def decode (bytes : ByteArray) : Except FrameError DecodeResult := do
  if bytes.size == 0 then
    return .incomplete
  let first := bytes.get! 0
  let rsv := first &&& 0x70
  if rsv != 0 then
    throw (.reservedBits rsv)
  let code := first &&& 0x0F
  let opcode ← match Opcode.ofCode? code with
    | some opcode => pure opcode
    | none => throw (.reservedOpcode code)
  let fin := (first &&& 0x80) != 0
  if bytes.size < 2 then
    -- An RSV bit, a reserved opcode, and a fragmented control frame are all decided by the
    -- first octet alone, so a one-octet input that already carries one is refused rather than
    -- reported as merely incomplete. What still needs the second octet cannot be judged yet.
    if Opcode.isControl opcode && !fin then
      throw (.fragmentedControl opcode)
    return .incomplete
  let second := bytes.get! 1
  let masked := (second &&& 0x80) != 0
  if masked then
    throw .maskedFrame
  let length7 := second &&& 0x7F
  if Opcode.isControl opcode then
    if !fin then
      throw (.fragmentedControl opcode)
    if length7.toNat >= 126 then
      throw (.controlLengthForm opcode)
  let maybeLength ← readLength bytes length7
  let some pair := maybeLength | return .incomplete
  let length := pair.1
  let headerLength := pair.2
  if bytes.size < headerLength + length then
    return .incomplete
  let payload := bytes.extract headerLength (headerLength + length)
  let rest := bytes.extract (headerLength + length) bytes.size
  if opcode == .close then
    let _ ← closePayloadInfo false payload
  return .complete { fin := fin, opcode := opcode, payload := payload } rest

/-! ## Decoding a client frame -/

/-- Decode one frame sent by a client.

The input is the server's receive direction, so the frame must be masked: RFC 6455 §5.1 requires
a client to mask every frame, and a frame with the mask bit clear is `FrameError.unmaskedFrame`.
The four-octet key follows the length field, and every payload octet is unmasked with the key
octet at the same payload-relative position modulo four, so the key's offset within the frame
never shifts which key octet a payload position uses. The header, length-form and close payload
checks are `decode`'s, except that a close payload is held to the client-sent code set, which
includes 1010. -/
def decodeClient (bytes : ByteArray) : Except FrameError DecodeResult := do
  if bytes.size == 0 then
    return .incomplete
  let first := bytes.get! 0
  let rsv := first &&& 0x70
  if rsv != 0 then
    throw (.reservedBits rsv)
  let code := first &&& 0x0F
  let opcode ← match Opcode.ofCode? code with
    | some opcode => pure opcode
    | none => throw (.reservedOpcode code)
  let fin := (first &&& 0x80) != 0
  if bytes.size < 2 then
    if Opcode.isControl opcode && !fin then
      throw (.fragmentedControl opcode)
    return .incomplete
  let second := bytes.get! 1
  let masked := (second &&& 0x80) != 0
  if !masked then
    throw .unmaskedFrame
  let length7 := second &&& 0x7F
  if Opcode.isControl opcode then
    if !fin then
      throw (.fragmentedControl opcode)
    if length7.toNat >= 126 then
      throw (.controlLengthForm opcode)
  let maybeLength ← readLength bytes length7
  let some pair := maybeLength | return .incomplete
  let length := pair.1
  let headerLength := pair.2
  -- The key is part of the frame, so an input that ends inside it is incomplete, exactly like
  -- one that ends inside the payload.
  if bytes.size < headerLength + 4 + length then
    return .incomplete
  let key := bytes.extract headerLength (headerLength + 4)
  let maskedPayload := bytes.extract (headerLength + 4) (headerLength + 4 + length)
  let payload := xorPayload key maskedPayload
  let rest := bytes.extract (headerLength + 4 + length) bytes.size
  if opcode == .close then
    let _ ← closePayloadInfo true payload
  return .complete { fin := fin, opcode := opcode, payload := payload } rest

end Http.WebSocket

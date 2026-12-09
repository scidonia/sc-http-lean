/-
  RFC 4648 Base64, standard alphabet with `=` padding.

  The encoder is shared rather than package-local: `Http.WebSocket.Handshake` uses it for the
  `Sec-WebSocket-Accept` value, and the WebSocket clients use it for the 16-octet upgrade key.
  The decoder is the server's strict reading boundary for a peer-supplied key: it admits only
  the canonical padded encoding of an octet string, so a key that decodes is exactly the key the
  peer encoded rather than one of several texts with the same octets.
  Both directions are pure, so each caller can depend on them without a runtime's crypto surface.
-/

namespace Http.WebSocket.Base64

/-- RFC 4648 base64, standard alphabet with `=` padding. The handshake's accept value and the
WebSocket clients' upgrade key both encode through it. -/
def encode (input : ByteArray) : String := Id.run do
  let alphabet : Array Char :=
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".toList.toArray
  let mut out := ""
  let mut i := 0
  while i + 3 ≤ input.size do
    let x := (input[i]!.toNat <<< 16) ||| (input[i + 1]!.toNat <<< 8)
      ||| input[i + 2]!.toNat
    out := out.push alphabet[(x >>> 18) &&& 63]!
    out := out.push alphabet[(x >>> 12) &&& 63]!
    out := out.push alphabet[(x >>> 6) &&& 63]!
    out := out.push alphabet[x &&& 63]!
    i := i + 3
  if input.size - i == 1 then
    let x := input[i]!.toNat <<< 16
    out := out.push alphabet[(x >>> 18) &&& 63]!
    out := out.push alphabet[(x >>> 12) &&& 63]!
    out := out.push '='
    out := out.push '='
  else if input.size - i == 2 then
    let x := (input[i]!.toNat <<< 16) ||| (input[i + 1]!.toNat <<< 8)
    out := out.push alphabet[(x >>> 18) &&& 63]!
    out := out.push alphabet[(x >>> 12) &&& 63]!
    out := out.push alphabet[(x >>> 6) &&& 63]!
    out := out.push '='
  return out

/-- Why a text is not strict RFC 4648 base64. -/
inductive DecodeError where
  /-- The text's length is not a multiple of four. -/
  | invalidLength (length : Nat)
  /-- The character at `position` is not a standard-alphabet symbol. -/
  | invalidCharacter (position : Nat) (character : Char)
  /-- `=` appears where padding is not permitted: before the end of the last group, or more than
  twice at its end. -/
  | invalidPadding (position : Nat)
  /-- The last group's unused bits are not zero, so the text is not the canonical encoding of
  the decoded octets. -/
  | nonZeroPadBits
deriving Repr, BEq, DecidableEq

/-- The six-bit value of one standard-alphabet base64 symbol, or `none` for any character
outside it, `=` included. -/
private def symbolValue? (c : Char) : Option Nat :=
  let n := c.toNat
  if 65 ≤ n && n ≤ 90 then some (n - 65)
  else if 97 ≤ n && n ≤ 122 then some (n - 97 + 26)
  else if 48 ≤ n && n ≤ 57 then some (n - 48 + 52)
  else if c == '+' then some 62
  else if c == '/' then some 63
  else none

/-- Decode whole four-symbol groups, refusing padding outside the last group and non-zero
unused bits in its final symbol. -/
private def decodeGroups (chars : List Char) (offset : Nat) (acc : ByteArray) :
    Except DecodeError ByteArray :=
  match chars with
  | [] => .ok acc
  | c0 :: c1 :: c2 :: c3 :: rest =>
    match symbolValue? c0, symbolValue? c1, symbolValue? c2, symbolValue? c3 with
    | some v0, some v1, some v2, some v3 =>
      decodeGroups rest (offset + 4)
        (((acc.push (UInt8.ofNat ((v0 <<< 2) ||| (v1 >>> 4)))).push
          (UInt8.ofNat (((v1 &&& 15) <<< 4) ||| (v2 >>> 2)))).push
          (UInt8.ofNat (((v2 &&& 3) <<< 6) ||| v3)))
    | some v0, some v1, some v2, none =>
      if c3 != '=' then .error (.invalidCharacter (offset + 3) c3)
      else if !rest.isEmpty then .error (.invalidPadding (offset + 3))
      else if v2 &&& 3 != 0 then .error .nonZeroPadBits
      else .ok ((acc.push (UInt8.ofNat ((v0 <<< 2) ||| (v1 >>> 4)))).push
        (UInt8.ofNat (((v1 &&& 15) <<< 4) ||| (v2 >>> 2))))
    | some v0, some v1, none, none =>
      if c2 != '=' then .error (.invalidCharacter (offset + 2) c2)
      else if c3 != '=' then .error (.invalidCharacter (offset + 3) c3)
      else if !rest.isEmpty then .error (.invalidPadding (offset + 2))
      else if v1 &&& 15 != 0 then .error .nonZeroPadBits
      else .ok (acc.push (UInt8.ofNat ((v0 <<< 2) ||| (v1 >>> 4))))
    | some _, some _, none, some _ =>
      if c2 == '=' then .error (.invalidPadding (offset + 2))
      else .error (.invalidCharacter (offset + 2) c2)
    | some _, none, _, _ =>
      if c1 == '=' then .error (.invalidPadding (offset + 1))
      else .error (.invalidCharacter (offset + 1) c1)
    | none, _, _, _ =>
      if c0 == '=' then .error (.invalidPadding offset)
      else .error (.invalidCharacter offset c0)
  | _ => .error (.invalidLength (offset + 1))

/-- Decode strict RFC 4648 base64: the standard alphabet, `=` padding only at the end of the last
group, and zero unused bits there. A text that is not the unique canonical padded encoding of an
octet string is refused, so a caller can treat the decoded octets as exactly what the peer
encoded rather than as one reading among several. -/
def decode (input : String) : Except DecodeError ByteArray :=
  if input.length % 4 != 0 then
    .error (.invalidLength input.length)
  else
    decodeGroups input.toList 0 ByteArray.empty

end Http.WebSocket.Base64

/-
  RFC 4648 Base64, standard alphabet with `=` padding.

  The encoder is shared rather than package-local: `Http.WebSocket.Handshake` uses it for the
  `Sec-WebSocket-Accept` value, and the WebSocket clients use it for the 16-octet upgrade key.
  It is pure, so each caller can depend on it without a runtime's crypto surface.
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

end Http.WebSocket.Base64

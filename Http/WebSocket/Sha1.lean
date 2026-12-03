/-
  SHA-1 for the WebSocket accept value.

  The accept value is `base64(SHA-1(key ++ GUID))`, so the handshake needs one hash. This is a
  pure function over bytes with no dependency, no `IO`, and no runtime: the same input always
  yields the same 20-byte big-endian digest.

  SHA-1 is not a general-purpose collision-resistant hash and this module does not present it as
  one. Its only caller is RFC 6455 §4.1, whose accept value is defined over SHA-1.
-/

namespace Http.WebSocket.Sha1

/-- Rotate a 32-bit word left by `n`, for `1 ≤ n ≤ 31`. -/
private def rotl (x : UInt32) (n : Nat) : UInt32 :=
  (x <<< UInt32.ofNat n) ||| (x >>> UInt32.ofNat (32 - n))

/-- Read four message octets as one big-endian 32-bit word. -/
private def word (bytes : ByteArray) (offset : Nat) : UInt32 :=
  (bytes[offset]!.toUInt32 <<< 24) ||| (bytes[offset + 1]!.toUInt32 <<< 16)
    ||| (bytes[offset + 2]!.toUInt32 <<< 8) ||| bytes[offset + 3]!.toUInt32

/-- SHA-1 over a byte string, as its 20-byte big-endian digest (FIPS 180-4). -/
def sha1 (input : ByteArray) : ByteArray := Id.run do
  let bitLength : UInt64 := input.size.toUInt64 * 8
  let mut message := input
  message := message.push 0x80
  while message.size % 64 != 56 do
    message := message.push 0
  for i in List.range 8 do
    message := message.push ((bitLength >>> UInt64.ofNat (56 - i * 8)).toUInt8)
  let mut h0 : UInt32 := 0x67452301
  let mut h1 : UInt32 := 0xEFCDAB89
  let mut h2 : UInt32 := 0x98BADCFE
  let mut h3 : UInt32 := 0x10325476
  let mut h4 : UInt32 := 0xC3D2E1F0
  let blocks := message.size / 64
  for block in List.range blocks do
    let base := block * 64
    let mut schedule : Array UInt32 := Array.mkEmpty 80
    for i in List.range 16 do
      schedule := schedule.push (word message (base + i * 4))
    for i in List.range 64 do
      let j := i + 16
      let next := schedule[j - 3]! ^^^ schedule[j - 8]! ^^^ schedule[j - 14]!
        ^^^ schedule[j - 16]!
      schedule := schedule.push (rotl next 1)
    let mut a := h0
    let mut b := h1
    let mut c := h2
    let mut d := h3
    let mut e := h4
    for i in List.range 80 do
      let f : UInt32 :=
        if i < 20 then (b &&& c) ||| ((~~~b) &&& d)
        else if i < 40 then b ^^^ c ^^^ d
        else if i < 60 then (b &&& c) ||| (b &&& d) ||| (c &&& d)
        else b ^^^ c ^^^ d
      let k : UInt32 :=
        if i < 20 then 0x5A827999
        else if i < 40 then 0x6ED9EBA1
        else if i < 60 then 0x8F1BBCDC
        else 0xCA62C1D6
      let temp := rotl a 5 + f + e + k + schedule[i]!
      e := d
      d := c
      c := rotl b 30
      b := a
      a := temp
    h0 := h0 + a
    h1 := h1 + b
    h2 := h2 + c
    h3 := h3 + d
    h4 := h4 + e
  let mut digest := ByteArray.empty
  for word in [h0, h1, h2, h3, h4] do
    digest := digest.push ((word >>> 24).toUInt8)
    digest := digest.push ((word >>> 16).toUInt8)
    digest := digest.push ((word >>> 8).toUInt8)
    digest := digest.push word.toUInt8
  return digest

end Http.WebSocket.Sha1

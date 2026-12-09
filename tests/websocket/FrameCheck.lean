/-
  Frame behavior checks for the RFC 6455 frame codec, through the public
  `Http.WebSocket.encode`, `Http.WebSocket.encodeServer`, `Http.WebSocket.decode`,
  `Http.WebSocket.decodeClient`, `Http.WebSocket.closeFrame`, `Http.WebSocket.closeInfo` and
  `Http.WebSocket.closeInfoFromClient` entry points only.

  Actor: an RFC 6455 client for the client checks and an RFC 6455 server for the
  server-direction checks. The client writes frames with a caller-supplied mask key and reads
  server frames; the server writes unmasked frames and reads masked client frames. These are
  pure value checks over `ByteArray`: no socket, clock, random source, or other external system
  is involved. RFC 6455 §5.3 requires a fresh, unpredictable key for every client frame; a
  production caller supplies it, and the fixed four-octet keys here only make the encoded bytes
  deterministic.

  The checks pin exact masked wire vectors, the 7-bit, 16-bit and 64-bit length forms, and a
  round trip through the encoder and the decoder for payloads of 0, 1, 125, 126, 65535 and
  65536 octets. Fragmentation is checked as frame-local values only: a first fragment, a
  continuation fragment and a last continuation frame each round-trip unchanged, and two
  fragments read from one input stay two frames because the codec neither sequences nor
  reassembles them. Ping, pong and close control frames are checked in both directions.

  `DecodeResult.incomplete` is the expected result when the input is a proper prefix of a
  valid frame; it asks for more input rather than refusing anything. Every proper prefix of
  the short, 16-bit and empty-ping fixtures is asserted to be `incomplete`, and the 64-bit
  fixture is checked at representative cuts. A complete frame that violates the protocol is a
  typed `FrameError`, and every refusal here is paired, in this same run, with a valid frame
  that exercises the same detector.

  Close payloads are checked in both directions. RFC 6455 §7.4.1 defines 1000-1003 and
  1007-1011, the IANA registry adds 1012-1014 and the 3000-4999 ranges, and 1010 is a
  client-sent code: a client close accepts 1000-1003, 1007-1014 and 3000-4999 (1010
  included), while a server close accepts that set less 1010. RFC 6455 §5.5.1 makes a close
  payload either empty or a two-octet big-endian code followed by a UTF-8 reason.
  Client frames are checked against exact masked wire vectors; the server direction is checked
  against the RFC 6455 §5.7 masked vector, hand-computed masked fixtures, and unmasked server
  vectors, so the mask bit and the payload-relative key offset are pinned by bytes rather than
  only by a round trip. Every unmasked or masked refusal is paired, in this same run, with a
  frame of the opposite mask state that the same detector accepts.

  Fragmentation state, message reassembly, and text-payload UTF-8 validation belong to the
  message layer and are not checked here.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/websocket/FrameCheck.lean
-/
import Http.WebSocket.Frame

open Http.WebSocket

namespace FrameCheck

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion in this
invocation reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- A readable rendering of wire bytes for failure messages. `ByteArray` carries no `Repr`
instance in this toolchain, so byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  s!"<{bytes.size} octets: "
    ++ String.intercalate " " (bytes.toList.map fun octet => toString octet.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- A readable rendering of a frame. `Frame` derives `BEq` but no `Repr`, so failures report
its fields through their own renderings instead. -/
def describeFrame (frame : Frame) : String :=
  s!"FIN {frame.fin}, opcode {repr frame.opcode}, payload {describeBytes frame.payload}"

def checkEqFrame (label : String) (expected actual : Frame) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"expected {describeFrame expected}, got {describeFrame actual}"
    pure false

/-! ## Fixtures -/

def rawBytes (octets : List UInt8) : ByteArray :=
  ByteArray.mk octets.toArray

def octets (values : List Nat) : ByteArray :=
  rawBytes (values.map UInt8.ofNat)

def utf8 (text : String) : ByteArray :=
  text.toUTF8

def repeatedOctet (count : Nat) (octet : UInt8) : ByteArray :=
  rawBytes (List.replicate count octet)

/-- A payload whose octets vary with their position, so a masked octet and its neighbour are
distinguishable and a copy at the wrong offset does not compare equal. -/
def rampPayload (count : Nat) : ByteArray :=
  ByteArray.mk (((List.range count).map (fun index => UInt8.ofNat (index % 251))).toArray)

/-- The `count` big-endian octets of `value`, most significant first. A length field fixture is
derived from the announced payload size rather than retyped. -/
def bigEndianOctets (value count : Nat) : List UInt8 :=
  (List.range count).map (fun index =>
    UInt8.ofNat (value / (256 ^ (count - 1 - index))))

/-- One unmasked server frame in the canonical length form: 7 bits through 125, the 16-bit
form through 65535, and the 64-bit form above that. -/
def peerFrame (frame : Frame) : ByteArray :=
  let count := frame.payload.size
  let first :=
    (if frame.fin then (0x80 : UInt8) else 0x00) ||| Opcode.toCode frame.opcode
  let header :=
    if count ≤ 125 then
      rawBytes [first, UInt8.ofNat count]
    else if count ≤ 65535 then
      rawBytes ([first, 0x7E] ++ bigEndianOctets count 2)
    else
      rawBytes ([first, 0x7F] ++ bigEndianOctets count 8)
  header ++ frame.payload

/-- XOR a payload with a four-octet key, position modulo four. The same operation masks and
unmasks, so this is how a check turns the client encoder's output back into a server frame. -/
def xorPayload (key payload : ByteArray) : ByteArray := Id.run do
  let mut out := ByteArray.empty
  for index in [0:payload.size] do
    out := out.push (payload.get! index ^^^ key.get! (index % 4))
  return out

/-- The encoder's masked output with the mask bit cleared and the payload unmasked, which is
the server frame whose value the encoder claims to have written. -/
def unmaskedPeerFrame (frame : Frame) (encoded : ByteArray) : ByteArray :=
  let count := frame.payload.size
  let headerLength :=
    if count ≤ 125 then 2 else if count ≤ 65535 then 4 else 10
  let header := encoded.extract 0 headerLength
  let peerHeader :=
    rawBytes [header.get! 0, header.get! 1 &&& 0x7F] ++ header.extract 2 headerLength
  let key := encoded.extract headerLength (headerLength + 4)
  let maskedPayload :=
    encoded.extract (headerLength + 4) (headerLength + 4 + count)
  peerHeader ++ xorPayload key maskedPayload

/-! ## Assertion helpers -/

def checkEncodedBytes (label : String) (key : ByteArray) (frame : Frame)
    (expected : ByteArray) : IO Bool :=
  match encode key frame with
  | .ok actual => checkEqBytes label expected actual
  | .error error => do
    reportFailure label
      s!"expected {describeBytes expected}, got the error {repr error}"
    pure false

def checkEncodedPrefix (label : String) (key : ByteArray) (frame : Frame)
    (count : Nat) (expected : ByteArray) : IO Bool :=
  match encode key frame with
  | .ok actual => checkEqBytes label expected (actual.extract 0 count)
  | .error error => do
    reportFailure label
      s!"expected the prefix {describeBytes expected}, got the error {repr error}"
    pure false

def checkEncodedFirstOctet (label : String) (key : ByteArray) (frame : Frame)
    (expected : UInt8) : IO Bool :=
  match encode key frame with
  | .ok actual => checkEq label expected (actual.get! 0)
  | .error error => do
    reportFailure label s!"expected the first octet {expected}, got the error {repr error}"
    pure false

def checkEncodedAccepted (label : String) (key : ByteArray) (frame : Frame) : IO Bool :=
  match encode key frame with
  | .ok _ => do
    IO.println s!"PASS {label}"
    pure true
  | .error error => do
    reportFailure label s!"got the error {repr error}"
    pure false

def checkEncodeError (label : String) (key : ByteArray) (frame : Frame)
    (expected : FrameError) : IO Bool :=
  match encode key frame with
  | .error actual => checkEq label expected actual
  | .ok actual => do
    reportFailure label
      s!"expected the error {repr expected}, got {describeBytes actual}"
    pure false

def checkDecoded (label : String) (actual : Except FrameError DecodeResult)
    (frame : Frame) (rest : ByteArray) : IO Bool :=
  match actual with
  | .ok (.complete actualFrame actualRest) => do
    let a ← checkEqFrame (label ++ ": frame") frame actualFrame
    let b ← checkEqBytes (label ++ ": rest") rest actualRest
    pure (a && b)
  | .ok .incomplete => do
    reportFailure label "expected a complete frame, got incomplete"
    pure false
  | .error error => do
    reportFailure label s!"expected a complete frame, got the error {repr error}"
    pure false

def checkIncomplete (label : String) (actual : Except FrameError DecodeResult) : IO Bool :=
  match actual with
  | .ok .incomplete => do
    IO.println s!"PASS {label}"
    pure true
  | .ok (.complete frame rest) => do
    reportFailure label
      s!"expected incomplete, got {describeFrame frame} and rest {describeBytes rest}"
    pure false
  | .error error => do
    reportFailure label s!"expected incomplete, got the error {repr error}"
    pure false

def checkDecodeError (label : String) (actual : Except FrameError DecodeResult)
    (expected : FrameError) : IO Bool :=
  match actual with
  | .error error => checkEq label expected error
  | .ok .incomplete => do
    reportFailure label s!"expected the error {repr expected}, got incomplete"
    pure false
  | .ok (.complete frame rest) => do
    reportFailure label
      s!"expected the error {repr expected}, got {describeFrame frame} and rest {describeBytes rest}"
    pure false

def checkRoundTrip (label : String) (key : ByteArray) (frame : Frame) : IO Bool :=
  match encode key frame with
  | .error error => do
    reportFailure label s!"the encoder refused a valid frame: {repr error}"
    pure false
  | .ok encoded =>
    checkDecoded label (decode (unmaskedPeerFrame frame encoded)) frame ByteArray.empty

def checkCloseFrameOk (label : String) (code : Option Nat) (reason : String)
    (expected : Frame) : IO Bool :=
  match closeFrame code reason with
  | .ok actual => checkEqFrame label expected actual
  | .error error => do
    reportFailure label
      s!"expected {describeFrame expected}, got the error {repr error}"
    pure false

def checkCloseFrameError (label : String) (code : Option Nat) (reason : String)
    (expected : FrameError) : IO Bool :=
  match closeFrame code reason with
  | .error actual => checkEq label expected actual
  | .ok actual => do
    reportFailure label
      s!"expected the error {repr expected}, got {describeFrame actual}"
    pure false

def checkCloseFramePayload (label : String) (code : Option Nat) (reason : String)
    (expected : ByteArray) : IO Bool :=
  match closeFrame code reason with
  | .ok frame => checkEqBytes label expected frame.payload
  | .error error => do
    reportFailure label
      s!"expected the payload {describeBytes expected}, got the error {repr error}"
    pure false

def checkCloseInfo (label : String) (frame : Frame) (expected : CloseInfo) : IO Bool :=
  match closeInfo frame with
  | .ok actual => checkEq label expected actual
  | .error error => do
    reportFailure label s!"expected {repr expected}, got the error {repr error}"
    pure false

def checkCloseInfoError (label : String) (frame : Frame)
    (expected : FrameError) : IO Bool :=
  match closeInfo frame with
  | .error actual => checkEq label expected actual
  | .ok actual => do
    reportFailure label s!"expected the error {repr expected}, got {repr actual}"
    pure false

/-! ## Wire vectors and length forms -/

def keyRFC : ByteArray := octets [0x37, 0xFA, 0x21, 0x3D]

def keyFixed : ByteArray := octets [0x01, 0x02, 0x03, 0x04]

def textHello : Frame :=
  { fin := true, opcode := .text, payload := utf8 "Hello" }

def checkWireVectors : IO Bool := do
  let a ← checkEncodedBytes
    "encode: masked text `Hello` with the RFC 6455 §5.7 key is the §5.7 wire vector"
    keyRFC textHello
    (octets [0x81, 0x85, 0x37, 0xFA, 0x21, 0x3D, 0x7F, 0x9F, 0x4D, 0x51, 0x58])
  let b ← checkDecoded
    "decode: the unmasked §5.7 text `Hello` frame is one complete frame with no rest"
    (decode (octets [0x81, 0x05, 0x48, 0x65, 0x6C, 0x6C, 0x6F]))
    textHello ByteArray.empty
  let c ← checkEncodedBytes
    "encode: an empty ping sets FIN, the control opcode, the mask bit and the key"
    keyFixed { fin := true, opcode := .ping, payload := ByteArray.empty }
    (octets [0x89, 0x80, 0x01, 0x02, 0x03, 0x04])
  let d ← checkEncodedBytes
    "encode: a pong masks each payload octet with the key octet at its position"
    keyFixed { fin := true, opcode := .pong, payload := utf8 "Hi" }
    (octets [0x8A, 0x82, 0x01, 0x02, 0x03, 0x04, 0x49, 0x6B])
  pure (a && b && c && d)

def checkLengthFormVectors : IO Bool := do
  let a ← checkEncodedPrefix
    "encode: a 126-octet payload uses the 16-bit form with the mask bit set"
    keyFixed { fin := true, opcode := .binary, payload := rampPayload 126 } 4
    (octets [0x82, 0xFE, 0x00, 0x7E])
  let b ← checkEncodedPrefix
    "encode: a 65536-octet payload uses the 64-bit form with the mask bit set"
    keyFixed { fin := true, opcode := .binary, payload := rampPayload 65536 } 10
    (octets [0x82, 0xFF, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00])
  let c ← checkEncodedPrefix
    "encode: a 125-octet payload uses the 7-bit form with the mask bit set"
    keyFixed { fin := true, opcode := .binary, payload := rampPayload 125 } 2
    (octets [0x82, 0xFD])
  pure (a && b && c)

/-! ## Encoder and decoder round trips -/

def roundTripFrames : List (String × Frame) :=
  [ ("an empty text payload",
      { fin := true, opcode := .text, payload := ByteArray.empty }),
    ("a one-octet text payload",
      { fin := true, opcode := .text, payload := utf8 "a" }),
    ("a 125-octet text payload in the 7-bit form",
      { fin := true, opcode := .text, payload := rampPayload 125 }),
    ("a 126-octet text payload in the 16-bit form",
      { fin := true, opcode := .text, payload := rampPayload 126 }),
    ("a 65535-octet binary payload in the 16-bit form",
      { fin := true, opcode := .binary, payload := rampPayload 65535 }),
    ("a 65536-octet binary payload in the 64-bit form",
      { fin := true, opcode := .binary, payload := rampPayload 65536 }),
    ("a text payload that is not valid UTF-8",
      { fin := true, opcode := .text, payload := rawBytes [0xFF, 0xFE] }),
    ("a first text fragment",
      { fin := false, opcode := .text, payload := utf8 "Hel" }),
    ("a middle continuation fragment",
      { fin := false, opcode := .continuation, payload := utf8 "lo" }),
    ("a last continuation fragment",
      { fin := true, opcode := .continuation, payload := utf8 "!" }),
    ("an empty ping",
      { fin := true, opcode := .ping, payload := ByteArray.empty }),
    ("a pong with a payload",
      { fin := true, opcode := .pong, payload := utf8 "Hi" }) ]

def checkRoundTrips : IO Bool := do
  let mut allOk := true
  for entry in roundTripFrames do
    allOk := (← checkRoundTrip entry.1 keyFixed entry.2) && allOk
  pure allOk

/-! ## Fragmentation values -/

def checkFragments : IO Bool := do
  let first : Frame :=
    { fin := false, opcode := .text, payload := utf8 "Hel" }
  let middle : Frame :=
    { fin := false, opcode := .continuation, payload := utf8 "lo" }
  let last : Frame :=
    { fin := true, opcode := .continuation, payload := utf8 "!" }
  let a ← checkEncodedFirstOctet
    "encode: a first fragment has FIN clear and the text opcode" keyFixed first 0x01
  let b ← checkEncodedFirstOctet
    "encode: a middle fragment has FIN clear and the continuation opcode"
    keyFixed middle 0x00
  let c ← checkEncodedFirstOctet
    "encode: a last fragment has FIN set and the continuation opcode"
    keyFixed last 0x80
  let d ← checkDecoded
    "decode: a first fragment is one complete frame, not a message"
    (decode (peerFrame first)) first ByteArray.empty
  let e ← checkDecoded
    "decode: a continuation fragment with no preceding fragment is still complete"
    (decode (peerFrame middle)) middle ByteArray.empty
  let f ← checkDecoded
    "decode: a last continuation fragment with no preceding fragment is still complete"
    (decode (peerFrame last)) last ByteArray.empty
  let g ← checkDecoded
    "decode: two fragments in one input stay two frames with no reassembly"
    (decode (peerFrame middle ++ peerFrame last)) middle (peerFrame last)
  let h ← checkDecoded
    "decode: a data frame after a first fragment is returned as its own frame"
    (decode (peerFrame first ++ peerFrame textHello)) first (peerFrame textHello)
  pure (a && b && c && d && e && f && g && h)

/-! ## Decode refusals -/

def checkDecodeRefusals : IO Bool := do
  let validText := peerFrame { fin := true, opcode := .text, payload := utf8 "ok" }
  let validPing := peerFrame { fin := true, opcode := .ping, payload := ByteArray.empty }
  let a ← checkDecoded
    "decode: an ordinary unmasked text frame is the control for the RSV refusal"
    (decode validText) { fin := true, opcode := .text, payload := utf8 "ok" } ByteArray.empty
  let a1 ← checkIncomplete
    "decode: a one-octet valid text header 0x81 is incomplete, not a refusal"
    (decode (octets [0x81]))
  let b ← checkDecodeError
    "decode: one reserved RSV bit is reservedBits with that bit"
    (decode (octets [0xC1, 0x00])) (.reservedBits 0x40)
  let b1 ← checkDecodeError
    "decode: a one-octet RSV1 header 0xC1 is already reservedBits 0x40"
    (decode (octets [0xC1])) (.reservedBits 0x40)
  let c ← checkDecodeError
    "decode: several reserved RSV bits are reservedBits with their mask"
    (decode (octets [0xB1, 0x00])) (.reservedBits 0x30)
  let d ← checkDecodeError
    "decode: reserved data opcode 0x3 is reservedOpcode 3"
    (decode (octets [0x83, 0x00])) (.reservedOpcode 0x03)
  let d1 ← checkDecodeError
    "decode: a one-octet reserved data opcode header 0x83 is already reservedOpcode 3"
    (decode (octets [0x83])) (.reservedOpcode 0x03)
  let e ← checkDecodeError
    "decode: reserved control opcode 0xB is reservedOpcode 11"
    (decode (octets [0x8B, 0x00])) (.reservedOpcode 0x0B)
  let f ← checkDecoded
    "decode: the pong opcode 0xA is the valid control for the reserved-opcode refusals"
    (decode (octets [0x8A, 0x00]))
    { fin := true, opcode := .pong, payload := ByteArray.empty } ByteArray.empty
  let g ← checkDecodeError
    "decode: a masked server frame is maskedFrame"
    (decode (octets [0x81, 0x80, 0x00, 0x00, 0x00, 0x00])) .maskedFrame
  let h ← checkDecoded
    "decode: the same frame unmasked is the control for the masked-frame refusal"
    (decode (octets [0x81, 0x00]))
    { fin := true, opcode := .text, payload := ByteArray.empty } ByteArray.empty
  let i ← checkDecodeError
    "decode: a ping with FIN clear is fragmentedControl ping"
    (decode (octets [0x09, 0x00])) (.fragmentedControl .ping)
  let j ← checkDecodeError
    "decode: a close with FIN clear is fragmentedControl close"
    (decode (octets [0x08, 0x00])) (.fragmentedControl .close)
  let k ← checkDecoded
    "decode: an unfragmented ping is the control for the fragmented-control refusals"
    (decode validPing)
    { fin := true, opcode := .ping, payload := ByteArray.empty } ByteArray.empty
  let l ← checkDecodeError
    "decode: a ping using the 16-bit length form is controlLengthForm ping"
    (decode (octets [0x89, 0x7E, 0x00, 0x00])) (.controlLengthForm .ping)
  let m ← checkDecodeError
    "decode: a pong using the 64-bit length form is controlLengthForm pong"
    (decode (rawBytes ([0x8A, 0x7F] ++ bigEndianOctets 0 8)))
    (.controlLengthForm .pong)
  let n ← checkDecoded
    "decode: a 125-octet ping payload is the control for the control-length refusals"
    (decode (rawBytes [0x89, 0x7D] ++ repeatedOctet 125 0x61))
    { fin := true, opcode := .ping, payload := repeatedOctet 125 0x61 } ByteArray.empty
  let o ← checkDecodeError
    "decode: a 16-bit length form announcing 125 is nonCanonicalLength extended16 125"
    (decode (rawBytes ([0x82, 0x7E] ++ bigEndianOctets 125 2)))
    (.nonCanonicalLength .extended16 125)
  let p ← checkDecodeError
    "decode: a 16-bit length form announcing 0 is nonCanonicalLength extended16 0"
    (decode (rawBytes ([0x82, 0x7E] ++ bigEndianOctets 0 2)))
    (.nonCanonicalLength .extended16 0)
  let q ← checkDecodeError
    "decode: a 64-bit length form announcing 65535 is nonCanonicalLength extended64 65535"
    (decode (rawBytes ([0x82, 0x7F] ++ bigEndianOctets 65535 8)))
    (.nonCanonicalLength .extended64 65535)
  let r ← checkDecoded
    "decode: a 16-bit form announcing 126 is the canonical control for the 16-bit refusal"
    (decode (peerFrame { fin := true, opcode := .binary, payload := rampPayload 126 }))
    { fin := true, opcode := .binary, payload := rampPayload 126 } ByteArray.empty
  let s ← checkDecodeError
    "decode: a 64-bit length with its top bit set is lengthHighBitSet"
    (decode (rawBytes ([0x82, 0x7F] ++ bigEndianOctets 0x8000000000000000 8)))
    (.lengthHighBitSet 0x8000000000000000)
  let t ← checkDecoded
    "decode: a canonical 64-bit length of 65536 is the control for the high-bit refusal"
    (decode (peerFrame { fin := true, opcode := .binary, payload := rampPayload 65536 }))
    { fin := true, opcode := .binary, payload := rampPayload 65536 } ByteArray.empty
  pure (a && a1 && b && b1 && c && d && d1 && e && f && g && h && i && j && k && l && m
    && n && o && p && q && r && s && t)

/-! ## Encode refusals -/

def checkEncodeRefusals : IO Bool := do
  let a ← checkEncodeError
    "encode: a three-octet mask key is invalidMaskKey 3"
    (octets [0x01, 0x02, 0x03]) textHello (.invalidMaskKey 3)
  let b ← checkEncodeError
    "encode: an empty mask key is invalidMaskKey 0"
    ByteArray.empty textHello (.invalidMaskKey 0)
  let c ← checkEncodeError
    "encode: a five-octet mask key is invalidMaskKey 5"
    (octets [0x01, 0x02, 0x03, 0x04, 0x05]) textHello (.invalidMaskKey 5)
  let d ← checkEncodedBytes
    "encode: a four-octet key is the control for the key-size refusals"
    keyFixed textHello
    (octets [0x81, 0x85, 0x01, 0x02, 0x03, 0x04, 0x49, 0x67, 0x6F, 0x68, 0x6E])
  let e ← checkEncodeError
    "encode: a fragmented ping is fragmentedControl ping"
    keyFixed { fin := false, opcode := .ping, payload := ByteArray.empty }
    (.fragmentedControl .ping)
  let f ← checkEncodeError
    "encode: a fragmented close is fragmentedControl close"
    keyFixed { fin := false, opcode := .close, payload := ByteArray.empty }
    (.fragmentedControl .close)
  let g ← checkEncodedAccepted
    "encode: an unfragmented ping is the control for the fragmented-control refusal"
    keyFixed { fin := true, opcode := .ping, payload := ByteArray.empty }
  let h ← checkEncodeError
    "encode: a 126-octet ping payload is controlPayloadTooLarge ping 126"
    keyFixed { fin := true, opcode := .ping, payload := repeatedOctet 126 0x61 }
    (.controlPayloadTooLarge .ping 126)
  let i ← checkRoundTrip
    "encode: a 125-octet ping payload is the control for the control-payload refusal"
    keyFixed { fin := true, opcode := .ping, payload := repeatedOctet 125 0x61 }
  pure (a && b && c && d && e && f && g && h && i)

/-! ## Close values and refusals -/

def closePayloadBytes (code : Nat) : ByteArray :=
  rawBytes (bigEndianOctets code 2)

def closeFrameOf (code : Nat) (reason : String) : Frame :=
  { fin := true, opcode := .close, payload := closePayloadBytes code ++ utf8 reason }

def checkCloseValues : IO Bool := do
  let emptyClose : Frame :=
    { fin := true, opcode := .close, payload := ByteArray.empty }
  let byeClose := closeFrameOf 1000 "bye"
  let a ← checkCloseFrameOk
    "close: no code and no reason builds an empty close payload"
    none "" emptyClose
  let b ← checkCloseFrameOk
    "close: a status code is written big-endian and the reason follows it as UTF-8"
    (some 1000) "bye" byeClose
  let c ← checkCloseInfo
    "closeInfo: an empty payload has no status code and an empty reason"
    emptyClose { code := none, reason := "" }
  let d ← checkCloseInfo
    "closeInfo: the first two octets are the status code and the rest the UTF-8 reason"
    byeClose { code := some 1000, reason := "bye" }
  let e ← checkCloseInfoError
    "closeInfo: a frame with a non-close opcode is notCloseFrame"
    { fin := true, opcode := .text, payload := utf8 "x" } (.notCloseFrame .text)
  let f ← checkRoundTrip
    "close: an empty close frame round-trips through the wire form" keyFixed emptyClose
  let g ← checkRoundTrip
    "close: a 1000 close with a reason round-trips through the wire form"
    keyFixed byeClose
  let h ← checkCloseFramePayload
    "close: closeFrame writes the big-endian code before the UTF-8 reason"
    (some 1000) "bye" (octets [0x03, 0xE8] ++ utf8 "bye")
  let i ← checkCloseFrameError
    "close: a reason without a status code is closeReasonWithoutCode"
    none "bye" .closeReasonWithoutCode
  pure (a && b && c && d && e && f && g && h && i)

def checkCloseReasonBoundaries : IO Bool := do
  let atLimit := String.ofList (List.replicate 123 'a')
  let overLimit := String.ofList (List.replicate 124 'a')
  let a ← (match closeFrame (some 1000) atLimit with
    | .ok frame => do
      let size ← checkEq
        "close: a 125-octet close payload is accepted" 125 frame.payload.size
      let payloadPrefix ← checkEqBytes
        "close: the accepted close payload starts with the big-endian code"
        (octets [0x03, 0xE8]) (frame.payload.extract 0 2)
      pure (size && payloadPrefix)
    | .error error => do
      reportFailure "close: a 125-octet close payload is accepted"
        s!"got the error {repr error}"
      pure false)
  let b ← checkCloseFrameError
    "close: a 126-octet close payload is controlPayloadTooLarge close 126"
    (some 1000) overLimit (.controlPayloadTooLarge .close 126)
  pure (a && b)

def checkClientCloseCodeAccepted (code : Nat) : IO Bool :=
  match closeFrame (some code) "" with
  | .ok frame => do
    let opcode ← checkEq
      s!"close: client close code {code} keeps the close opcode" Opcode.close frame.opcode
    let fin ← checkTrue s!"close: client close code {code} sets FIN" frame.fin
    let payload ← checkEqBytes
      s!"close: client close code {code} is written big-endian"
      (closePayloadBytes code) frame.payload
    pure (opcode && fin && payload)
  | .error error => do
    reportFailure s!"close: client close code {code} is accepted"
      s!"got the error {repr error}"
    pure false

def checkClientCloseCodeRejected (code : Nat) : IO Bool :=
  match closeFrame (some code) "" with
  | .error error =>
    checkEq s!"close: client close code {code} is refused" (.invalidCloseCode code) error
  | .ok frame => do
    reportFailure s!"close: client close code {code} is refused"
      s!"got {describeFrame frame}"
    pure false

def checkServerCloseCodeAccepted (code : Nat) : IO Bool := do
  let frame : Frame := closeFrameOf code ""
  let decoded ← checkDecoded
    s!"decode: server close code {code} is accepted"
    (decode (peerFrame frame)) frame ByteArray.empty
  let info ← checkCloseInfo
    s!"closeInfo: server close code {code} is accepted"
    frame { code := some code, reason := "" }
  pure (decoded && info)

def checkServerCloseCodeRejected (code : Nat) : IO Bool := do
  let frame : Frame := closeFrameOf code ""
  checkDecodeError s!"decode: server close code {code} is refused"
    (decode (peerFrame frame)) (.invalidCloseCode code)

def checkCloseCodeSets : IO Bool := do
  let mut allOk := true
  for code in [1000, 1001, 1002, 1003, 1007, 1010, 1011, 1012, 1013, 1014, 3000, 4999] do
    allOk := (← checkClientCloseCodeAccepted code) && allOk
  for code in [999, 1004, 1005, 1006, 1015, 1016, 2999, 5000] do
    allOk := (← checkClientCloseCodeRejected code) && allOk
  for code in [1000, 1003, 1007, 1011, 1014, 3000, 4999] do
    allOk := (← checkServerCloseCodeAccepted code) && allOk
  for code in [1004, 1005, 1006, 1010, 1015, 1016, 2999, 5000] do
    allOk := (← checkServerCloseCodeRejected code) && allOk
  allOk := (← checkCloseInfoError
    "closeInfo: the client-sent 1010 code is refused in the receive direction"
    (closeFrameOf 1010 "") (.invalidCloseCode 1010)) && allOk
  pure allOk

def checkEncodeClosePayloads : IO Bool := do
  let a ← checkEncodeError
    "encode: a one-octet close payload is closePayloadTooShort 1"
    keyFixed { fin := true, opcode := .close, payload := octets [0x03] }
    (.closePayloadTooShort 1)
  let b ← checkEncodeError
    "encode: a hand-built close with code 1005 is invalidCloseCode 1005"
    keyFixed { fin := true, opcode := .close, payload := closePayloadBytes 1005 }
    (.invalidCloseCode 1005)
  let c ← checkEncodeError
    "encode: a hand-built close with a non-UTF-8 reason is invalidCloseReason 1"
    keyFixed
    { fin := true, opcode := .close,
      payload := closePayloadBytes 1000 ++ rawBytes [0xFF] }
    (.invalidCloseReason 1)
  let d ← checkEncodedAccepted
    "encode: a hand-built close with the client-sent code 1010 is accepted"
    keyFixed { fin := true, opcode := .close, payload := closePayloadBytes 1010 }
  let e ← checkEncodedAccepted
    "encode: a hand-built close with code 1000 and a UTF-8 reason is accepted"
    keyFixed (closeFrameOf 1000 "ok")
  let f ← checkDecodeError
    "decode: a close payload with code 1005 is invalidCloseCode 1005"
    (decode (peerFrame (closeFrameOf 1005 ""))) (.invalidCloseCode 1005)
  let g ← checkDecodeError
    "decode: a close reason that is not valid UTF-8 is invalidCloseReason 1"
    (decode (peerFrame
      { fin := true, opcode := .close,
        payload := closePayloadBytes 1000 ++ rawBytes [0xFF] }))
    (.invalidCloseReason 1)
  let h ← checkDecoded
    "decode: a close with code 1000 and a UTF-8 reason is the control for these refusals"
    (decode (peerFrame (closeFrameOf 1000 "ok"))) (closeFrameOf 1000 "ok") ByteArray.empty
  let i ← checkDecodeError
    "decode: a one-octet close payload is closePayloadTooShort 1"
    (decode (peerFrame
      { fin := true, opcode := .close, payload := octets [0x03] }))
    (.closePayloadTooShort 1)
  pure (a && b && c && d && e && f && g && h && i)

/-! ## Incremental input and length bounds -/

def checkAllPrefixes (label : String) (full : ByteArray) : IO Bool := do
  let mut allOk := true
  for cut in [0:full.size] do
    allOk := (← checkIncomplete
      s!"decode: {label} cut at {cut} of {full.size} is incomplete"
      (decode (full.extract 0 cut))) && allOk
  pure allOk

def checkSelectedPrefixes (label : String) (full : ByteArray)
    (cuts : List Nat) : IO Bool := do
  let mut allOk := true
  for cut in cuts do
    allOk := (← checkIncomplete
      s!"decode: {label} cut at {cut} of {full.size} is incomplete"
      (decode (full.extract 0 cut))) && allOk
  pure allOk

def checkPrefixes : IO Bool := do
  let hello := peerFrame textHello
  let sixteen := peerFrame { fin := true, opcode := .binary, payload := rampPayload 126 }
  let ping := peerFrame { fin := true, opcode := .ping, payload := ByteArray.empty }
  let sixtyFour := peerFrame
    { fin := true, opcode := .binary, payload := rampPayload 65536 }
  let a ← checkAllPrefixes "the short text frame" hello
  let b ← checkAllPrefixes "the 16-bit length frame" sixteen
  let c ← checkAllPrefixes "the empty ping frame" ping
  let d ← checkSelectedPrefixes "the 64-bit length frame" sixtyFour
    [0, 1, 2, 3, 9, 10, 11, 12, 100, sixtyFour.size - 1]
  pure (a && b && c && d)

/-- `FrameError.payloadTooLarge` sits above 2^63 - 1 octets, which a check cannot allocate, so
the wire limit it guards is exercised from the receive side as the high-bit refusal and as
`incomplete` for a large announced length. No arbitrary payload cap applies below that. -/
def checkNoPayloadCap : IO Bool := do
  let a ← checkIncomplete
    "decode: a 64-bit length of 10,000,000 with no payload is incomplete, not a cap refusal"
    (decode (rawBytes ([0x82, 0x7F] ++ bigEndianOctets 10000000 8)))
  let b ← checkIncomplete
    "decode: a canonical 64-bit length of 65536 with no payload is incomplete"
    (decode (rawBytes ([0x82, 0x7F] ++ bigEndianOctets 65536 8)))
  pure (a && b)

/-! ## Server direction: unmasked encoding and masked decoding -/

/-- The public server encoder's bytes for one frame, checked against an exact unmasked wire
vector. -/
def checkServerEncodedBytes (label : String) (frame : Frame)
    (expected : ByteArray) : IO Bool :=
  match encodeServer frame with
  | .ok actual => checkEqBytes label expected actual
  | .error error => do
    reportFailure label s!"expected {describeBytes expected}, got the error {repr error}"
    pure false

def checkServerEncodedPrefix (label : String) (frame : Frame) (count : Nat)
    (expected : ByteArray) : IO Bool :=
  match encodeServer frame with
  | .ok actual => checkEqBytes label expected (actual.extract 0 count)
  | .error error => do
    reportFailure label
      s!"expected the prefix {describeBytes expected}, got the error {repr error}"
    pure false

def checkServerEncodeError (label : String) (frame : Frame)
    (expected : FrameError) : IO Bool :=
  match encodeServer frame with
  | .error actual => checkEq label expected actual
  | .ok actual => do
    reportFailure label s!"expected the error {repr expected}, got {describeBytes actual}"
    pure false

/-- One masked client frame in the canonical length form, for the decoder checks. The mask key
is written after the length field and every payload octet is XORed with the key octet at the
same payload-relative position. -/
def maskedClientFrame (frame : Frame) (key : ByteArray) : ByteArray :=
  let count := frame.payload.size
  let first :=
    (if frame.fin then (0x80 : UInt8) else 0x00) ||| Opcode.toCode frame.opcode
  let header :=
    if count ≤ 125 then
      rawBytes [first, 0x80 ||| UInt8.ofNat count]
    else if count ≤ 65535 then
      rawBytes ([first, 0x80 ||| 0x7E] ++ bigEndianOctets count 2)
    else
      rawBytes ([first, 0x80 ||| 0x7F] ++ bigEndianOctets count 8)
  header ++ key ++ xorPayload key frame.payload

def checkClientToServerRoundTrip (label : String) (key : ByteArray)
    (frame : Frame) : IO Bool :=
  match encode key frame with
  | .error error => do
    reportFailure label s!"the client encoder refused a valid frame: {repr error}"
    pure false
  | .ok encoded => checkDecoded label (decodeClient encoded) frame ByteArray.empty

def checkServerFrameDecodedByClient (label : String) (frame : Frame) : IO Bool :=
  match encodeServer frame with
  | .error error => do
    reportFailure label s!"the server encoder refused a valid frame: {repr error}"
    pure false
  | .ok encoded => checkDecoded label (decode encoded) frame ByteArray.empty

def checkCloseInfoFromClient (label : String) (frame : Frame)
    (expected : CloseInfo) : IO Bool :=
  match closeInfoFromClient frame with
  | .ok actual => checkEq label expected actual
  | .error error => do
    reportFailure label s!"expected {repr expected}, got the error {repr error}"
    pure false

def checkCloseInfoFromClientError (label : String) (frame : Frame)
    (expected : FrameError) : IO Bool :=
  match closeInfoFromClient frame with
  | .error actual => checkEq label expected actual
  | .ok actual => do
    reportFailure label s!"expected the error {repr expected}, got {repr actual}"
    pure false

def checkAllPrefixesServer (label : String) (full : ByteArray) : IO Bool := do
  let mut allOk := true
  for cut in [0:full.size] do
    allOk := (← checkIncomplete
      s!"decodeClient: {label} cut at {cut} of {full.size} is incomplete"
      (decodeClient (full.extract 0 cut))) && allOk
  pure allOk

/-! ### Server encoder vectors -/

def checkServerEncodeVectors : IO Bool := do
  let a ← checkServerEncodedBytes
    "encodeServer: text `Hello` is the unmasked §5.7 frame"
    textHello (octets [0x81, 0x05, 0x48, 0x65, 0x6C, 0x6C, 0x6F])
  let b ← checkServerEncodedBytes
    "encodeServer: an empty ping clears the mask bit and writes no key"
    { fin := true, opcode := .ping, payload := ByteArray.empty }
    (octets [0x89, 0x00])
  let c ← checkServerEncodedBytes
    "encodeServer: a pong writes its payload unmasked directly after the header"
    { fin := true, opcode := .pong, payload := utf8 "Hi" }
    (octets [0x8A, 0x02, 0x48, 0x69])
  let d ← checkServerEncodedPrefix
    "encodeServer: a 125-octet payload uses the 7-bit form with the mask bit clear"
    { fin := true, opcode := .binary, payload := rampPayload 125 } 2 (octets [0x82, 0x7D])
  let e ← checkServerEncodedPrefix
    "encodeServer: a 126-octet payload uses the 16-bit form with the mask bit clear"
    { fin := true, opcode := .binary, payload := rampPayload 126 } 4
    (octets [0x82, 0x7E, 0x00, 0x7E])
  let f ← checkServerEncodedPrefix
    "encodeServer: a 65536-octet payload uses the 64-bit form with the mask bit clear"
    { fin := true, opcode := .binary, payload := rampPayload 65536 } 10
    (octets [0x82, 0x7F, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00])
  let g ← checkServerEncodedBytes
    "encodeServer: the 126-octet bytes equal the check's canonical unmasked peer frame"
    { fin := true, opcode := .binary, payload := rampPayload 126 }
    (peerFrame { fin := true, opcode := .binary, payload := rampPayload 126 })
  pure (a && b && c && d && e && f && g)

def checkServerEncodeRefusals : IO Bool := do
  let a ← checkServerEncodeError
    "encodeServer: a fragmented ping is fragmentedControl ping"
    { fin := false, opcode := .ping, payload := ByteArray.empty } (.fragmentedControl .ping)
  let b ← checkServerEncodeError
    "encodeServer: a fragmented close is fragmentedControl close"
    { fin := false, opcode := .close, payload := ByteArray.empty } (.fragmentedControl .close)
  let c ← checkServerEncodeError
    "encodeServer: a 126-octet ping payload is controlPayloadTooLarge ping 126"
    { fin := true, opcode := .ping, payload := repeatedOctet 126 0x61 }
    (.controlPayloadTooLarge .ping 126)
  let d ← checkServerEncodedBytes
    "encodeServer: an unfragmented empty ping is the control for the control refusals"
    { fin := true, opcode := .ping, payload := ByteArray.empty } (octets [0x89, 0x00])
  let e ← checkServerEncodeError
    "encodeServer: a close with the client-sent code 1010 is invalidCloseCode 1010"
    (closeFrameOf 1010 "") (.invalidCloseCode 1010)
  let f ← checkServerEncodedBytes
    "encodeServer: a close with code 1000 and a UTF-8 reason is the control for 1010"
    (closeFrameOf 1000 "bye") (octets [0x88, 0x05, 0x03, 0xE8] ++ utf8 "bye")
  let g ← checkServerEncodeError
    "encodeServer: a one-octet close payload is closePayloadTooShort 1"
    { fin := true, opcode := .close, payload := octets [0x03] } (.closePayloadTooShort 1)
  let h ← checkServerEncodeError
    "encodeServer: a hand-built close with code 1005 is invalidCloseCode 1005"
    { fin := true, opcode := .close, payload := closePayloadBytes 1005 }
    (.invalidCloseCode 1005)
  let i ← checkServerEncodeError
    "encodeServer: a hand-built close with a non-UTF-8 reason is invalidCloseReason 1"
    { fin := true, opcode := .close, payload := closePayloadBytes 1000 ++ rawBytes [0xFF] }
    (.invalidCloseReason 1)
  pure (a && b && c && d && e && f && g && h && i)

/-! ### Server decoder vectors -/

def checkServerDecodeVectors : IO Bool := do
  let a ← checkDecoded
    "decodeClient: the §5.7 masked text `Hello` unmasks to the complete frame"
    (decodeClient
      (octets [0x81, 0x85, 0x37, 0xFA, 0x21, 0x3D, 0x7F, 0x9F, 0x4D, 0x51, 0x58]))
    textHello ByteArray.empty
  let b ← checkDecoded
    "decodeClient: a masked empty ping unmasks to an empty payload"
    (decodeClient (octets [0x89, 0x80, 0x01, 0x02, 0x03, 0x04]))
    { fin := true, opcode := .ping, payload := ByteArray.empty } ByteArray.empty
  let c ← checkDecoded
    "decodeClient: a masked pong unmasks from the first payload octet, not the frame start"
    (decodeClient (octets [0x8A, 0x82, 0x01, 0x02, 0x03, 0x04, 0x49, 0x6B]))
    { fin := true, opcode := .pong, payload := utf8 "Hi" } ByteArray.empty
  let d ← checkDecoded
    "decodeClient: a six-octet payload cycles the key again at payload offset four"
    (decodeClient
      (octets [0x82, 0x86, 0x01, 0x02, 0x03, 0x04, 0x01, 0x03, 0x01, 0x07, 0x05, 0x07]))
    { fin := true, opcode := .binary, payload := octets [0x00, 0x01, 0x02, 0x03, 0x04, 0x05] }
    ByteArray.empty
  let e ← checkDecoded
    "decodeClient: a masked 16-bit length places the key after the extended length"
    (decodeClient (maskedClientFrame
      { fin := true, opcode := .binary, payload := rampPayload 126 } keyFixed))
    { fin := true, opcode := .binary, payload := rampPayload 126 } ByteArray.empty
  let f ← checkDecoded
    "decodeClient: a masked 64-bit length places the key after the extended length"
    (decodeClient (maskedClientFrame
      { fin := true, opcode := .binary, payload := rampPayload 65536 } keyFixed))
    { fin := true, opcode := .binary, payload := rampPayload 65536 } ByteArray.empty
  pure (a && b && c && d && e && f)

def checkServerMaskHandling : IO Bool := do
  let helloMasked :=
    octets [0x81, 0x85, 0x37, 0xFA, 0x21, 0x3D, 0x7F, 0x9F, 0x4D, 0x51, 0x58]
  let a ← checkDecoded
    "decodeClient: a masked text frame is the control for the unmasked refusal"
    (decodeClient helloMasked) textHello ByteArray.empty
  let b ← checkDecodeError
    "decodeClient: the same frame with the mask bit clear is unmaskedFrame"
    (decodeClient (octets [0x81, 0x05, 0x48, 0x65, 0x6C, 0x6C, 0x6F])) .unmaskedFrame
  let c ← checkDecodeError
    "decodeClient: an unmasked empty text frame is unmaskedFrame"
    (decodeClient (octets [0x81, 0x00])) .unmaskedFrame
  let d ← checkIncomplete
    "decodeClient: an empty input is incomplete"
    (decodeClient ByteArray.empty)
  let e ← checkDecoded
    "decodeClient: a masked frame followed by bytes leaves them as rest"
    (decodeClient (helloMasked ++ octets [0xDE, 0xAD]))
    textHello (octets [0xDE, 0xAD])
  let f ← checkDecoded
    "decodeClient: two masked frames in one input stay two frames"
    (decodeClient (helloMasked ++ maskedClientFrame textHello keyFixed))
    textHello (maskedClientFrame textHello keyFixed)
  pure (a && b && c && d && e && f)

def checkServerPrefixes : IO Bool := do
  let helloMasked :=
    octets [0x81, 0x85, 0x37, 0xFA, 0x21, 0x3D, 0x7F, 0x9F, 0x4D, 0x51, 0x58]
  let sixteenMasked := maskedClientFrame
    { fin := true, opcode := .binary, payload := rampPayload 126 } keyFixed
  let a ← checkAllPrefixesServer "the masked short text frame" helloMasked
  let b ← checkAllPrefixesServer "the masked 16-bit length frame" sixteenMasked
  pure (a && b)

/-! ### Server decoder refusals -/

def checkServerDecodeRefusals : IO Bool := do
  let a ← checkDecodeError
    "decodeClient: a masked reserved data opcode 0x3 is reservedOpcode 3"
    (decodeClient (octets [0x83, 0x80])) (.reservedOpcode 0x03)
  let b ← checkDecodeError
    "decodeClient: a masked frame with RSV1 set is reservedBits 0x40"
    (decodeClient (octets [0xC1, 0x80])) (.reservedBits 0x40)
  let c ← checkDecodeError
    "decodeClient: a masked fragmented ping is fragmentedControl ping"
    (decodeClient (octets [0x09, 0x80])) (.fragmentedControl .ping)
  let d ← checkDecodeError
    "decodeClient: a masked ping using the 16-bit length form is controlLengthForm ping"
    (decodeClient (octets [0x89, 0xFE, 0x00, 0x7E])) (.controlLengthForm .ping)
  let e ← checkDecodeError
    "decodeClient: a masked 16-bit form announcing 125 is nonCanonicalLength extended16 125"
    (decodeClient (rawBytes ([0x82, 0xFE] ++ bigEndianOctets 125 2)))
    (.nonCanonicalLength .extended16 125)
  let f ← checkDecodeError
    "decodeClient: a masked 64-bit length with its top bit set is lengthHighBitSet"
    (decodeClient (rawBytes ([0x82, 0xFF] ++ bigEndianOctets 0x8000000000000000 8)))
    (.lengthHighBitSet 0x8000000000000000)
  pure (a && b && c && d && e && f)

def checkServerCloseHandling : IO Bool := do
  let a ← checkDecoded
    "decodeClient: a masked close with the client-sent code 1010 is accepted"
    (decodeClient (maskedClientFrame (closeFrameOf 1010 "") keyFixed))
    (closeFrameOf 1010 "") ByteArray.empty
  let b ← checkCloseInfoFromClient
    "closeInfoFromClient: the received 1010 code is accepted and interpreted"
    (closeFrameOf 1010 "") { code := some 1010, reason := "" }
  let c ← checkDecodeError
    "decodeClient: a masked close with code 1005 is invalidCloseCode 1005"
    (decodeClient (maskedClientFrame (closeFrameOf 1005 "") keyFixed))
    (.invalidCloseCode 1005)
  let d ← checkDecodeError
    "decodeClient: a masked close with a non-UTF-8 reason is invalidCloseReason 1"
    (decodeClient (maskedClientFrame
      { fin := true, opcode := .close,
        payload := closePayloadBytes 1000 ++ rawBytes [0xFF] } keyFixed))
    (.invalidCloseReason 1)
  let e ← checkDecodeError
    "decodeClient: a masked one-octet close payload is closePayloadTooShort 1"
    (decodeClient (maskedClientFrame
      { fin := true, opcode := .close, payload := octets [0x03] } keyFixed))
    (.closePayloadTooShort 1)
  let f ← checkDecoded
    "decodeClient: a masked close with code 1000 and a UTF-8 reason is the control"
    (decodeClient (maskedClientFrame (closeFrameOf 1000 "ok") keyFixed))
    (closeFrameOf 1000 "ok") ByteArray.empty
  let g ← checkCloseInfoFromClient
    "closeInfoFromClient: a close with code 1000 and a UTF-8 reason is interpreted"
    (closeFrameOf 1000 "ok") { code := some 1000, reason := "ok" }
  let h ← checkCloseInfoFromClientError
    "closeInfoFromClient: a frame with a non-close opcode is notCloseFrame"
    { fin := true, opcode := .text, payload := utf8 "x" } (.notCloseFrame .text)
  let i ← checkCloseInfoFromClientError
    "closeInfoFromClient: a hand-built 1005 close is invalidCloseCode 1005"
    (closeFrameOf 1005 "") (.invalidCloseCode 1005)
  pure (a && b && c && d && e && f && g && h && i)

/-! ### Cross-direction round trips -/

def serverRoundTripFrames : List (String × Frame) :=
  [ ("an empty text payload",
      { fin := true, opcode := .text, payload := ByteArray.empty }),
    ("a 125-octet text payload",
      { fin := true, opcode := .text, payload := rampPayload 125 }),
    ("a 126-octet binary payload",
      { fin := true, opcode := .binary, payload := rampPayload 126 }),
    ("a 65536-octet binary payload",
      { fin := true, opcode := .binary, payload := rampPayload 65536 }),
    ("a first text fragment",
      { fin := false, opcode := .text, payload := utf8 "Hel" }),
    ("a last continuation fragment",
      { fin := true, opcode := .continuation, payload := utf8 "!" }),
    ("an empty ping",
      { fin := true, opcode := .ping, payload := ByteArray.empty }),
    ("a pong with a payload",
      { fin := true, opcode := .pong, payload := utf8 "Hi" }) ]

def checkServerRoundTrips : IO Bool := do
  let mut allOk := true
  for entry in serverRoundTripFrames do
    allOk := (← checkClientToServerRoundTrip
      ("encode/decodeClient: " ++ entry.1) keyFixed entry.2) && allOk
    allOk := (← checkServerFrameDecodedByClient
      ("encodeServer/decode: " ++ entry.1) entry.2) && allOk
  pure allOk

end FrameCheck

open FrameCheck

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkWireVectors) && allOk
  allOk := (← checkLengthFormVectors) && allOk
  allOk := (← checkRoundTrips) && allOk
  allOk := (← checkFragments) && allOk
  allOk := (← checkDecodeRefusals) && allOk
  allOk := (← checkEncodeRefusals) && allOk
  allOk := (← checkCloseValues) && allOk
  allOk := (← checkCloseCodeSets) && allOk
  allOk := (← checkEncodeClosePayloads) && allOk
  allOk := (← checkCloseReasonBoundaries) && allOk
  allOk := (← checkPrefixes) && allOk
  allOk := (← checkNoPayloadCap) && allOk
  allOk := (← checkServerEncodeVectors) && allOk
  allOk := (← checkServerEncodeRefusals) && allOk
  allOk := (← checkServerDecodeVectors) && allOk
  allOk := (← checkServerMaskHandling) && allOk
  allOk := (← checkServerPrefixes) && allOk
  allOk := (← checkServerDecodeRefusals) && allOk
  allOk := (← checkServerCloseHandling) && allOk
  allOk := (← checkServerRoundTrips) && allOk
  if allOk then
    IO.println "websocket frame check: all assertions passed"
  else
    throw (IO.userError "websocket frame check: at least one assertion failed")

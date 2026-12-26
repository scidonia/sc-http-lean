/-
  Benchmark: HTTP/3 frame decoding through `Http.H3.Frame.decodeHeader` and
  `Http.H3.Frame.decode`.

  The workload is one fixed in-memory buffer of four representative frames - SETTINGS,
  HEADERS with a field section, DATA, and GOAWAY - decoded repeatedly. Each call decodes
  all four frames and headers from a rotation selected by the iteration index, so the
  compiler cannot time a cached closed result. No socket, file, or clock other than the
  harness timer is used.
-/
import Http.H3.Frame
import Bench

/-- Four back-to-back frames at offsets 0, 7, 24, and 31. -/
private def frameBytes : ByteArray := ByteArray.mk #[
  -- SETTINGS: type 0x04, length 5, QPACK_MAX_TABLE_CAPACITY = 4096,
  -- QPACK_BLOCKED_STREAMS = 16
  0x04, 0x05, 0x01, 0x50, 0x00, 0x07, 0x10,
  -- HEADERS: type 0x01, length 15, QPACK field section [(:path, /index.html)]
  0x01, 0x0f, 0x00, 0x00, 0x51, 0x0b,
  0x2f, 0x69, 0x6e, 0x64, 0x65, 0x78, 0x2e, 0x68, 0x74, 0x6d, 0x6c,
  -- DATA: type 0x00, length 5, payload "hello"
  0x00, 0x05, 0x68, 0x65, 0x6c, 0x6c, 0x6f,
  -- GOAWAY: type 0x07, length 1, last processed client bidi stream 12
  0x07, 0x01, 0x0c
]

private def offsets : Array Nat := #[0, 7, 24, 31]

/-- The four frame offsets in each of the four rotations, built once at startup. -/
private def rotations : Array (Array Nat) :=
  #[0, 1, 2, 3].map fun shift =>
    #[0, 1, 2, 3].map fun j =>
      offsets[(shift + j) % offsets.size]!

private def preconditionHeader : IO Unit := do
  if frameBytes.size != 34 then
    throw (IO.userError s!"frame buffer is {frameBytes.size} octets, expected 34")
  for offset in offsets do
    match Http.H3.Frame.decodeHeader frameBytes offset with
    | .ok (header, _) =>
      if header.length == 0 then
        throw (IO.userError s!"frame header at {offset} announced an empty payload")
    | .error e =>
      throw (IO.userError s!"frame header at {offset} refused: {reprStr e}")

private def preconditionDecode : IO Unit := do
  if frameBytes.size != 34 then
    throw (IO.userError s!"frame buffer is {frameBytes.size} octets, expected 34")
  for offset in offsets do
    match Http.H3.Frame.decode frameBytes offset with
    | .ok (_, consumed) =>
      if consumed <= offset then
        throw (IO.userError s!"frame at {offset} consumed no octets")
    | .error e =>
      throw (IO.userError s!"frame at {offset} refused: {reprStr e}")

private def opHeader (i : Nat) : Nat :=
  let rotated := rotations[i % rotations.size]!
  if rotated.all fun offset =>
      match Http.H3.Frame.decodeHeader frameBytes offset with
      | .ok _ => true
      | .error _ => false then 1 else 0

private def opDecode (i : Nat) : Nat :=
  let rotated := rotations[i % rotations.size]!
  if rotated.all fun offset =>
      match Http.H3.Frame.decode frameBytes offset with
      | .ok _ => true
      | .error _ => false then 1 else 0

def main : IO UInt32 :=
  Bench.run "bench-h3-frame-decode" #[
    {
      name := "decodeHeader"
      precondition := preconditionHeader
      op := opHeader
    },
    {
      name := "decode"
      precondition := preconditionDecode
      op := opDecode
    }
  ]

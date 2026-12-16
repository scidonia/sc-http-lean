/-
  Benchmark: HTTP/2 frame decoding through `Http.H2.Codec.decodeHeader` and
  `Http.H2.Codec.decode`.

  The workload is one fixed in-memory buffer of four representative frames — SETTINGS,
  HEADERS with a field block, DATA, and WINDOW_UPDATE — decoded repeatedly. Each call decodes
  all four frames and headers from a rotation selected by the iteration index, so the compiler
  cannot time a cached closed result. No socket, file, or clock other than the harness timer is
  used.
-/
import Http.H2.Codec.Frame
import Bench

/-- Four back-to-back frames at offsets 0, 15, 40, and 54. -/
private def frameBytes : ByteArray := ByteArray.mk #[
  -- SETTINGS: length 6, stream 0, SETTINGS_MAX_CONCURRENT_STREAMS = 100
  0x00, 0x00, 0x06, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00,
  0x00, 0x03, 0x00, 0x00, 0x00, 0x64,
  -- HEADERS: length 16, stream 1, END_STREAM | END_HEADERS, field block
  0x00, 0x00, 0x10, 0x01, 0x05, 0x00, 0x00, 0x00, 0x01,
  0x82, 0x87, 0x84, 0x41, 0x0b,
  0x65, 0x78, 0x61, 0x6d, 0x70, 0x6c, 0x65, 0x2e, 0x63, 0x6f, 0x6d,
  -- DATA: length 5, stream 1, END_STREAM, payload "hello"
  0x00, 0x00, 0x05, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
  0x68, 0x65, 0x6c, 0x6c, 0x6f,
  -- WINDOW_UPDATE: length 4, stream 1, increment 65535
  0x00, 0x00, 0x04, 0x08, 0x00, 0x00, 0x00, 0x00, 0x01,
  0x00, 0x00, 0xff, 0xff
]

private def offsets : Array Nat := #[0, 15, 40, 54]

/-- The four frame offsets in each of the four rotations, built once at startup. -/
private def rotations : Array (Array Nat) :=
  #[0, 1, 2, 3].map fun shift =>
    #[0, 1, 2, 3].map fun j =>
      offsets[(shift + j) % offsets.size]!

private def preconditionHeader : IO Unit := do
  if frameBytes.size != 67 then
    throw (IO.userError s!"frame buffer is {frameBytes.size} octets, expected 67")
  for offset in offsets do
    match Http.H2.Codec.decodeHeader frameBytes offset with
    | .ok header =>
      if header.length == 0 then
        throw (IO.userError s!"frame header at {offset} announced an empty payload")
    | .error e =>
      throw (IO.userError s!"frame header at {offset} refused: {reprStr e}")

private def preconditionDecode : IO Unit := do
  if frameBytes.size != 67 then
    throw (IO.userError s!"frame buffer is {frameBytes.size} octets, expected 67")
  for offset in offsets do
    match Http.H2.Codec.decode frameBytes offset with
    | .ok (_, consumed) =>
      if consumed <= offset then
        throw (IO.userError s!"frame at {offset} consumed no octets")
    | .error e =>
      throw (IO.userError s!"frame at {offset} refused: {reprStr e}")

private def opHeader (i : Nat) : Nat :=
  let rotated := rotations[i % rotations.size]!
  if rotated.all fun offset =>
      match Http.H2.Codec.decodeHeader frameBytes offset with
      | .ok _ => true
      | .error _ => false then 1 else 0

private def opDecode (i : Nat) : Nat :=
  let rotated := rotations[i % rotations.size]!
  if rotated.all fun offset =>
      match Http.H2.Codec.decode frameBytes offset with
      | .ok _ => true
      | .error _ => false then 1 else 0

def main : IO UInt32 :=
  Bench.run "bench-h2-frame-decode" #[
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

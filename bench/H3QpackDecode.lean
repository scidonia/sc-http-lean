/-
  Benchmark: QPACK field-section decoding through `Http.H3.Qpack.Decoder.decodeFieldSection`
  and `Http.H3.Qpack.Decoder.feedEncoderStream`.

  The workload decodes one of four fixed static/literal blocks against a fresh decoder state,
  or feeds a fixed encoder-stream chunk carrying one dynamic insert and decodes the fixed
  dynamic-reference field section against a fresh state. The iteration index selects the input
  so the compiler cannot time a cached closed result; every call starts from a fresh deterministic
  state. No socket, file, or clock other than the harness timer is used.
-/
import Http.H3.Qpack
import Bench

private def field (name value : String) : Http.H3.Field :=
  ⟨name.toUTF8, value.toUTF8⟩

private def b1Section : ByteArray := ByteArray.mk #[
  0x00, 0x00, 0x51, 0x0b,
  0x2f, 0x69, 0x6e, 0x64, 0x65, 0x78, 0x2e, 0x68, 0x74, 0x6d, 0x6c
]

private def getSection : ByteArray := ByteArray.mk #[0x00, 0x00, 0xd1]

private def statusSection : ByteArray :=
  ByteArray.mk #[0x00, 0x00, 0x5f, 0x09, 0x03] ++ "418".toUTF8

private def customSection : ByteArray :=
  ByteArray.mk #[0x00, 0x00, 0x27, 0x01] ++ "x-custom".toUTF8 ++
    ByteArray.mk #[0x05] ++ "value".toUTF8

private def staticBlocks : Array (ByteArray × Array Http.H3.Field) := #[
  (b1Section, #[field ":path" "/index.html"]),
  (getSection, #[field ":method" "GET"]),
  (statusSection, #[field ":status" "418"]),
  (customSection, #[field "x-custom" "value"])
]

private def dynamicValues : Array String := #[
  "bench0.example", "bench1.example", "bench2.example", "bench3.example"
]

/-- Set Dynamic Table Capacity 220, then Insert With Name Reference T=1 static index 0
(:authority) with a 14-octet literal value. -/
private def dynamicEncoderPrefix : ByteArray := ByteArray.mk #[
  0x3f, 0xbd, 0x01,
  0xc0, 0x0e
]

/-- Required Insert Count 1 (encoded 2 against maximum capacity 220), Delta Base 0, and one
indexed dynamic field line at relative index 0 against Base 1. -/
private def dynamicSection : ByteArray := ByteArray.mk #[0x02, 0x00, 0x80]

private def dynamicChunks : Array (ByteArray × ByteArray) :=
  dynamicValues.map fun value => (dynamicEncoderPrefix ++ value.toUTF8, dynamicSection)

private def preconditionStatic : IO Unit := do
  for index in [0:staticBlocks.size] do
    let (block, expected) := staticBlocks[index]!
    match Http.H3.Qpack.Decoder.decodeFieldSection
        (Http.H3.Qpack.Decoder.new 0 0 none) (4 + index * 4) block with
    | .ok result =>
      if result.blocked || result.fields != expected || result.requiredInsertCount != 0 then
        throw (IO.userError
          s!"static field section {index} did not decode to the {expected.size} expected fields")
    | .error e =>
      throw (IO.userError s!"static field section {index} refused: {reprStr e}")

private def preconditionDynamic : IO Unit := do
  for index in [0:dynamicChunks.size] do
    let (chunk, fieldSection) := dynamicChunks[index]!
    let expected := #[field ":authority" (dynamicValues[index]!)]
    match Http.H3.Qpack.Decoder.feedEncoderStream
        (Http.H3.Qpack.Decoder.new 220 2 none) chunk with
    | .error e =>
      throw (IO.userError s!"dynamic encoder chunk {index} refused: {reprStr e}")
    | .ok fed =>
      if fed.state.table.insertCount != 1 then
        throw (IO.userError
          s!"dynamic encoder chunk {index} left insert count {fed.state.table.insertCount}, expected 1")
      match Http.H3.Qpack.Decoder.decodeFieldSection fed.state (4 + index * 4) fieldSection with
      | .ok result =>
        if result.blocked || result.fields != expected || result.requiredInsertCount != 1 then
          throw (IO.userError
            s!"dynamic field section {index} did not decode to the inserted field")
      | .error e =>
        throw (IO.userError s!"dynamic field section {index} refused: {reprStr e}")

private def opStatic (i : Nat) : Nat :=
  let index := i % staticBlocks.size
  let (block, expected) := staticBlocks[index]!
  match Http.H3.Qpack.Decoder.decodeFieldSection
      (Http.H3.Qpack.Decoder.new 0 0 none) (4 + index * 4) block with
  | .ok result =>
    if !result.blocked && result.fields.size == expected.size then 1 else 0
  | .error _ => 0

private def opDynamic (i : Nat) : Nat :=
  let index := i % dynamicChunks.size
  let (chunk, fieldSection) := dynamicChunks[index]!
  match Http.H3.Qpack.Decoder.feedEncoderStream
      (Http.H3.Qpack.Decoder.new 220 2 none) chunk with
  | .ok fed =>
    match Http.H3.Qpack.Decoder.decodeFieldSection fed.state (4 + index * 4) fieldSection with
    | .ok result =>
      if !result.blocked && result.fields.size == 1 then 1 else 0
    | .error _ => 0
  | .error _ => 0

def main : IO UInt32 :=
  Bench.run "bench-h3-qpack-decode" #[
    {
      name := "decodeFieldSection"
      precondition := preconditionStatic
      op := opStatic
    },
    {
      name := "decodeDynamicInsert"
      precondition := preconditionDynamic
      op := opDynamic
    }
  ]

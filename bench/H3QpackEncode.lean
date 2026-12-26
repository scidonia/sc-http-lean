/-
  Benchmark: QPACK field-section encoding through `Http.H3.Qpack.Encoder.encodeFieldSection`.

  The workload is a fixed set of header lists encoded by the static-table/literal-only
  encoder, which carries no dynamic table state. The iteration index selects one of the fixed
  lists so the compiler cannot time a cached closed result. No socket, file, or clock other
  than the harness timer is used.
-/
import Http.H3.Qpack
import Bench

private def field (name value : String) : Http.H3.Field :=
  ⟨name.toUTF8, value.toUTF8⟩

private def headersFor (tag : String) : Array Http.H3.Field := #[
  field ":method" "GET",
  field ":scheme" "https",
  field ":authority" "bench.example",
  field ":path" s!"/bench/h3/qpack/{tag}",
  field "user-agent" "sc-http-bench/0.1",
  field "accept" "*/*",
  field "content-type" "application/json",
  field "cache-control" "no-cache",
  field "x-bench-field" "repeatable-value"
]

private def headerLists : Array (Array Http.H3.Field) :=
  #["0", "1", "2", "3"].map headersFor

private def precondition : IO Unit := do
  for index in [0:headerLists.size] do
    let expected := headerLists[index]!
    match Http.H3.Qpack.Encoder.encodeFieldSection expected with
    | .ok block =>
      if block.size < 2 || block.get! 0 != 0x00 || block.get! 1 != 0x00 then
        throw (IO.userError s!"encoded field section {index} lacks the 00 00 prefix")
      match Http.H3.Qpack.Decoder.decodeFieldSection
          (Http.H3.Qpack.Decoder.new 0 0 none) (4 + index * 4) block with
      | .ok decoded =>
        if decoded.blocked || decoded.fields != expected then
          throw (IO.userError
            s!"decoded field section {index} did not match the {expected.size} encoded fields")
      | .error e =>
        throw (IO.userError s!"encoded field section {index} refused by decoder: {reprStr e}")
    | .error e =>
      throw (IO.userError s!"header list {index} refused: {reprStr e}")

private def op (i : Nat) : Nat :=
  let headers := headerLists[i % headerLists.size]!
  match Http.H3.Qpack.Encoder.encodeFieldSection headers with
  | .ok block => if block.size > 0 then 1 else 0
  | .error _ => 0

def main : IO UInt32 :=
  Bench.run "bench-h3-qpack-encode" #[{
    name := "encodeFieldSection"
    precondition := precondition
    op := op
  }]

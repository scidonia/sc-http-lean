/-
  Benchmark: HPACK header-block decoding through `Http.H2.Codec.Hpack.decodeHeaders`.

  The fixed header lists are encoded once at startup into fixed blocks; the workload decodes
  one block repeatedly against a fresh default dynamic table, selecting the block by the
  iteration index so the compiler cannot time a cached closed result. No socket, file, or clock
  other than the harness timer is used.
-/
import Http.H2.Codec.Bytes.Slice
import Http.H2.Codec.Hpack.Encode
import Http.H2.Codec.Hpack.Decode
import Bench

private def field (name value : String) : Http.H2.Codec.Hpack.HeaderField :=
  ⟨name.toUTF8, value.toUTF8⟩

private def headersFor (tag : String) : Array Http.H2.Codec.Hpack.HeaderField := #[
  field ":method" "GET",
  field ":scheme" "https",
  field ":path" s!"/bench/hpack/{tag}",
  field ":authority" "bench.example",
  field "user-agent" "sc-http-bench/0.1",
  field "accept" "*/*",
  field "x-bench-field" "repeatable-value"
]

private def headerLists : Array (Array Http.H2.Codec.Hpack.HeaderField) :=
  #["0", "1", "2", "3"].map headersFor

private def slices : Array Http.H2.Codec.Bytes.Slice :=
  headerLists.map fun headers =>
    Http.H2.Codec.Bytes.Slice.ofByteArray
      (Http.H2.Codec.Hpack.encodeHeaderList headers .empty).1

private def maxHeaderListSize : Nat := 65536

private def precondition : IO Unit := do
  for index in [0:headerLists.size] do
    let expected := headerLists[index]!
    let slice := slices[index]!
    match Http.H2.Codec.Hpack.decodeHeaders slice maxHeaderListSize with
    | .ok (decoded, _) =>
      if decoded != expected then
        throw (IO.userError
          s!"decoded {decoded.size} fields that did not match the {expected.size} encoded fields")
    | .error e =>
      throw (IO.userError s!"header block refused: {reprStr e}")

private def op (i : Nat) : Nat :=
  let index := i % slices.size
  let expectedSize := (headerLists[index]!).size
  let slice := slices[index]!
  match Http.H2.Codec.Hpack.decodeHeaders slice maxHeaderListSize with
  | .ok (decoded, _) => if decoded.size == expectedSize then 1 else 0
  | .error _ => 0

def main : IO UInt32 :=
  Bench.run "bench-hpack-decode" #[{
    name := "decodeHeaders"
    precondition := precondition
    op := op
  }]

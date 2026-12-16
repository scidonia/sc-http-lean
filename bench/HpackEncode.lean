/-
  Benchmark: HPACK header-list encoding through `Http.H2.Codec.Hpack.encodeHeaderList` and
  `Http.H2.Codec.Hpack.encodeHeadersDynamic`.

  The workload is a fixed set of header lists encoded with a fresh empty dynamic table on every
  call by both functions. The iteration index selects one of the fixed lists so the compiler
  cannot time a cached closed result. No socket, file, or clock other than the harness timer is
  used.
-/
import Http.H2.Codec.Hpack.Encode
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

private def preconditionHeaderList : IO Unit := do
  for headers in headerLists do
    let (literalBlock, literalTable) :=
      Http.H2.Codec.Hpack.encodeHeaderList headers .empty
    if literalBlock.size == 0 || literalTable.entries.size == 0 then
      throw (IO.userError "encodeHeaderList produced an empty block or table")

private def preconditionDynamic : IO Unit := do
  for headers in headerLists do
    let (dynamicBlock, dynamicTable) :=
      Http.H2.Codec.Hpack.encodeHeadersDynamic headers .empty
    if dynamicBlock.size == 0 || dynamicTable.entries.size == 0 then
      throw (IO.userError "encodeHeadersDynamic produced an empty block or table")

private def opHeaderList (i : Nat) : Nat :=
  let headers := headerLists[i % headerLists.size]!
  let (literalBlock, _) := Http.H2.Codec.Hpack.encodeHeaderList headers .empty
  if literalBlock.size > 0 then 1 else 0

private def opDynamic (i : Nat) : Nat :=
  let headers := headerLists[i % headerLists.size]!
  let (dynamicBlock, _) := Http.H2.Codec.Hpack.encodeHeadersDynamic headers .empty
  if dynamicBlock.size > 0 then 1 else 0

def main : IO UInt32 :=
  Bench.run "bench-hpack-encode" #[
    {
      name := "encodeHeaderList"
      precondition := preconditionHeaderList
      op := opHeaderList
    },
    {
      name := "encodeHeadersDynamic"
      precondition := preconditionDynamic
      op := opDynamic
    }
  ]

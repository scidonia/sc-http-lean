/-
  Benchmark: HTTP/1.1 request-head parsing through `Http.H1.parseRequestHead`.

  The workload is a fixed set of request heads in memory, parsed on every call with the default
  `Http.Wire.Limits`. The iteration index selects one of the fixed heads so the compiler cannot
  time a cached closed result. No socket, file, or clock other than the harness timer is used.
-/
import Http.H1
import Bench

private def requestHead (tag : String) : ByteArray :=
  String.toUTF8 <| "GET /bench/head/" ++ tag ++ " HTTP/1.1\r\n" ++
    "Host: bench.example\r\n" ++
    "User-Agent: sc-http-bench/0.1\r\n" ++
    "Accept: text/plain\r\n" ++
    "Connection: keep-alive\r\n" ++
    "\r\n"

private def requestHeads : Array ByteArray :=
  #["0", "1", "2", "3"].map requestHead

private def limits : Http.Wire.Limits := ({} : Http.Wire.Limits)

private def precondition : IO Unit := do
  for input in requestHeads do
    match Http.H1.parseRequestHead limits input with
    | .ok (head, rest) =>
      if head.headers.size != 4 || rest.size != 0 then
        throw (IO.userError
          s!"request head parsed with {head.headers.size} fields and {rest.size} remainder octets")
    | .error e =>
      throw (IO.userError s!"request head refused: {reprStr e}")

private def op (i : Nat) : Nat :=
  let input := requestHeads[i % requestHeads.size]!
  match Http.H1.parseRequestHead limits input with
  | .ok (head, rest) => if head.headers.size == 4 && rest.size == 0 then 1 else 0
  | .error _ => 0

def main : IO UInt32 :=
  Bench.run "bench-h1-head-parse" #[{
    name := "parseRequestHead"
    precondition := precondition
    op := op
  }]

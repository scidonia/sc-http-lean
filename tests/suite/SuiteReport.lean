/-
  One-case reporting and silent assertions.

  A suite case aggregates every assertion it makes and prints exactly one line: `PASS`, `FAIL`
  with the failed assertions, or `GAP` with the capability the public surface cannot observe.
  Assertions never print on success, so the suite's output is one row per case; a `GAP` is a
  statement about missing observability, not a pass, and it produces no failure by itself.
-/
import Http.Value

namespace SuiteReport

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` in this
toolchain, so byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def describeHeader (header : Http.Header) : String :=
  s!"{header.name}: {header.value}"

def describeHeaders (headers : Array Http.Header) : String :=
  "{" ++ String.intercalate ", " (headers.toList.map describeHeader) ++ "}"

/-- The failures one case has recorded. A case keeps going after a failed assertion so one row
reports every assertion that failed. -/
structure Failures where
  items : IO.Ref (Array String)

namespace Failures

def new : IO Failures := do
  let items ← IO.mkRef (#[] : Array String)
  pure { items }

def add (failures : Failures) (label detail : String) : IO Unit :=
  failures.items.modify fun items => items.push s!"{label}: {detail}"

/-- Record a failed condition, or succeed silently. -/
def true (failures : Failures) (label : String) (condition : Bool) : IO Bool :=
  if condition then
    pure (Bool.true)
  else do
    failures.add label "the condition was false"
    pure false

/-- Record a failed condition with a caller-supplied detail. -/
def that (failures : Failures) (label detail : String) (condition : Bool) : IO Bool :=
  if condition then
    pure (Bool.true)
  else do
    failures.add label detail
    pure false

def eq {α : Type} (failures : Failures) (label : String) (expected actual : α)
    [BEq α] [Repr α] : IO Bool :=
  if expected == actual then
    pure (Bool.true)
  else do
    failures.add label s!"expected {repr expected}, got {repr actual}"
    pure false

def eqBytes (failures : Failures) (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then
    pure (Bool.true)
  else do
    failures.add label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

def eqHeaders (failures : Failures) (label : String) (expected actual : Array Http.Header) :
    IO Bool :=
  if expected == actual then
    pure (Bool.true)
  else do
    failures.add label s!"expected {describeHeaders expected}, got {describeHeaders actual}"
    pure false

/-- A case whose assertions must pass before its row states a missing capability. A failing
assertion is `FAIL`; a passing body is `GAP`, never `PASS`. -/
def gap (name detail : String) (body : Failures → IO Bool) : IO Bool := do
  let failures ← new
  let ok ←
    try
      body failures
    catch error => do
      failures.add "the case completes" (toString error)
      pure false
  let recorded ← failures.items.get
  if ok && recorded.isEmpty then do
    IO.println s!"GAP {name}: {detail}"
    pure (Bool.true)
  else do
    let detail :=
      if recorded.isEmpty then "the case reported a failure"
      else String.intercalate "; " recorded.toList
    IO.println s!"FAIL {name}: {detail}"
    pure false

end Failures

/-- Run one case and print exactly one line. A passing case is `PASS`; any failed assertion, or a
thrown exception, is `FAIL` naming the recorded details. -/
def runCase (name : String) (body : Failures → IO Bool) : IO Bool := do
  let failures ← Failures.new
  let ok ←
    try
      body failures
    catch error => do
      failures.add "the case completes" (toString error)
      pure false
  let recorded ← failures.items.get
  if ok && recorded.isEmpty then do
    IO.println s!"PASS {name}"
    pure (Bool.true)
  else do
    let detail :=
      if recorded.isEmpty then "the case reported a failure"
      else String.intercalate "; " recorded.toList
    IO.println s!"FAIL {name}: {detail}"
    pure false

/-- Run a case that names a missing capability. It prints `GAP`, after any assertions it makes
pass, or `FAIL` when they do not. -/
def runGapCase (name detail : String) (body : Failures → IO Bool) : IO Bool :=
  Failures.gap name detail body

end SuiteReport

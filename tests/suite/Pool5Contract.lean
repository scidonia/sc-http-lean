/-
  The `POOL5-leanin` conformance-row contract.

  The actor is a conformance-suite consumer running the built `http-suite` executable from
  `tests/suite` inside the repository dev shell. The boundary is the suite child process's
  stdout and exit status: every case prints one `PASS <name>`, `FAIL <name>: ...`, or
  `GAP <name>: <detail>` row. The contract spawns the built `http-suite` once, parses each
  non-empty output line into its status token, case-name token with a trailing colon removed,
  and detail, and asserts that the process exits 0 and that exactly one row binds the case name
  `POOL5-leanin` to `PASS`.

  The executable prints one PASS/FAIL line and exits nonzero when the assertion fails.
-/
import SuiteReport

open SuiteReport

namespace Pool5Contract

/-- One parsed suite row: its status token, its case name with any trailing colon removed, and
the remaining detail text. -/
structure Row where
  status : String
  name : String
  detail : String
deriving Repr, BEq

/-- Remove a trailing colon from a case-name token if one is present. -/
private def stripTrailingColon (token : String) : String :=
  match token.toList.reverse with
  | ':' :: rest => String.ofList rest.reverse
  | _ => token

/-- Parse one non-empty stdout line into its status token, case-name token, and detail. -/
private def parseRow (line : String) : Option Row :=
  let text := line.trimAscii.toString
  if text.isEmpty then
    none
  else
    let tokens := (text.splitOn " ").filter fun token => !token.isEmpty
    match tokens with
    | status :: nameToken :: detailTokens =>
      some {
        status := status
        name := stripTrailingColon nameToken
        detail := String.intercalate " " detailTokens }
    | [status] =>
      some { status := status, name := "", detail := "" }
    | [] => none

/-- Parse all non-empty lines of captured suite stdout into rows. -/
private def parseRows (stdout : String) : Array Row :=
  ((stdout.splitOn "\n").filterMap parseRow).toArray

/-- Run the built `http-suite` executable beside this contract and assert the published
`POOL5-leanin` row relation: the process exits 0 and exactly one parsed row binds the case name
`POOL5-leanin` to status `PASS`. -/
def rowStatusCase : IO Bool :=
  runCase "pool5-leanin-row-pass" fun failures => do
    let cwd ← IO.currentDir
    let suite := cwd / ".lake" / "build" / "bin" / "http-suite"
    let output ← IO.Process.output { cmd := suite.toString }
    let rows := parseRows output.stdout
    let selected := rows.filter fun row => row.name == "POOL5-leanin"
    let exitOk ← failures.eq
      "pool5-leanin-row-pass: the suite exits 0"
      0 output.exitCode
    let statusLabel :=
      "pool5-leanin-row-pass: POOL5-leanin expected PASS"
    let statusOk ←
      match selected.toList with
      | [row] => failures.eq statusLabel "PASS" row.status
      | _ =>
        let observed :=
          if selected.isEmpty then
            "no POOL5-leanin row"
          else
            s!"{selected.size} POOL5-leanin rows: "
              ++ String.intercalate ", " (selected.toList.map fun row => row.status)
        failures.eq statusLabel "PASS" observed
    pure (exitOk && statusOk)

/-- Run the contract and return whether its assertion held. -/
def run : IO Bool := rowStatusCase

end Pool5Contract

def main : IO UInt32 := do
  let ok ← Pool5Contract.run
  pure (if ok then 0 else 1)

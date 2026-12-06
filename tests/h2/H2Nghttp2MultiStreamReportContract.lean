/-
  Check: the documented HTTP/2 route reports a passing `h2-nghttp2-multistream` case row.

  Actor: a maintainer invoking the repository's documented `http-h2-check` command.

  Given: the repository's `tests/suite` package and the tree under test.

  When: invoke once, from the repository root and inheriting the development shell's
  environment,
    bash -c 'cd tests/suite && lake build http-h2-check && lake exe http-h2-check'

  Then: the command exits 0, and its stdout parses into exactly one report row whose case name
  is exactly `h2-nghttp2-multistream`, counting rows of every status; that sole row's status is
  `PASS`. A `FAIL` or `GAP` row for that name alongside a `PASS` row, a near-miss name, a
  duplicate row, or a nonzero exit is a failure.

  This check covers the route's report for the named case; the case body itself is what checks
  the public handle outcomes. Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/H2Nghttp2MultiStreamReportContract.lean
-/
import Std

namespace H2Nghttp2MultiStreamReportContract

/-- The case name whose single passing report row this check requires. -/
def caseName : String := "h2-nghttp2-multistream"

/-- Parse one report line into `(status, caseName)`. A `PASS` row is the status followed by the
case name and nothing else; a `FAIL` or `GAP` row names the case before its explanatory text. -/
def parseRow (line : String) : Option (String × String) :=
  let text := line.trimAscii.toString
  let after (status : String) : Option String :=
    let marker := status ++ " "
    if text.startsWith marker then
      some ((text.drop marker.length).toString.trimAscii.toString)
    else
      none
  match after "PASS" with
  | some name => some ("PASS", name)
  | none =>
    match after "FAIL" with
    | some rest => some ("FAIL", (rest.splitOn ":" |>.headD rest).trimAscii.toString)
    | none =>
      match after "GAP" with
      | some rest => some ("GAP", (rest.splitOn ":" |>.headD rest).trimAscii.toString)
      | none => none

/-- The stdout of the route, split into the report rows it contains. -/
def parseReport (stdout : String) : Array (String × String) :=
  (stdout.splitOn "\n").filterMap parseRow |>.toArray

/-- A bounded rendering of stderr, so a setup failure names its cause without flooding the
report. -/
def describeStderr (stderr : String) : String :=
  let text := stderr.trimAscii.toString
  if text.isEmpty then "<empty>"
  else if text.length <= 2000 then text
  else (text.take 2000).toString ++ " …"

def main : IO UInt32 := do
  let output ← IO.Process.output {
    cmd := "bash"
    args := #["-c", "cd tests/suite && lake build http-h2-check && lake exe http-h2-check"] }
  let rows := parseReport output.stdout
  let named := rows.filter fun (_, name) => name == caseName
  if output.exitCode != 0 then
    IO.println s!"FAIL {caseName} report: the http-h2-check command exited {output.exitCode} \
before the row assertion; stderr: {describeStderr output.stderr}"
    pure 1
  else if named.size != 1 then
    let statuses := rows.filterMap fun (status, name) =>
      if name == caseName then some status else none
    let observed :=
      if statuses.isEmpty then "<none>" else String.intercalate ", " statuses.toList
    IO.println s!"FAIL {caseName} report: the http-h2-check command exited 0, but exactly one \
report row named {caseName} was required and {named.size} matched; parsed {rows.size} report \
row(s); statuses for that name: {observed}"
    pure 1
  else
    let status := (named.toList.headD ("", "")).1
    if status != "PASS" then
      IO.println s!"FAIL {caseName} report: the http-h2-check command exited 0 with exactly one \
row named {caseName}, but its status was {status}, not PASS"
      pure 1
    else
      IO.println s!"PASS {caseName} report: the http-h2-check command exited 0 with exactly one \
(PASS, {caseName}) row"
      pure 0

end H2Nghttp2MultiStreamReportContract

open H2Nghttp2MultiStreamReportContract in
def main : IO UInt32 := H2Nghttp2MultiStreamReportContract.main

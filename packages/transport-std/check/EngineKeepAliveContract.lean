/-
  A keep-alive request head rendered through the public engine entry point.

  Actor: a library consumer holding an `Http.Request`.
  Boundary: one call to `Http.Engine.start`, observed through the returned
  `Http.Engine.Transition` and its `writeRequestHead` bytes.
  Outcome: selecting `Http.Wire.ConnectionMode.keepAlive` while the caller supplies
  `Connection: keep-alive` yields a request head with no `Connection` field at all, while the
  request line, the `Host` field and the caller's ordinary fields stay intact.

  The check is pure: the request is an in-memory value, and the engine reads no socket, clock or
  filesystem. Its single output line names the case, and a failed assertion makes the process
  exit nonzero.
-/
import Http.Engine

open Http
open Http.Wire
open Http.Engine

namespace EngineKeepAliveContract

/-! ## Request-head parsing -/

/-- The request line and the field lines of a rendered request head. -/
structure RequestHead where
  requestLine : String
  fields : Array (String × String)
deriving Repr

/-- Parse one `name: value` field line. The value keeps every colon after the first, and the
name and value are trimmed the way a receiver trims optional whitespace. -/
def parseField (line : String) : Except String (String × String) :=
  match line.splitOn ":" with
  | name :: rest =>
    match rest with
    | _ :: _ =>
      let name := name.trimAscii.toString
      if name.isEmpty then
        .error "a field line has an empty name"
      else
        .ok (name, (String.intercalate ":" rest).trimAscii.toString)
    | [] => .error s!"the field line {reprStr line} has no colon"
  | [] => .error "a field line is empty"

/-- Parse a rendered request head. The head must end with the empty line, carry a request line,
and give every following line as a field; anything else is an error rather than a silently
tolerated shape. -/
def parseRequestHead (bytes : ByteArray) : Except String RequestHead := do
  let text ←
    match String.fromUTF8? bytes with
    | some text => pure text
    | none => throw "the rendered request head is not UTF-8"
  let head ←
    match text.splitOn "\r\n\r\n" with
    | [head, ""] => pure head
    | _ => throw "the rendered request head does not end with the empty line"
  match head.splitOn "\r\n" with
  | [] => throw "the rendered request head is empty"
  | requestLine :: fieldLines =>
    if requestLine.isEmpty then
      throw "the rendered request head has an empty request line"
    else
      return {
        requestLine
        fields := (← fieldLines.mapM parseField).toArray }

/-- The values of every field whose name matches `name` case-insensitively. -/
def fieldValues (head : RequestHead) (name : String) : List String :=
  head.fields.toList.filterMap fun (fieldName, value) =>
    if fieldName.toLower == name.toLower then some value else none

/-- A fixed request head carrying one `Connection` field, used to show in the same run that the
detector above recognizes such a field rather than always returning nothing. -/
def controlHeadBytes : ByteArray :=
  "GET /control HTTP/1.1\r\nHost: control.example\r\nAccept: text/plain\r\nConnection: close\r\n\r\n".toUTF8

/-! ## Reporting -/

/-- Print one line per failed assertion, then the case line. -/
def report (failures : List String) : IO Unit := do
  for failure in failures do
    IO.println s!"FAIL engine keep-alive: {failure}"
  if failures.isEmpty then
    IO.println "PASS engine keep-alive: keep-alive mode renders no Connection field"
  else
    throw (IO.userError "engine keep-alive: at least one assertion failed")

/-- Run every named assertion, collecting the descriptions of those that failed. -/
def runChecks (checks : List (String × Bool)) : IO Unit :=
  report (checks.filterMap fun (label, holds) => if holds then none else some label)

end EngineKeepAliveContract

open EngineKeepAliveContract

/-! ## The public engine call -/

/-- The mode this check selects: the connection stays open, so the renderer writes no generated
`Connection` field. -/
def keepAliveMode : ConnectionMode := .keepAlive

def main : IO Unit := do
  let callerHeaders := #[("Connection", "keep-alive"), ("Accept", "text/plain")]
  let headers ← callerHeaders.mapM fun (name, value) =>
    match Header.of? name value with
    | .ok header => pure header
    | .error error =>
      throw (IO.userError s!"the check's own request header is invalid: {reprStr error}")
  let request : Request := {
    method := .get
    url := { scheme := "http", host := "api.example", port := some 8080, path := "/keep-alive" }
    headers }
  let started := start {} request keepAliveMode
  let headWrites := started.actions.filterMap fun action =>
    match action with
    | .writeRequestHead bytes => some bytes
    | _ => none
  match headWrites with
  | #[bytes] =>
    match parseRequestHead bytes with
    | .error error => report [s!"the rendered request head parses: {error}"]
    | .ok head =>
      let connections := fieldValues head "connection"
      let values := head.fields.toList.map Prod.snd
      let controlCheck : String × Bool :=
        match parseRequestHead controlHeadBytes with
        | .error error => (s!"the control request head parses: {error}", false)
        | .ok controlHead =>
          ("the detector recognizes one Connection field in a control head",
            fieldValues controlHead "connection" == ["close"])
      runChecks <| controlCheck :: [
        ("the request line is GET /keep-alive HTTP/1.1",
          head.requestLine == "GET /keep-alive HTTP/1.1"),
        ("the Host field names the URL authority",
          fieldValues head "host" == ["api.example:8080"]),
        ("the caller's ordinary field is retained",
          fieldValues head "accept" == ["text/plain"]),
        ("keep-alive mode renders no Connection field", connections.isEmpty),
        ("the caller's keep-alive value is not copied through",
          !values.any fun value => value == "keep-alive")
      ]
  | other =>
    report [s!"the transition carries one request-head write, got {repr other.size}"]

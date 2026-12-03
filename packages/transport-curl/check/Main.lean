/-
  Self-contained checks for the curl process engine.

  Actor: a caller of the `TransportCurl` package holding an `Http.Request`. Boundary: the argv
  the engine renders, the error an exit status classifies as, and — for the exchanges — a real
  `curl` process speaking to the package-local C peer over 127.0.0.1. No host HTTP tool, no
  public network, no language model.

  The argv cases bind the complete argument vector: `-sS -D`, `--proto =https,http`, the TLS
  floor, the `-o` body file except for HEAD, each protocol flag, `--max-time` and
  `--connect-timeout` in millisecond-to-second spelling, `-k`, `-I` versus `-X <method>`, the
  caller's fields with `Content-Length`/`Transfer-Encoding`/`Expect`/`Connection` suppressed,
  the always-present empty `Expect:`, the empty `Content-Type:` only when curl would add its own,
  the staged `--data-binary @` path, and the rendered `--url`.

  The exchange cases bind a complete normal response, a binary request body echoed back as the
  binary response body, and curl's exit 28 as `deadlineExceeded` when the peer stalls past the
  configured deadline.

  Build the peer, then run from this package's directory:
    cc -O2 -std=c11 -Wall -Wextra -o peer/transport-curl-peer peer/peer.c
    lake build
    lake exe transport-curl-check
  The peer path may be overridden by the first argument or by `TRANSPORT_CURL_PEER`.
-/
import TransportCurl

open Http
open TransportCurl

namespace CurlCheck

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion reports its own
outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance,
so byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-! ## Fixtures -/

def utf8 (text : String) : ByteArray := text.toUTF8

/-- Build fixture headers through the public smart constructor. -/
def buildHeaders? (pairs : List (String × String)) : Except HeaderError (Array Header) := do
  let headers ← pairs.mapM fun (name, value) => Header.of? name value
  pure headers.toArray

/-- Run one assertion group with fixture headers, reporting a refused fixture as a failed check. -/
def withHeaders (pairs : List (String × String))
    (body : Array Header → IO Bool) : IO Bool :=
  match buildHeaders? pairs with
  | .error error => do
    reportFailure "fixture headers" s!"a fixture header was refused: {reprStr error}"
    pure false
  | .ok headers => body headers

def pathsWithUpload : Paths := {
  headFile := "/tmp/transport-curl-check.head"
  bodyFile := "/tmp/transport-curl-check.body"
  uploadFile := some "/tmp/transport-curl-check.upload" }

def pathsNoUpload : Paths := { pathsWithUpload with uploadFile := none }

def checkCommand (label : String) (expected : Command)
    (result : Except Error Command) : IO Bool :=
  match result with
  | .error error => do
    reportFailure label s!"expected a command, got {toString error}"
    pure false
  | .ok actual => checkEq label expected actual

def checkCommandError (label : String) (expected : Error)
    (result : Except Error Command) : IO Bool :=
  match result with
  | .error actual => checkEq label expected actual
  | .ok _ => do
    reportFailure label s!"expected {reprStr expected}, got a command"
    pure false

/-- Assert that the inspection entry point refused the request with a typed `invalidRequest`,
binding the error class rather than its prose. -/
def checkInvalidRequest (label : String) (result : Except Error Command) : IO Bool :=
  match result with
  | .error (.invalidRequest _) => do
    IO.println s!"PASS {label}"
    pure true
  | .error error => do
    reportFailure label s!"expected an invalidRequest refusal, got {toString error}"
    pure false
  | .ok _ => do
    reportFailure label "a command was rendered instead of being refused"
    pure false

/-! ## Argv rendering -/

def checkCommandEncoding : IO Bool := do
  let plainUrl : Url := {
    scheme := "http", host := "127.0.0.1", port := some 8080, path := "/ok" }
  let plain ← withHeaders [("Accept", "text/plain"), ("Expect", "100-continue"),
      ("Connection", "keep-alive")] fun headers => do
    let request : Request := { method := .get, url := plainUrl, headers }
    checkCommand "command: a plain GET renders the base argv and suppresses caller framing fields"
      { executable := "curl"
        args := #["-sS", "-D", pathsNoUpload.headFile, "--proto", "=https,http", "--tlsv1.2",
          "-o", pathsNoUpload.bodyFile, "-X", "GET",
          "-H", "Accept: text/plain", "-H", "Expect:",
          "--url", Url.render plainUrl] }
      (command? {} request pathsNoUpload)
  let thingUrl : Url := {
    scheme := "https", host := "api.example", path := "/v1/things", query := Query.raw "page=2" }
  let post ← withHeaders [("Content-Type", "application/octet-stream")] fun headers => do
    let request : Request := { method := .post, url := thingUrl, headers, body := utf8 "abc" }
    let cfg : Config := {
      protocol := .http2
      deadlineMs := some 1500
      connectTimeoutMs := some 250
      insecureSkipVerify := true }
    checkCommand "command: HTTP/2, both timeouts, TLS verification off, and a staged body"
      { executable := "curl"
        args := #["-sS", "-D", pathsWithUpload.headFile, "--proto", "=https,http",
          "--tlsv1.2", "-o", pathsWithUpload.bodyFile, "--http2", "--max-time", "1.500",
          "--connect-timeout", "0.250", "-k", "-X", "POST",
          "-H", "Content-Type: application/octet-stream", "-H", "Expect:",
          "--data-binary", "@/tmp/transport-curl-check.upload",
          "--url", Url.render thingUrl] }
      (command? cfg request pathsWithUpload)
  let head ← withHeaders [] fun headers => do
    let request : Request := { method := .head, url := thingUrl, headers }
    checkCommand "command: HEAD uses -I and redirects no body file"
      { executable := "curl"
        args := #["-sS", "-D", pathsNoUpload.headFile, "--proto", "=https,http", "--tlsv1.2",
          "--http1.1", "-I", "-H", "Expect:", "--url", Url.render thingUrl] }
      (command? { protocol := .http1_1 } request pathsNoUpload)
  let priorKnowledge ← withHeaders [] fun headers => do
    let request : Request := { method := .post, url := thingUrl, headers, body := utf8 "x" }
    checkCommand "command: prior-knowledge HTTP/2 and the empty Content-Type for a staged body"
      { executable := "curl"
        args := #["-sS", "-D", pathsWithUpload.headFile, "--proto", "=https,http",
          "--tlsv1.2", "-o", pathsWithUpload.bodyFile, "--http2-prior-knowledge",
          "-X", "POST", "-H", "Expect:", "-H", "Content-Type:",
          "--data-binary", "@/tmp/transport-curl-check.upload",
          "--url", Url.render thingUrl] }
      (command? { protocol := .http2PriorKnowledge } request pathsWithUpload)
  pure (plain && post && head && priorKnowledge)

/-! ## Refusals and formatting -/

def checkCommandRefusals : IO Bool := do
  let url : Url := { scheme := "http", host := "example.test", path := "/" }
  let headWithBody ← checkCommandError "command: a HEAD request with a body is refused"
      (.invalidRequest "a HEAD request carries no body")
      (command? {} { method := .head, url, body := utf8 "x" } pathsNoUpload)
  let chunked ← withHeaders [("Transfer-Encoding", "chunked")] fun headers => do
    checkCommandError "command: a chunked request body is refused"
      (.invalidRequest
        "the curl engine does not send chunked request bodies; remove Transfer-Encoding")
      (command? {} { method := .post, url, headers, body := utf8 "x" } pathsNoUpload)
  let badUrl : Url := { scheme := "http", host := "bad\r\nX-Injected: 1", path := "/" }
  let control ← checkCommandError "command: a URL carrying a control character is refused"
      (.invalidRequest
        s!"the URL carries a control character or space: {reprStr (Url.render badUrl)}")
      (command? {} { method := .get, url := badUrl } pathsNoUpload)
  let emptyHost : Url := { scheme := "http", host := "", path := "/" }
  let noHost ← checkCommandError "command: an empty host is refused"
      (.invalidRequest "the URL has no host")
      (command? {} { method := .get, url := emptyHost } pathsNoUpload)
  pure (headWithBody && chunked && control && noHost)

/-- A request whose body is an incremental source is a typed refusal at the inspection entry
point: no path is staged, no temporary file is made, and no process is started. The source is a
valid one — a single two-byte piece and then `end`, with the declared length derived from that
piece — so the refusal is the engine's rather than a malformed fixture's. The assertion binds the
error class only, so the refusal's prose is free to change without weakening it. -/
def checkSourceRefusal : IO Bool :=
  let piece : ByteArray := ByteArray.mk #[0x00, 0xFF]
  let source : BodySource :=
    { length := some piece.size
      openReader := do
        let cursor ← IO.mkRef (some piece)
        pure { next := do
          match ← cursor.get with
          | some bytes =>
            cursor.set none
            pure (.piece bytes)
          | none => pure .end } }
  let url : Url := { scheme := "https", host := "example.test", path := "/upload" }
  let request : Request := { method := .post, url, bodySource := some source }
  checkInvalidRequest
    "command: a request whose body is an incremental source is refused as invalidRequest"
    (command? {} request pathsNoUpload)

/-- A request that names both a nonempty whole-body array and a valid incremental source names two
bodies, so the pure inspection entry point refuses it with exactly the typed `invalidRequest`
refusal rather than starting a process or staging a path. The source is a valid one-byte source
carrying the whole body's own byte, and its open callback flips a marker: the marker is asserted
false immediately after `command?`, and a manual open of the same source afterwards is the positive
control that flips it true in this same run. The assertion binds the error constructor and ignores
its prose. -/
def checkConflictingBodyRefusal : IO Bool := do
  let opened ← IO.mkRef false
  let body : ByteArray := ByteArray.mk #[0x41]
  let piece : ByteArray := ByteArray.mk #[0x41]
  let source : BodySource :=
    { length := some piece.size
      openReader := do
        opened.set true
        let cursor ← IO.mkRef (some piece)
        pure { next := do
          match ← cursor.get with
          | some bytes =>
            cursor.set none
            pure (.piece bytes)
          | none => pure .end } }
  let url : Url := { scheme := "https", host := "example.test", path := "/upload" }
  let request : Request :=
    { method := .post, url, body, bodySource := some source }
  let a ← checkTrue "the conflict fixture carries a nonempty whole body" (!body.isEmpty)
  let b ← checkTrue "the conflict fixture carries a body source"
    request.bodySource.isSome
  let refused ← checkInvalidRequest
    "command: a two-body request is refused as exactly invalidRequest"
    (TransportCurl.command? {} request pathsNoUpload)
  let touched ← opened.get
  let c ← checkTrue "command? does not open the source of a two-body request" (!touched)
  let reader ← source.openReader
  let openedAfterControl ← opened.get
  let d ← checkTrue "opening the same source flips the marker (positive control)"
    openedAfterControl
  let first ← reader.next
  let second ← reader.next
  let e ← checkTrue "the same source's fresh reader yields the body byte"
    (first == .piece piece)
  let f ← checkTrue "the same source's fresh reader then yields end" (second == .end)
  pure (a && b && refused && c && d && e && f)

def checkDeadlineSeconds : IO Bool := do
  let a ← checkEq "deadline: 0 ms renders 0.000" "0.000" (deadlineSeconds 0)
  let b ← checkEq "deadline: 28 ms renders 0.028" "0.028" (deadlineSeconds 28)
  let c ← checkEq "deadline: 1500 ms renders 1.500" "1.500" (deadlineSeconds 1500)
  let d ← checkEq "deadline: 60000 ms renders 60.000" "60.000" (deadlineSeconds 60000)
  pure (a && b && c && d)

def checkExitClassification : IO Bool := do
  let deadline ← checkEq "exit: 28 is the deadline"
    Error.deadlineExceeded (classifyExit 28 "timed out")
  let resolve ← checkEq "exit: 6 is a connection failure"
    (.connectionFailed "curl exit 6: could not resolve host") (classifyExit 6 "could not resolve host")
  let refused ← checkEq "exit: 7 is a connection failure"
    (.connectionFailed "curl exit 7: connection refused") (classifyExit 7 "connection refused")
  let mut tls := true
  for code in ([35, 51, 53, 54, 58, 59, 60, 64, 66, 77, 80, 82, 83, 90, 91] : List Nat) do
    tls := (← checkEq s!"exit: {code} is a TLS exchange failure"
      (.exchangeFailed s!"TLS failure (curl exit {code}): certificate problem")
      (classifyExit code "certificate problem")) && tls
  let other ← checkEq "exit: another non-zero code is an exchange failure"
    (.exchangeFailed "curl exit 22: HTTP error") (classifyExit 22 "HTTP error")
  let big := String.ofList (List.replicate 100 'x' ++ List.replicate 400 'y')
  let tail := String.ofList (List.replicate 400 'y')
  let truncated ← checkEq "exit: another code keeps curl's last 400 diagnostic characters"
    (.exchangeFailed s!"curl exit 22: …{tail}") (classifyExit 22 big)
  pure (deadline && resolve && refused && tls && other && truncated)

def checkReasonlessHttp2Dump : IO Bool := do
  let dump := utf8 "HTTP/2 200\r\nContent-Length: 0\r\n\r\n"
  match parseDump dump with
  | .error error => do
    reportFailure "dump: a reasonless HTTP/2 status line is accepted" (toString error)
    pure false
  | .ok head =>
    let version ← checkEq "dump: the reasonless HTTP/2 version is retained"
      ({ major := 2, minor := none } : Version) head.version
    let status ← checkEq "dump: the reasonless HTTP/2 status is retained" 200 head.status.code
    pure (version && status)

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  stop : IO Unit

/-- Read one line from a pipe one byte at a time. The runtime's `read` may fill its requested
count before returning, so a one-byte request is what makes an unflushed-looking pipe safe. -/
def readLineFrom (handle : IO.FS.Handle) (limit : Nat) : IO String := do
  let mut bytes : Array UInt8 := #[]
  let mut go := true
  while go && bytes.size < limit do
    let chunk ← handle.read 1
    if chunk.size == 0 then
      go := false
    else if chunk.get! 0 == 10 then
      go := false
    else
      bytes := bytes.push (chunk.get! 0)
  pure (String.fromUTF8? (ByteArray.mk bytes) |>.getD "")

/-- Start the peer in one mode and read the port it binds. -/
def startPeer (executable mode : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let line ← readLineFrom child.stdout 128
  let text := line.trimAscii.toString
  let port? : Option Nat :=
    if text.startsWith "PORT " then
      (text.drop 5).toString.toNat?
    else
      none
  match port? with
  | some port =>
    pure {
      port
      stop := do
        try child.kill catch _ => pure ()
        try
          let _ ← child.wait
          pure ()
        catch _ => pure () }
  | none => do
    try child.kill catch _ => pure ()
    throw (IO.userError s!"the peer printed {reprStr text} instead of a port line")

/-- Run one case against a peer the check starts and stops, so a failed case still reaps it. -/
def withPeer (executable mode : String) (body : Nat → IO Bool) : IO Bool := do
  try
    let peer ← startPeer executable mode
    let result ←
      try body peer.port
      catch e => do
        IO.println s!"FAIL peer {mode}: {e}"
        pure false
    peer.stop
    pure result
  catch e => do
    IO.println s!"FAIL peer {mode}: {e}"
    pure false

/-! ## Real exchanges -/

/-- The fixed binary payload the peer sends for a request without a body: NUL, SOH, `0xFF`, `ok`. -/
def fixedBody : ByteArray := ByteArray.mk #[0x00, 0x01, 0xFF, 0x6F, 0x6B]

/-- A binary request body the peer echoes back. -/
def echoBody : ByteArray := ByteArray.mk #[0x00, 0x0A, 0xFE, 0x42]

def checkNormalExchange (executable : String) : IO Bool :=
  withPeer executable "normal" fun port => do
    let url : Url := {
      scheme := "http", host := "127.0.0.1", port := some port, path := "/ok" }
    let request : Request := { method := .get, url }
    match ← exchange { deadlineMs := some 5000 } request with
    | .error error => do
      reportFailure "normal exchange: a response was expected" (toString error)
      pure false
    | .ok response => do
      let status ← checkEq "normal exchange: the status is 200" 200 response.status.code
      let version ← checkEq "normal exchange: the version is HTTP/1.1"
        Version.http11 response.version
      let length ← checkEq "normal exchange: Content-Length is reported"
        (some "5") (response.header? "content-length")
      let body ← checkEqBytes "normal exchange: the binary body arrives whole"
        fixedBody response.body
      pure (status && version && length && body)

def checkEchoExchange (executable : String) : IO Bool :=
  withPeer executable "normal" fun port => do
    let url : Url := {
      scheme := "http", host := "127.0.0.1", port := some port, path := "/echo" }
    let request : Request := { method := .post, url, body := echoBody }
    match ← exchange { deadlineMs := some 5000 } request with
    | .error error => do
      reportFailure "echo exchange: a response was expected" (toString error)
      pure false
    | .ok response => do
      let status ← checkEq "echo exchange: the status is 200" 200 response.status.code
      let length ← checkEq "echo exchange: Content-Length is the request body's byte count"
        (some "4") (response.header? "content-length")
      let body ← checkEqBytes "echo exchange: the binary request body is sent and returned whole"
        echoBody response.body
      pure (status && length && body)

def checkDeadlineExchange (executable : String) : IO Bool :=
  withPeer executable "deadline" fun port => do
    let url : Url := {
      scheme := "http", host := "127.0.0.1", port := some port, path := "/slow" }
    let request : Request := { method := .get, url }
    match ← exchange { deadlineMs := some 400 } request with
    | .error .deadlineExceeded =>
      checkTrue "deadline exchange: curl exit 28 reports deadlineExceeded" true
    | .error error => do
      reportFailure "deadline exchange: a deadline was expected" (toString error)
      pure false
    | .ok _ => do
      reportFailure "deadline exchange: a deadline was expected" "a response arrived"
      pure false

/-! ## Entry point -/

def run (args : List String) : IO UInt32 := do
  let peerExecutable ←
    match args with
    | executable :: _ => pure executable
    | [] =>
      match ← IO.getEnv "TRANSPORT_CURL_PEER" with
      | some executable => pure executable
      | none => pure "peer/transport-curl-peer"
  let mut ok := true
  ok := (← checkCommandEncoding) && ok
  ok := (← checkCommandRefusals) && ok
  ok := (← checkSourceRefusal) && ok
  ok := (← checkConflictingBodyRefusal) && ok
  ok := (← checkDeadlineSeconds) && ok
  ok := (← checkExitClassification) && ok
  ok := (← checkReasonlessHttp2Dump) && ok
  if !(← System.FilePath.pathExists peerExecutable) then do
    IO.println s!"FAIL peer: the loopback peer executable is missing at {peerExecutable}"
    IO.println
      s!"     build it with: cc -O2 -std=c11 -Wall -Wextra -o {peerExecutable} peer/peer.c"
    pure 1
  else do
    ok := (← checkNormalExchange peerExecutable) && ok
    ok := (← checkEchoExchange peerExecutable) && ok
    ok := (← checkDeadlineExchange peerExecutable) && ok
    IO.println (if ok then
      "PASS transport-curl: all cases passed"
    else
      "FAIL transport-curl: one or more cases failed")
    pure (if ok then 0 else 1)

end CurlCheck

def main (args : List String) : IO UInt32 := CurlCheck.run args

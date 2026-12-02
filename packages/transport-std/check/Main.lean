/-
  Self-contained checks for the Std.Async adapter.

  Actor: a caller of the `TransportStd` package holding an `Http.Request`. Boundary: the events
  `exchange` and `nextEvent` deliver for a real exchange against the package-local C peer over
  127.0.0.1. No host HTTP tool, no public network, no language model.

  The exchange cases bind the head fields, the body bytes, the trailer section and the completion
  event for a Content-Length response, a chunked response with a trailer, a close-delimited
  response, an echoed binary request body, and a HEAD response with no body bytes. The
  serialized-request case binds the request head the peer reports to exactly one
  `Connection: close`, replacing the caller's `keep-alive`. The reset case binds a typed receive
  failure and the absence that follows it: the same exchange's next pull is `none`, so the
  failure is terminal for that exchange. The refusal cases bind an `ftp` URL and an
  unrenderable request to their typed failures before a socket is made.

  Build the peer, then run from this package's directory:
    cc -O2 -std=c11 -Wall -Wextra -o peer/transport-std-peer peer/peer.c
    lake build
    lake exe transport-std-check
  The peer path may be overridden by the first argument or by `TRANSPORT_STD_PEER`.
-/
import TransportStd

open Http
open Http.Wire
open TransportStd

namespace StdCheck

/-! ## Reporting -/

/-- The failed checks of the case in progress, in the order they were observed. -/
abbrev Failures := IO.Ref (Array String)

/-- Record one failed check; the case's single output line names it. -/
def fail (failures : Failures) (check detail : String) : IO Unit :=
  failures.modify fun recorded => recorded.push s!"{check}: {detail}"

def checkTrue (failures : Failures) (check : String) (condition : Bool) : IO Bool :=
  if condition then
    pure true
  else do
    fail failures check "the condition was false"
    pure false

def checkEq {α : Type} (failures : Failures) (check : String)
    (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then
    pure true
  else do
    fail failures check s!"expected {repr expected}, got {repr actual}"
    pure false

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (failures : Failures) (check : String)
    (expected actual : ByteArray) : IO Bool :=
  if expected == actual then
    pure true
  else do
    fail failures check s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- Run one case and print exactly one line: its name on success, or its name and the failed
checks on failure. -/
def runCase (name : String) (body : Failures → IO Bool) : IO Bool := do
  let failures ← IO.mkRef #[]
  let ok ←
    try
      body failures
    catch e => do
      fail failures "the case completes" (toString e)
      pure false
  let recorded ← failures.get
  if ok && recorded.isEmpty then do
    IO.println s!"PASS {name}"
    pure true
  else do
    let detail :=
      if recorded.isEmpty then "the case reported a failure"
      else String.intercalate "; " recorded.toList
    IO.println s!"FAIL {name}: {detail}"
    pure false

/-! ## Event observations -/

def header? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header =>
    if header.nameEq name then some header.value else none

def headOf? (events : Array Event) : Option ResponseHead :=
  events.findSome? fun event =>
    match event with
    | .head head => some head
    | _ => none

def trailersOf? (events : Array Event) : Option (Array Header) :=
  events.findSome? fun event =>
    match event with
    | .trailers fields => some fields
    | _ => none

def bodyBytes (events : Array Event) : ByteArray :=
  events.foldl (fun accumulated event =>
    match event with
    | .body bytes => accumulated ++ bytes
    | _ => accumulated) .empty

def hasBody (events : Array Event) : Bool :=
  events.any fun event =>
    match event with
    | .body _ => true
    | _ => false

def lastIsComplete (events : Array Event) : Bool :=
  if events.isEmpty then
    false
  else
    match events[events.size - 1]? with
    | some .complete => true
    | _ => false

/-- Pull every event until completion, the peer's end of input, or a typed failure. -/
def collect (stream : Exchange) (limit : Nat := 100000) :
    IO (Except Error (Array Event)) := do
  let mut events : Array Event := #[]
  let mut outcome : Except Error (Array Event) := .ok events
  let mut done := false
  while !done do
    if events.size >= limit then
      outcome := .ok events
      done := true
    else
      match ← nextEvent stream with
      | .error error =>
          outcome := .error error
          done := true
      | .ok none =>
          outcome := .ok events
          done := true
      | .ok (some event) =>
          events := events.push event
  return outcome

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  stop : IO Unit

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

def withPeer (failures : Failures) (executable mode : String)
    (body : Nat → IO Bool) : IO Bool := do
  try
    let peer ← startPeer executable mode
    let result ←
      try body peer.port
      catch e => do
        fail failures "the exchange observes its events" (toString e)
        pure false
    peer.stop
    pure result
  catch e => do
    fail failures "the loopback peer starts" (toString e)
    pure false

/-! ## Real exchanges -/

def fixedBody : ByteArray := ByteArray.mk #[0x00, 0x01, 0xFF, 0x6F, 0x6B]
def echoBody : ByteArray := ByteArray.mk #[0x00, 0x0A, 0xFE, 0x42]
def closeBody : ByteArray := "close-delimited".toUTF8

def checkNormal (executable : String) : IO Bool :=
  runCase "normal" fun failures =>
    withPeer failures executable "normal" fun port => do
      let url : Url := {
        scheme := "http", host := "127.0.0.1", port := some port, path := "/ok" }
      match ← exchange {} { method := .get, url } with
      | .error error => do
          fail failures "the exchange returns a response" (toString error)
          pure false
      | .ok stream =>
          match ← collect stream with
          | .error error => do
              fail failures "the event stream completes" (toString error)
              pure false
          | .ok events =>
              match headOf? events with
              | none => do
                  fail failures "a response head arrives" (s!"{events.size} events")
                  pure false
              | some head => do
                  let status ← checkEq failures "the status is 200" 200 head.status.code
                  let version ← checkEq failures "the version is HTTP/1.1"
                    Version.http11 head.version
                  let length ← checkEq failures "Content-Length is reported"
                    (some "5") (header? head.headers "content-length")
                  let body ← checkEqBytes failures "the binary body arrives in order"
                    fixedBody (bodyBytes events)
                  let completed ← checkTrue failures "complete is the last event"
                    (lastIsComplete events)
                  pure (status && version && length && body && completed)

def checkChunked (executable : String) : IO Bool :=
  runCase "chunked" fun failures =>
    withPeer failures executable "chunked" fun port => do
      let url : Url := {
        scheme := "http", host := "127.0.0.1", port := some port, path := "/chunked" }
      match ← exchange {} { method := .get, url } with
      | .error error => do
          fail failures "the exchange returns a response" (toString error)
          pure false
      | .ok stream =>
          match ← collect stream with
          | .error error => do
              fail failures "the event stream completes" (toString error)
              pure false
          | .ok events =>
              match headOf? events with
              | none => do
                  fail failures "a response head arrives" (s!"{events.size} events")
                  pure false
              | some head => do
                  let status ← checkEq failures "the status is 200" 200 head.status.code
                  let coding ← checkEq failures "Transfer-Encoding is reported"
                    (some "chunked") (header? head.headers "transfer-encoding")
                  let body ← checkEqBytes failures "the body chunk arrives"
                    "hello".toUTF8 (bodyBytes events)
                  let trailers ←
                    match trailersOf? events with
                    | none => do
                        fail failures "a trailer section arrives" "none arrived"
                        pure false
                    | some fields =>
                        checkEq failures "the trailer field arrives"
                          (some "yes") (header? fields "x-trailer")
                  let completed ← checkTrue failures "complete is the last event"
                    (lastIsComplete events)
                  pure (status && coding && body && trailers && completed)

def checkCloseDelimited (executable : String) : IO Bool :=
  runCase "close" fun failures =>
    withPeer failures executable "close" fun port => do
      let url : Url := {
        scheme := "http", host := "127.0.0.1", port := some port, path := "/close" }
      match ← exchange {} { method := .get, url } with
      | .error error => do
          fail failures "the exchange returns a response" (toString error)
          pure false
      | .ok stream =>
          match ← collect stream with
          | .error error => do
              fail failures "the event stream completes" (toString error)
              pure false
          | .ok events =>
              match headOf? events with
              | none => do
                  fail failures "a response head arrives" (s!"{events.size} events")
                  pure false
              | some head => do
                  let status ← checkEq failures "the status is 200" 200 head.status.code
                  let length ← checkEq failures "no Content-Length is reported"
                    none (header? head.headers "content-length")
                  let body ← checkEqBytes failures "the body runs to the close"
                    closeBody (bodyBytes events)
                  let completed ← checkTrue failures "complete is the last event"
                    (lastIsComplete events)
                  pure (status && length && body && completed)

def checkEcho (executable : String) : IO Bool :=
  runCase "echo" fun failures =>
    withPeer failures executable "echo" fun port => do
      let url : Url := {
        scheme := "http", host := "127.0.0.1", port := some port, path := "/echo" }
      match Header.of? "Content-Type" "application/octet-stream" with
      | .error error => do
          fail failures "the request header is built" (reprStr error)
          pure false
      | .ok header => do
          let request : Request := {
            method := .post, url, headers := #[header], body := echoBody }
          match ← exchange {} request with
          | .error error => do
              fail failures "the exchange returns a response" (toString error)
              pure false
          | .ok stream =>
              match ← collect stream with
              | .error error => do
                  fail failures "the event stream completes" (toString error)
                  pure false
              | .ok events =>
                  match headOf? events with
                  | none => do
                      fail failures "a response head arrives" (s!"{events.size} events")
                      pure false
                  | some head => do
                      let status ← checkEq failures "the status is 200" 200 head.status.code
                      let length ← checkEq failures
                        "Content-Length is the request body's byte count"
                        (some "4") (header? head.headers "content-length")
                      let body ← checkEqBytes failures
                        "the binary request body is sent and returned"
                        echoBody (bodyBytes events)
                      let completed ← checkTrue failures "complete is the last event"
                        (lastIsComplete events)
                      pure (status && length && body && completed)

def checkHead (executable : String) : IO Bool :=
  runCase "HEAD" fun failures =>
    withPeer failures executable "head" fun port => do
      let url : Url := {
        scheme := "http", host := "127.0.0.1", port := some port, path := "/head" }
      match ← exchange {} { method := .head, url } with
      | .error error => do
          fail failures "the exchange returns a response" (toString error)
          pure false
      | .ok stream =>
          match ← collect stream with
          | .error error => do
              fail failures "the event stream completes" (toString error)
              pure false
          | .ok events =>
              match headOf? events with
              | none => do
                  fail failures "a response head arrives" (s!"{events.size} events")
                  pure false
              | some head => do
                  let status ← checkEq failures "the status is 200" 200 head.status.code
                  let length ← checkEq failures "Content-Length is reported"
                    (some "5") (header? head.headers "content-length")
                  let noBody ← checkTrue failures "no body event is delivered"
                    (!hasBody events)
                  let completed ← checkTrue failures "complete is the last event"
                    (lastIsComplete events)
                  pure (status && length && noBody && completed)

/-! ## Serialized request

The peer reports the request head it actually received, so the assertion binds the wire bytes
rather than the request value the caller built. -/

def requestHeadValues (head name : String) : List String :=
  (head.splitOn "\r\n").filterMap fun line =>
    match line.splitOn ":" with
    | field :: value :: rest =>
        if field.trimAscii.toString.toLower == name.toLower then
          some (String.intercalate ":" (value :: rest)).trimAscii.toString
        else
          none
    | _ => none

def checkConnectionClose (executable : String) : IO Bool :=
  runCase "connection" fun failures =>
    withPeer failures executable "request" fun port => do
      let url : Url := {
        scheme := "http", host := "127.0.0.1", port := some port, path := "/request" }
      match Header.of? "Connection" "keep-alive" with
      | .error error => do
          fail failures "the request header is built" (reprStr error)
          pure false
      | .ok callerConnection => do
          let request : Request := {
            method := .get, url, headers := #[callerConnection] }
          match ← exchange {} request with
          | .error error => do
              fail failures "the exchange returns a response" (toString error)
              pure false
          | .ok stream =>
              match ← collect stream with
              | .error error => do
                  fail failures "the event stream completes" (toString error)
                  pure false
              | .ok events => do
                  let received := (String.fromUTF8? (bodyBytes events)).getD ""
                  let connections := requestHeadValues received "connection"
                  let reported ← checkTrue failures
                    "the peer reported the request head it received"
                    (!received.isEmpty)
                  let exactlyOne ← checkEq failures
                    "the peer received exactly one Connection field"
                    1 connections.length
                  let replaced ← checkEq failures
                    "the caller's keep-alive is replaced by close"
                    ["close"] connections
                  pure (reported && exactlyOne && replaced)

/-! ## Terminal typed failure

A receive failure ends the exchange: the same exchange reports the typed failure once, and the
next pull reports that no further increment will arrive. -/

def describeEvent (event : Event) : String :=
  match event with
  | .head head => s!"a head event with status {head.status.code}"
  | .body bytes => s!"a body event of {bytes.size} bytes"
  | .trailers fields => s!"a trailer event with {fields.size} fields"
  | .complete => "the complete event"

def checkTerminalReceiveFailure (executable : String) : IO Bool :=
  runCase "reset" fun failures =>
    withPeer failures executable "reset" fun port => do
      let url : Url := {
        scheme := "http", host := "127.0.0.1", port := some port, path := "/reset" }
      match ← exchange {} { method := .get, url } with
      | .error error => do
          fail failures "the exchange returns a stream" (toString error)
          pure false
      | .ok stream =>
          let first ← nextEvent stream
          match first with
          | .error (.receiveFailed _) => do
              let later ← nextEvent stream
              match later with
              | .ok none => pure true
              | .error error => do
                  fail failures "the next pull after the typed failure is none"
                    s!"expected .ok none, got {toString error}"
                  pure false
              | .ok (some event) => do
                  fail failures "the next pull after the typed failure is none"
                    s!"expected .ok none, got .ok (some {describeEvent event})"
                  pure false
          | .error error => do
              fail failures "the first pull is a typed receive failure"
                s!"expected a receive failure, got {toString error}"
              pure false
          | .ok none => do
              fail failures "the first pull is a typed receive failure"
                "expected a receive failure, got .ok none"
              pure false
          | .ok (some event) => do
              fail failures "the first pull is a typed receive failure"
                s!"expected a receive failure, got .ok (some {describeEvent event})"
              pure false

/-! ## Refusals -/

def checkUnsupportedScheme : IO Bool :=
  runCase "refusal: an ftp URL is refused as unsupported" fun failures => do
    let url : Url := {
      scheme := "ftp", host := "127.0.0.1", port := some 21, path := "/" }
    match ← exchange {} { method := .get, url } with
    | .error (.unsupportedScheme scheme) =>
        checkEq failures "the failure names its scheme" "ftp" scheme
    | .error error => do
        fail failures "the failure is unsupportedScheme" (toString error)
        pure false
    | .ok _ => do
        fail failures "the failure is unsupportedScheme" "a stream was returned"
        pure false

def checkEmptyHostRefused : IO Bool :=
  runCase "refusal: an empty host is an invalid URL" fun failures => do
    let url : Url := { scheme := "http", host := "", path := "/" }
    match ← exchange {} { method := .get, url } with
    | .error (.invalidUrl _) => pure true
    | .error error => do
        fail failures "the failure is invalidUrl" (toString error)
        pure false
    | .ok _ => do
        fail failures "the failure is invalidUrl" "a stream was returned"
        pure false

def checkUnrenderableRequestRefused : IO Bool :=
  runCase "refusal: an unrenderable request fails before a socket is made"
    fun failures => do
      let url : Url := {
        scheme := "http", host := "bad\r\nX-Injected: yes", path := "/" }
      match ← exchange {} { method := .get, url } with
      | .error (.protocolFailed (Http.Engine.Failure.wire
          (Http.Wire.WireError.invalidHeader _))) => pure true
      | .error error => do
          fail failures "the failure is a wire protocol failure" (toString error)
          pure false
      | .ok _ => do
          fail failures "the failure is a wire protocol failure" "a stream was returned"
          pure false

/-! ## Entry point -/

def run (args : List String) : IO UInt32 := do
  let peerExecutable ←
    match args with
    | executable :: _ => pure executable
    | [] =>
      match ← IO.getEnv "TRANSPORT_STD_PEER" with
      | some executable => pure executable
      | none => pure "peer/transport-std-peer"
  let mut ok := true
  ok := (← checkUnsupportedScheme) && ok
  ok := (← checkEmptyHostRefused) && ok
  ok := (← checkUnrenderableRequestRefused) && ok
  if !(← System.FilePath.pathExists peerExecutable) then do
    IO.println s!"FAIL peer: the loopback peer executable is missing at {peerExecutable}"
    IO.println
      s!"     build it with: cc -O2 -std=c11 -Wall -Wextra -o {peerExecutable} peer/peer.c"
    pure 1
  else do
    ok := (← checkNormal peerExecutable) && ok
    ok := (← checkChunked peerExecutable) && ok
    ok := (← checkCloseDelimited peerExecutable) && ok
    ok := (← checkEcho peerExecutable) && ok
    ok := (← checkHead peerExecutable) && ok
    ok := (← checkConnectionClose peerExecutable) && ok
    ok := (← checkTerminalReceiveFailure peerExecutable) && ok
    pure (if ok then 0 else 1)

end StdCheck

def main (args : List String) : IO UInt32 := StdCheck.run args

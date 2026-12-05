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

  The carrier cases bind one `TransportStd.Connection` to the request heads the peer actually
  received. The peer reports `ACCEPT` and `REQUEST` rows, each request bound to the carrier it
  arrived on, so the reusable case asserts two requests on one accept with no `Connection` field,
  the `Connection: close` and close-delimited cases assert the old carrier refuses another
  exchange while request 2 arrives on a second accept, and the origin case asserts a
  foreign-origin request is refused before the peer sees any request or byte.

  The arbitration cases drive one carrier whose first request body is larger than the loopback
  buffers. The peer reports that request's head, announces `READY`, and reads nothing more until
  the check releases it, so the first write is still in progress when the competing call is made:
  a second `Connection.start` must be refused as typed busy, and a `Connection.close` must be
  refused as typed busy without disturbing the winner. After the winning exchange completes the
  close succeeds and a later start is refused as not reusable before writing. The peer's exact
  byte total is the winning request head it reported plus that request's known body length, so a
  competing request's bytes would show up rather than being discarded. The sequential reusable
  case above runs first and shows the same request-row parser and byte counter reporting a
  positive total.

  The pooled close-wait case closes one acquired carrier twice through the public
  `pooledCarrier`, with no request written. A test-only gate holds the first close after it
  reserves the carrier; the second close's result is raced without a clock against the signal the
  non-owner close emits before waiting, and must still be pending when that signal wins. Both
  closes then report the same clean result, and the guard peer reports one accept, no request and
  no bytes.

  The reset-before-release case starts one carrier, reads the peer's `RESET` row before it pulls
  the exchange or releases the carrier, and asserts the pull's typed receive failure and a clean
  close result. The errno-22 case classifies one `invalidArgument` value directly and is a focused
  classifier check rather than a peer outcome. The zero-count carrier-read case runs the counted
  read's seam with a stand-in callback: a zero count reports an empty result without running it,
  and a positive count runs it and reports its bytes. It needs no peer and no network.

  Build the peer, then run from this package's directory:
    cc -O2 -std=c11 -Wall -Wextra -o peer/transport-std-peer peer/peer.c
    lake build
    lake exe transport-std-check
  The peer path may be overridden by the first argument or by `TRANSPORT_STD_PEER`. The pooled
  close-wait case runs alone with
    lake exe transport-std-check --pool-close-wait peer/transport-std-peer
  The close-regression cases run alone with
    lake exe transport-std-check --close-regressions peer/transport-std-peer
  The zero-count carrier-read case runs alone with
    lake exe transport-std-check --zero-count-read
-/
import TransportStd
import TransportStd.Pool
import Http.Wire.Coding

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

def describeBytesArray (pieces : Array ByteArray) : String :=
  "[" ++ String.intercalate "; " (pieces.toList.map describeBytes) ++ "]"

def checkEqBytesArray (failures : Failures) (check : String)
    (expected actual : Array ByteArray) : IO Bool :=
  if expected == actual then
    pure true
  else do
    fail failures check
      s!"expected {describeBytesArray expected}, got {describeBytesArray actual}"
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

/-! ## Structured carrier reports

The carrier cases read the report the package-local peer prints on its standard output: one
`ACCEPT <id>` row per accepted carrier, one `REQUEST <accept> <ordinal> <bytes> <hex head>` row
per complete request head, one `BYTES <accept> <count>` row with every byte read from that
carrier, and a `DONE` row once the peer completed its script. Parsing the rows into carrier,
request and byte-count records before asserting binds each actual head to the carrier it arrived
on and proves the carrier's received byte total; the head bytes are the peer's own copy, not a
rendering of the request value. -/

structure PeerRequest where
  /-- The accepted carrier the request arrived on. -/
  accept : Nat
  /-- The request's ordinal on that carrier, counting from one. -/
  ordinal : Nat
  /-- The complete request head exactly as the peer received it. -/
  head : ByteArray

/-- One request-body chunk the peer parsed: its carrier, its chunk ordinal, and its payload. -/
structure PeerChunk where
  accept : Nat
  ordinal : Nat
  bytes : ByteArray

structure PeerReport where
  /-- The accepted carriers, in accept order. -/
  accepts : Array Nat
  /-- The complete request heads the peer received, in arrival order. -/
  requests : Array PeerRequest
  /-- The request-body chunks the peer parsed, in arrival order. -/
  chunks : Array PeerChunk
  /-- Every byte count the peer reported, keyed by accepted carrier. -/
  bytes : Array (Nat × Nat)
  /-- Whether the peer announced that its controlled pause is in effect. -/
  ready : Bool
  /-- Whether the peer reported that it completed its script. -/
  settled : Bool

def hexNibble? (character : Char) : Option Nat :=
  if '0' ≤ character && character ≤ '9' then
    some (character.toNat - '0'.toNat)
  else if 'a' ≤ character && character ≤ 'f' then
    some (10 + character.toNat - 'a'.toNat)
  else if 'A' ≤ character && character ≤ 'F' then
    some (10 + character.toNat - 'A'.toNat)
  else
    none

def parseHex (text : String) : Option ByteArray :=
  let rec go : List Char → Array UInt8 → Option (Array UInt8)
    | [], bytes => some bytes
    | high :: low :: rest, bytes =>
        match hexNibble? high, hexNibble? low with
        | some high, some low => go rest (bytes.push (UInt8.ofNat (high * 16 + low)))
        | _, _ => none
    | _, _ => none
  (go text.toList #[]).map ByteArray.mk

/-- One parsed report row. -/
inductive PeerRow where
  | accept (id : Nat)
  | request (request : PeerRequest)
  | chunk (chunk : PeerChunk)
  | bytes (accept : Nat) (count : Nat)
  | ready
  | settled
  | malformed (row : String)

def parsePeerRow (row : String) : PeerRow :=
  match row.splitOn " " with
  | ["ACCEPT", id] =>
      match id.toNat? with
      | some id => .accept id
      | none => .malformed row
  | ["REQUEST", accept, ordinal, byteCount, hex] =>
      match accept.toNat?, ordinal.toNat?, byteCount.toNat?, parseHex hex with
      | some accept, some ordinal, some byteCount, some head =>
          if head.size == byteCount && !head.isEmpty then
            .request { accept, ordinal, head }
          else
            .malformed row
      | _, _, _, _ => .malformed row
  | ["CHUNK", accept, ordinal, byteCount, hex] =>
      match accept.toNat?, ordinal.toNat?, byteCount.toNat?, parseHex hex with
      | some accept, some ordinal, some byteCount, some bytes =>
          if bytes.size == byteCount then
            .chunk { accept, ordinal, bytes }
          else
            .malformed row
      | _, _, _, _ => .malformed row
  | ["BYTES", accept, count] =>
      match accept.toNat?, count.toNat? with
      | some accept, some count => .bytes accept count
      | _, _ => .malformed row
  | ["READY"] => .ready
  | ["DONE"] => .settled
  | _ => .malformed row

/-- Split the peer's output rows into accepted carriers, request records, per-carrier byte counts,
the settle row, and any row the check could not parse. A request row whose byte count disagrees
with its head bytes is malformed, so a truncated report is never read as a complete head. -/
def parseReport (rows : Array String) : PeerReport × Array String :=
  let accepts := rows.filterMap fun row =>
    match parsePeerRow row with
    | .accept id => some id
    | _ => none
  let requests := rows.filterMap fun row =>
    match parsePeerRow row with
    | .request request => some request
    | _ => none
  let chunks := rows.filterMap fun row =>
    match parsePeerRow row with
    | .chunk chunk => some chunk
    | _ => none
  let bytes := rows.filterMap fun row =>
    match parsePeerRow row with
    | .bytes accept count => some (accept, count)
    | _ => none
  let ready := rows.any fun row =>
    match parsePeerRow row with
    | .ready => true
    | _ => false
  let settled := rows.any fun row =>
    match parsePeerRow row with
    | .settled => true
    | _ => false
  let malformed := rows.filter fun row =>
    match parsePeerRow row with
    | .malformed _ => true
    | _ => false
  ({ accepts, requests, chunks, bytes, ready, settled }, malformed)

/-- The report peer's child type, shared by the peer and its stop/reap cleanup. -/
abbrev ReportChild :=
  IO.Process.Child { stdin := .piped, stdout := .piped, stderr := .inherit }

structure ReportPeer where
  port : Nat
  child : ReportChild

/-- Stop and reap one report peer child, returning every cleanup failure. A kill error is benign
only when `tryWait` shows the child already exited; a still-running child or a failed status check
is returned, and `wait` is not called on the still-running child. When the status check itself
fails, both the kill failure and the status-check failure are returned. A reap failure after a
successful kill is returned as well. -/
def stopReportChild (child : ReportChild) : IO (Array (String × String)) := do
  let mut problems : Array (String × String) := #[]
  let killError? ←
    try
      child.kill
      pure (none : Option IO.Error)
    catch error => pure (some error)
  match killError? with
  | none => do
      try
        let _ ← child.wait
        pure ()
      catch error => do
        problems := problems.push
          ("the report peer is reaped after a failed case", toString error)
  | some error => do
      let status : Except IO.Error (Option UInt32) ←
        try
          pure (.ok (← child.tryWait))
        catch statusError => pure (.error statusError)
      match status with
      | .ok (some _) => pure ()
      | .ok none => do
          problems := problems.push
            ("the report peer is stopped after a failed case", toString error)
      | .error statusError => do
          problems := problems.push
            ("the report peer is stopped after a failed case", toString error)
          problems := problems.push
            ("the report peer's exit is checked after a failed case", toString statusError)
  pure problems

/-- Add a startup failure's report-peer cleanup diagnostics to its message. -/
def reportStartupDetail (cleanup : Array (String × String)) (detail : String) : String :=
  if cleanup.isEmpty then detail
  else
    s!"{detail}; cleanup: "
      ++ String.intercalate "; " (cleanup.toList.map fun (check, reason) =>
        s!"{check}: {reason}")

def startReportPeer (executable mode : String) : IO ReportPeer := do
  let child : ReportChild ←
    IO.Process.spawn {
      cmd := executable
      args := #[mode]
      stdin := .piped
      stdout := .piped
      stderr := .inherit }
  let lineResult : Except IO.Error String ←
    try
      pure (.ok (← readLineFrom child.stdout 128))
    catch error => pure (.error error)
  match lineResult with
  | .error readError => do
      let cleanup ← stopReportChild child
      throw (IO.userError
        (reportStartupDetail cleanup
          s!"the peer's port line could not be read: {readError}"))
  | .ok line => do
      let text := line.trimAscii.toString
      let port? : Option Nat :=
        if text.startsWith "PORT " then
          (text.drop 5).toString.toNat?
        else
          none
      match port? with
      | some port => pure { port, child }
      | none => do
          let cleanup ← stopReportChild child
          throw (IO.userError
            (reportStartupDetail cleanup
              s!"the peer printed {reprStr text} instead of a port line"))

/-- Read the rest of the peer's report after the rows already consumed, and its exit status. A
guard peer waits for a request that must never arrive, so it is released only once the driver's
settle line reached its standard input and the carrier reached EOF; neither the settle line nor
the close alone ends it, and no clock is used. -/
def finishReportPeerFrom (peer : ReportPeer) (prelude : Array String) (settle : Bool) :
    IO (PeerReport × Array String × UInt32) := do
  if settle then do
    peer.child.stdin.putStr "END\n"
    peer.child.stdin.flush
  let text ← peer.child.stdout.readToEnd
  let exitCode ← peer.child.wait
  let rows := prelude ++ ((text.splitOn "\n").filter (fun row => !row.isEmpty)).toArray
  let (report, malformed) := parseReport rows
  pure (report, malformed, exitCode)

/-- Read the peer's whole report and exit status. -/
def finishReportPeer (peer : ReportPeer) (settle : Bool) :
    IO (PeerReport × Array String × UInt32) :=
  finishReportPeerFrom peer #[] settle

/-- Wait until the peer writes one control row, returning every row read including it. The rows
are kept so the final report still parses them, since reading the control row consumes part of
the peer's standard output. -/
def waitForPeerRow (peer : ReportPeer) (control : String) : IO (Array String) := do
  let mut rows : Array String := #[]
  let mut found := false
  while !found do
    let line ← readLineFrom peer.child.stdout 131072
    let text := line.trimAscii.toString
    if text.isEmpty then
      throw (IO.userError s!"the peer ended before the {control} row")
    rows := rows.push text
    found := text == control
  pure rows

def withReportPeer (failures : Failures) (executable mode : String)
    (body : ReportPeer → IO Bool) : IO Bool := do
  try
    let peer ← startReportPeer executable mode
    let result ←
      try body peer
      catch e => do
        fail failures "the carrier case completes" (toString e)
        let cleanup ← stopReportChild peer.child
        for (check, detail) in cleanup do
          fail failures check detail
        pure false
    pure result
  catch e => do
    fail failures "the loopback report peer starts" (toString e)
    pure false

/-- Abandon a carrier case before its carrier reached the peer, because the peer's report would
otherwise wait for a request this run never sends. The recorded failures carry the reason. -/
def abandonCarrierCase : IO Bool :=
  throw (IO.userError "the carrier never reached the peer")

/-- Assert the settled peer report: the peer exited successfully, every row parsed, the peer
completed its script, and the accept ids and `(accept, ordinal)` request bindings are exactly the
expected ones. -/
def checkPeerReport (failures : Failures) (report : PeerReport) (malformed : Array String)
    (exitCode : UInt32) (accepts : Array Nat) (bindings : Array (Nat × Nat)) : IO Bool := do
  let exited ← checkEq failures "the peer exits successfully" 0 exitCode
  let parsed ← checkTrue failures "every peer report row is well formed" malformed.isEmpty
  let settled ← checkTrue failures "the peer completed its report" report.settled
  let accepted ← checkEq failures "the peer's accepted carriers" accepts report.accepts
  let bound ← checkEq failures "each request is bound to the carrier it arrived on"
    bindings (report.requests.map fun request => (request.accept, request.ordinal))
  pure (exited && parsed && settled && accepted && bound)

/-! ## Real exchanges -/

def fixedBody : ByteArray := ByteArray.mk #[0x00, 0x01, 0xFF, 0x6F, 0x6B]
def echoBody : ByteArray := ByteArray.mk #[0x00, 0x0A, 0xFE, 0x42]

/-- Three distinct 2048-byte upload pieces, so the 6144-byte total exceeds 4 KiB while each
piece stays within 4 KiB and an unknown-length source must frame one wire chunk per piece. -/
def uploadPieces : Array ByteArray :=
  #[ByteArray.mk (Array.ofFn (fun (_ : Fin 2048) => (0x11 : UInt8))),
    ByteArray.mk (Array.ofFn (fun (_ : Fin 2048) => (0x22 : UInt8))),
    ByteArray.mk (Array.ofFn (fun (_ : Fin 2048) => (0x33 : UInt8)))]

/-- An unknown-length source that starts a fresh cursor at piece zero each time it is opened. -/
def uploadSource : BodySource :=
  { length := none
    openReader := do
      let cursor ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← cursor.get
        match uploadPieces[index]? with
        | some piece =>
            cursor.set (index + 1)
            pure (.piece piece)
        | none => pure .end } }

def uploadRequest (port : Nat) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/upload" }
    bodySource := some uploadSource }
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

/-- An unknown-length body source larger than 4 KiB is written as one HTTP chunk per nonempty
source piece. The peer parses the request's chunked framing and reports each payload, so the check
binds the actual wire chunk boundaries to the source's pieces rather than to the request value. -/
def checkStreamingUpload (executable : String) : IO Bool :=
  runCase "streaming upload: each source piece is one peer-observed chunk" fun failures =>
    withReportPeer failures executable "stream" fun peer => do
      match ← exchange {} (uploadRequest peer.port) with
      | .error error => do
          fail failures "the exchange returns a response" (toString error)
          abandonCarrierCase
      | .ok stream => do
          let responseOk ←
            match ← collect stream with
            | .error error => do
                fail failures "the event stream completes" (toString error)
                pure false
            | .ok events => do
                let body ← checkEqBytes failures "the response body arrives"
                  "ok".toUTF8 (bodyBytes events)
                let completed ← checkTrue failures "complete is the last event"
                  (lastIsComplete events)
                pure (body && completed)
          let (report, malformed, exitCode) ← finishReportPeer peer false
          let exited ← checkEq failures "the peer exits successfully" 0 exitCode
          let parsed ← checkTrue failures "every peer report row is well formed"
            malformed.isEmpty
          let settled ← checkTrue failures "the peer completed its report" report.settled
          let oneRequest ← checkEq failures "the peer saw one request"
            1 report.requests.size
          let count ← checkEq failures "one chunk per nonempty source piece"
            uploadPieces.size report.chunks.size
          let payloads ← checkEqBytesArray failures
            "the chunk payloads are the source pieces exactly and in order"
            uploadPieces (report.chunks.map (fun chunk => chunk.bytes))
          let bindings ← checkEq failures
            "each chunk belongs to the one carrier, in order"
            ((List.range uploadPieces.size).toArray.map (fun index => (1, index + 1)))
            (report.chunks.map (fun chunk => (chunk.accept, chunk.ordinal)))
          pure (responseOk && exited && parsed && settled && oneRequest && count
            && payloads && bindings)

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

/-! ## Reusable carriers

Each case drives the public `connect`/`Connection.start` carrier API over one loopback peer
process and asserts the relation between the response events the caller sees and the request
heads the peer reports. The one-shot `connection` case runs first in the same process and shows
that the same field scanner finds exactly one `Connection: close` on the request the peer
received; the fixed-length and chunked cases that precede it show the response-header scanner
finding the fields the close-delimited case requires to be absent. -/

/-- Every value of one response field, so a repeated field is not hidden by the first. -/
def headerValues (headers : Array Header) (name : String) : Array String :=
  headers.filterMap fun header =>
    if header.nameEq name then some header.value else none

def reportedHeadText (request : PeerRequest) : String :=
  (String.fromUTF8? request.head).getD ""

/-- The `Connection` values of one actual request head the peer reported, read with the same
scanner as the one-shot `checkConnectionClose` control. -/
def reportedConnectionValues (request : PeerRequest) : List String :=
  requestHeadValues (reportedHeadText request) "connection"

/-- The request line of one actual request head the peer reported. -/
def reportedRequestLine (request : PeerRequest) : String :=
  match (reportedHeadText request).splitOn "\r\n" with
  | line :: _ => line
  | [] => ""

/-! ## Declared-length request body sources

A known-length source promises a byte count in `Content-Length` and supplies pieces until it
ends. The peer reports the raw head it received and every byte it read from the carrier through
EOF, so the body count is the carrier total minus that head. A source whose pieces end short or
exceed the declared count is refused by the adapter, and the peer report shows what actually
reached the wire.

The overlong case first drives the same declared-length peer with a raw local control client that
sends the declared five bytes and then two more. That control proves the peer's received-count and
excess reading detect an overrun at all; the adapter's own source is then run against a fresh peer
instance and must show no overrun. The peer answers a request that declares no body as soon as its
head arrives, so an adapter that ignores a body source still completes instead of waiting for a
response the peer would otherwise send only after an EOF. -/

/-- The pieces of a source that declares five body bytes but supplies only three: two bytes, then
one, then its end. -/
def shortPieces : Array ByteArray :=
  #[ByteArray.mk #[0x41, 0x00], ByteArray.mk #[0xFF]]

/-- The pieces of a source that declares five body bytes but supplies seven: one five-byte piece
that fits the declaration, then a two-byte piece that does not. -/
def overlongPieces : Array ByteArray :=
  #[ByteArray.mk #[0x41, 0x00, 0xFF, 0x42, 0x43], ByteArray.mk #[0xDE, 0xAD]]

/-- A known-length source over fixed pieces that counts every body byte it supplies. Each
`openReader` starts a fresh cursor at piece zero, and the counter is shared with the check so the
bytes the source actually yielded can be compared with the bytes the peer actually read. -/
def countedSource (pieces : Array ByteArray) (declared : Nat) (yielded : IO.Ref Nat) :
    BodySource :=
  { length := some declared
    openReader := do
      let cursor ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← cursor.get
        match pieces[index]? with
        | some piece =>
            cursor.set (index + 1)
            yielded.modify (fun total => total + piece.size)
            pure (.piece piece)
        | none => pure .end } }

/-- One POST request carrying a counted body source at the loopback peer's port. -/
def sourceRequest (port : Nat) (path : String) (source : BodySource) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port, path }
    bodySource := some source }

/-- The `Content-Length` value of one request head the peer reported. -/
def reportedContentLength (request : PeerRequest) : Option Nat :=
  match requestHeadValues (reportedHeadText request) "content-length" with
  | [value] => value.toNat?
  | _ => none

/-- The body byte count the peer reported for one request: the carrier's received total minus the
request head the peer also reported. -/
def reportedBodyCount (report : PeerReport) (request : PeerRequest) : Option Nat :=
  match report.bytes.findSome? (fun entry =>
      if entry.1 == request.accept then some entry else none) with
  | some (_, total) => some (total - request.head.size)
  | none => none

/-- Body bytes the peer received beyond the head's declared count, or zero when the body is short
or exactly the declared count. -/
def excessOverDeclared (declared body : Nat) : Nat :=
  if declared < body then body - declared else 0

/-- Run the package peer in its raw local control-client mode against one declared-length peer.
The client writes a request that declares five body bytes and then sends seven, ending the write
side so the peer observes EOF; it reports no bytes of its own. -/
def runControlClient (executable : String) (port : Nat) : IO Bool := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #["control-client", toString port]
    stdin := .null
    stdout := .null
    stderr := .inherit }
  let exitCode ← child.wait
  pure (exitCode == 0)

/-- Assert the one-request declared-length peer report shared by the declared-length cases: the
peer exited, every row parsed, it settled, one carrier accepted exactly one request bound to it,
the observed head carries the declared `Content-Length`, and a `BYTES` row arrived. Returns
whether those held and the body byte count the report implies. -/
def checkLengthReport (failures : Failures) (report : PeerReport) (malformed : Array String)
    (exitCode : UInt32) (declared : Nat) : IO (Bool × Option Nat) := do
  let exited ← checkEq failures "the peer exits successfully" 0 exitCode
  let parsed ← checkTrue failures "every peer report row is well formed" malformed.isEmpty
  let settled ← checkTrue failures "the peer completed its report" report.settled
  let accepted ← checkEq failures "the peer accepted the carrier" #[1] report.accepts
  let oneRequest ← checkEq failures "the peer saw one request" 1 report.requests.size
  let bound ← checkEq failures "the request is bound to the carrier it arrived on"
    #[(1, 1)] (report.requests.map fun request => (request.accept, request.ordinal))
  match report.requests[0]? with
  | none => do
      fail failures "the peer reported the request head" "no request row arrived"
      pure (false, none)
  | some request => do
      let contentLength ← checkEq failures "the peer read the declared Content-Length"
        (some declared) (reportedContentLength request)
      let body := reportedBodyCount report request
      let bodyReported ← checkTrue failures
        "the peer reported the carrier's received byte count" body.isSome
      pure (exited && parsed && settled && accepted && oneRequest && bound && contentLength
        && bodyReported, body)

/-- A known-length source that ends after fewer bytes than it declared is refused before the peer
can wait for the missing bytes, and the peer's receipt through EOF shows exactly the bytes the
source supplied. An adapter that instead ignores the source and writes an empty-bodied request
still receives the peer's response, so the mismatch is the typed failure rather than a stalled
read. -/
def checkShortBodySource (executable : String) : IO Bool :=
  runCase "request body source: a short source is refused with the peer at EOF" fun failures => do
    let yielded ← IO.mkRef (0 : Nat)
    withReportPeer failures executable "length" fun peer => do
      let source := countedSource shortPieces 5 yielded
      match ← exchange {} (sourceRequest peer.port "/short" source) with
      | .error (.sendFailed _) => do
          let (report, malformed, exitCode) ← finishReportPeer peer false
          let sourceTotal ← yielded.get
          let supplied ← checkEq failures "the source supplied the bytes it actually had" 3 sourceTotal
          let (reportOk, body?) ← checkLengthReport failures report malformed exitCode 5
          let bodyOk ←
            match body? with
            | some body => do
                let received ← checkEq failures
                  "the peer's body count is the source's actual total" sourceTotal body
                let short ← checkTrue failures
                  "the peer's body count is short of the declared length" (decide (body < 5))
                pure (received && short)
            | none => pure false
          pure (supplied && reportOk && bodyOk)
      | .error error => do
          fail failures "the adapter reports a typed send failure" (toString error)
          abandonCarrierCase
      | .ok stream => do
          -- The peer answered the empty-bodied request, so this exchange completes and the typed
          -- failure is what records the mismatch instead of a stalled read.
          let _ ←
            match ← collect stream with
            | .error error => fail failures "the exchange completes" (toString error)
            | .ok _ => pure ()
          let _ ← finishReportPeer peer false
          fail failures "the adapter reports a typed send failure"
            "the exchange succeeded with a short body source"
          pure false

/-- An overlong source is refused at the piece that would pass its declared count, so the peer
receives exactly the declared bytes and sees no overrun. A raw local control client first sends
the same declared count with two extra body bytes to the same peer mode, proving the peer's
report distinguishes an overrun from an exact body. An adapter that ignores the source instead
gets the same peer's response, so its mismatch is the typed failure rather than a stalled read. -/
def checkOverlongBodySource (executable : String) : IO Bool :=
  runCase "request body source: an overlong piece is refused before it reaches the peer"
    fun failures => do
    let controlOk ← withReportPeer failures executable "length" fun peer => do
      let clientOk ← runControlClient executable peer.port
      let clientDone ← checkTrue failures "the raw control client completed" clientOk
      let (report, malformed, exitCode) ← finishReportPeer peer false
      let (reportOk, body?) ← checkLengthReport failures report malformed exitCode 5
      let controlBodyOk ←
        match body? with
        | some body => do
            let received ← checkEq failures "the overrun control's received body count" 7 body
            let excess ← checkEq failures
              "the overrun control's excess over the declared count" 2 (excessOverDeclared 5 body)
            pure (received && excess)
        | none => pure false
      pure (clientDone && reportOk && controlBodyOk)
    let adapterOk ← withReportPeer failures executable "length" fun peer => do
      let yielded ← IO.mkRef (0 : Nat)
      let source := countedSource overlongPieces 5 yielded
      match ← exchange {} (sourceRequest peer.port "/overlong" source) with
      | .error (.sendFailed _) => do
          let (report, malformed, exitCode) ← finishReportPeer peer false
          let sourceTotal ← yielded.get
          let supplied ← checkEq failures "the source supplied both pieces before the refusal"
            7 sourceTotal
          let (reportOk, body?) ← checkLengthReport failures report malformed exitCode 5
          let bodyOk ←
            match body? with
            | some body => do
                let received ← checkEq failures
                  "the peer received exactly the declared body bytes" 5 body
                let excess ← checkEq failures "the peer saw no overrun" 0 (excessOverDeclared 5 body)
                pure (received && excess)
            | none => pure false
          pure (supplied && reportOk && bodyOk)
      | .error error => do
          fail failures "the adapter reports a typed send failure" (toString error)
          abandonCarrierCase
      | .ok stream => do
          -- The peer answered the empty-bodied request, so this exchange completes and the typed
          -- failure is what records the mismatch instead of a stalled read.
          let _ ←
            match ← collect stream with
            | .error error => fail failures "the exchange completes" (toString error)
            | .ok _ => pure ()
          let _ ← finishReportPeer peer false
          fail failures "the adapter reports a typed send failure"
            "the exchange succeeded with an overlong body source"
          pure false
    pure (controlOk && adapterOk)

/-! ## Close outcomes

`Connection.close` reports its result in the form the package currently returns for it. These two
readings let one check body observe both the plain close note and the typed outer refusal: only a
typed `.error .busy` is a busy refusal, while a successful result or any other refusal is not. -/

/-- What one `Connection.close` call produced. -/
inductive CloseOutcome where
  /-- The close completed; the value is the carrier's close note. -/
  | closed (note : Option Error)
  /-- The carrier refused because an exchange still owns it. -/
  | busy
  /-- The carrier refused for another reason. -/
  | refused (detail : String)
  /-- The call raised an error instead of returning a result. -/
  | threw (detail : String)
deriving Repr, BEq

/-- Read one `Connection.close` result type into a `CloseOutcome`. -/
class CloseResult (α : Type) where
  classifyClose : α → CloseOutcome

instance : CloseResult (Option Error) where
  classifyClose note := .closed note

instance : CloseResult (Except ConnectionError (Option Error)) where
  classifyClose
    | .ok note => .closed note
    | .error .busy => .busy
    | .error other => .refused (toString other)

/-- Close the carrier and read the result through the package's current close result type. A
raised error is reported as thrown, never as a busy refusal. -/
def closeOutcome (connection : Connection) : IO CloseOutcome := do
  try
    pure (CloseResult.classifyClose (← Connection.close connection))
  catch e =>
    pure (.threw (toString e))

/-- Assert that a close completed without a close error. -/
def checkClosedCleanly (failures : Failures) (check : String)
    (outcome : CloseOutcome) : IO Bool :=
  match outcome with
  | .closed none => pure true
  | .closed (some note) => do
      fail failures check s!"expected no close error, got {repr note}"
      pure false
  | other => do
      fail failures check s!"expected a successful close, got {repr other}"
      pure false

/-- Assert that one collected response is a fixed-length 200 carrying `fixedBody` and completes. -/
def checkFixedResponse (failures : Failures) (label : String)
    (events : Array Event) : IO Bool := do
  let body ← checkEqBytes failures s!"{label}: the body arrives in order"
    fixedBody (bodyBytes events)
  let completed ← checkTrue failures s!"{label}: complete is the last event"
    (lastIsComplete events)
  match headOf? events with
  | none => do
      fail failures s!"{label}: a response head arrives" (s!"{events.size} events")
      pure false
  | some head => do
      let status ← checkEq failures s!"{label}: the status is 200" 200 head.status.code
      let length ← checkEq failures s!"{label}: Content-Length is fixed"
        (some "5") (header? head.headers "content-length")
      pure (status && length && body && completed)

/-- Collect one exchange, recording a typed failure against the case. -/
def collectExchange (failures : Failures) (label : String)
    (exchange : Exchange) : IO (Option (Array Event)) := do
  match ← collect exchange with
  | .error error => do
      fail failures s!"{label}: the response completes" (toString error)
      pure none
  | .ok events => pure (some events)

/-- One carrier carries two same-origin requests: the peer accepts once, receives both complete
heads on that accept, and each head carries no `Connection` field. -/
def checkReusableSecondExchange (executable : String) : IO Bool :=
  runCase "reusable carrier: two requests on one accept" fun failures =>
    withReportPeer failures executable "keepalive" fun peer => do
      let first : Url := {
        scheme := "http", host := "127.0.0.1", port := some peer.port, path := "/first" }
      let second : Url := { first with path := "/second" }
      match ← connect {} { method := .get, url := first } with
      | .error error => do
          fail failures "the carrier opens for the request's origin" (toString error)
          abandonCarrierCase
      | .ok connection => do
          let mut ok := true
          match ← Connection.start connection { method := .get, url := first } with
          | .error error => do
              fail failures "the first exchange starts on the carrier" (toString error)
              ok := false
          | .ok live => do
              match ← collectExchange failures "first exchange" live with
              | none => ok := false
              | some events =>
                  ok := (← checkFixedResponse failures "first exchange" events) && ok
          match ← Connection.start connection { method := .get, url := second } with
          | .error error => do
              fail failures "the second exchange starts on the same carrier"
                (toString error)
              ok := false
          | .ok live => do
              match ← collectExchange failures "second exchange" live with
              | none => ok := false
              | some events =>
                  ok := (← checkFixedResponse failures "second exchange" events) && ok
          let closeNote ← closeOutcome connection
          ok := (← checkClosedCleanly failures
            "the carrier closes without an error" closeNote) && ok
          let (report, malformed, exitCode) ← finishReportPeer peer false
          ok := (← checkPeerReport failures report malformed exitCode #[1]
            #[(1, 1), (1, 2)]) && ok
          ok := (← checkEq failures "the peer received the two named requests in order"
            #["GET /first HTTP/1.1", "GET /second HTTP/1.1"]
            (report.requests.map reportedRequestLine)) && ok
          let reportedHeadBytes :=
            report.requests.foldl (fun total request => total + request.head.size) 0
          ok := (← checkEq failures
            "the peer's byte count equals the request head byte total"
            #[(1, reportedHeadBytes)] report.bytes) && ok
          ok := (← checkEq failures "each request head carries no Connection field"
            #[0, 0]
            (report.requests.map fun request =>
              (reportedConnectionValues request).length)) && ok
          pure ok

/-- A fixed-length response carrying `Connection: close` ends the carrier: the old connection
refuses another exchange, and request 2 arrives on a newly accepted carrier. -/
def checkCloseHeaderRefusesReuse (executable : String) : IO Bool :=
  runCase "closing response head: another exchange is refused" fun failures =>
    withReportPeer failures executable "closeheader" fun peer => do
      let first : Url := {
        scheme := "http", host := "127.0.0.1", port := some peer.port, path := "/first" }
      let second : Url := { first with path := "/second" }
      match ← connect {} { method := .get, url := first } with
      | .error error => do
          fail failures "the first carrier opens" (toString error)
          abandonCarrierCase
      | .ok connection => do
          let mut ok := true
          match ← Connection.start connection { method := .get, url := first } with
          | .error error => do
              fail failures "the first exchange starts" (toString error)
              ok := false
          | .ok live => do
              match ← collectExchange failures "first exchange" live with
              | none => ok := false
              | some events => do
                  ok := (← checkFixedResponse failures "first exchange" events) && ok
                  match headOf? events with
                  | none => pure ()
                  | some head =>
                      ok := (← checkEq failures
                        "the first response asks the client to close"
                        #["close"] (headerValues head.headers "connection")) && ok
          let reusable ← Connection.reusable? connection
          ok := (← checkTrue failures
            "the closing response left the carrier non-reusable" (!reusable)) && ok
          match ← Connection.start connection { method := .get, url := second } with
          | .error (.notReusable _) =>
              ok := (← checkTrue failures "the old carrier refuses a second exchange"
                true) && ok
          | .error error => do
              fail failures "the old carrier refuses a second exchange" (toString error)
              ok := false
          | .ok _ => do
              fail failures "the old carrier refuses a second exchange"
                "an exchange started"
              ok := false
          let oldClose ← closeOutcome connection
          ok := (← checkClosedCleanly failures
            "the old carrier closes without an error" oldClose) && ok
          match ← connect {} { method := .get, url := second } with
          | .error error => do
              fail failures "a new carrier opens for the second request" (toString error)
              ok := false
          | .ok fresh => do
              match ← Connection.start fresh { method := .get, url := second } with
              | .error error => do
                  fail failures "the second exchange starts on the new carrier"
                    (toString error)
                  ok := false
              | .ok live => do
                  match ← collectExchange failures "second exchange" live with
                  | none => ok := false
                  | some events =>
                      ok := (← checkFixedResponse failures "second exchange" events) && ok
              let freshClose ← closeOutcome fresh
              ok := (← checkClosedCleanly failures
                "the new carrier closes without an error" freshClose) && ok
          let (report, malformed, exitCode) ← finishReportPeer peer false
          ok := (← checkPeerReport failures report malformed exitCode #[1, 2]
            #[(1, 1), (2, 1)]) && ok
          ok := (← checkEq failures "the peer received the two named requests in order"
            #["GET /first HTTP/1.1", "GET /second HTTP/1.1"]
            (report.requests.map reportedRequestLine)) && ok
          pure ok

/-- A close-delimited response ends the carrier even without an explicit `Connection` field: the
first response carries none of `Content-Length`, `Transfer-Encoding` or `Connection`, the old
connection refuses another exchange, and request 2 arrives on a newly accepted carrier. -/
def checkCloseDelimitedRefusesReuse (executable : String) : IO Bool :=
  runCase "close-delimited response: another exchange is refused" fun failures =>
    withReportPeer failures executable "closedelim" fun peer => do
      let first : Url := {
        scheme := "http", host := "127.0.0.1", port := some peer.port, path := "/first" }
      let second : Url := { first with path := "/second" }
      match ← connect {} { method := .get, url := first } with
      | .error error => do
          fail failures "the first carrier opens" (toString error)
          abandonCarrierCase
      | .ok connection => do
          let mut ok := true
          match ← Connection.start connection { method := .get, url := first } with
          | .error error => do
              fail failures "the first exchange starts" (toString error)
              ok := false
          | .ok live => do
              match ← collectExchange failures "first exchange" live with
              | none => ok := false
              | some events => do
                  ok := (← checkTrue failures
                    "first exchange: complete is the last event"
                    (lastIsComplete events)) && ok
                  ok := (← checkEqBytes failures
                    "first exchange: the body runs to the peer's close"
                    closeBody (bodyBytes events)) && ok
                  match headOf? events with
                  | none => do
                      fail failures "first exchange: a response head arrives"
                        (s!"{events.size} events")
                      ok := false
                  | some head => do
                      ok := (← checkEq failures "first exchange: the status is 200"
                        200 head.status.code) && ok
                      ok := (← checkEq failures
                        "first exchange: no Content-Length is reported"
                        #[] (headerValues head.headers "content-length")) && ok
                      ok := (← checkEq failures
                        "first exchange: no Transfer-Encoding is reported"
                        #[] (headerValues head.headers "transfer-encoding")) && ok
                      ok := (← checkEq failures
                        "first exchange: no Connection field is reported"
                        #[] (headerValues head.headers "connection")) && ok
          let reusable ← Connection.reusable? connection
          ok := (← checkTrue failures
            "the close-delimited response left the carrier non-reusable" (!reusable)) && ok
          match ← Connection.start connection { method := .get, url := second } with
          | .error (.notReusable _) =>
              ok := (← checkTrue failures "the old carrier refuses a second exchange"
                true) && ok
          | .error error => do
              fail failures "the old carrier refuses a second exchange" (toString error)
              ok := false
          | .ok _ => do
              fail failures "the old carrier refuses a second exchange"
                "an exchange started"
              ok := false
          let oldClose ← closeOutcome connection
          ok := (← checkClosedCleanly failures
            "the old carrier closes without an error" oldClose) && ok
          match ← connect {} { method := .get, url := second } with
          | .error error => do
              fail failures "a new carrier opens for the second request" (toString error)
              ok := false
          | .ok fresh => do
              match ← Connection.start fresh { method := .get, url := second } with
              | .error error => do
                  fail failures "the second exchange starts on the new carrier"
                    (toString error)
                  ok := false
              | .ok live => do
                  match ← collectExchange failures "second exchange" live with
                  | none => ok := false
                  | some events =>
                      ok := (← checkFixedResponse failures "second exchange" events) && ok
              let freshClose ← closeOutcome fresh
              ok := (← checkClosedCleanly failures
                "the new carrier closes without an error" freshClose) && ok
          let (report, malformed, exitCode) ← finishReportPeer peer false
          ok := (← checkPeerReport failures report malformed exitCode #[1, 2]
            #[(1, 1), (2, 1)]) && ok
          ok := (← checkEq failures "the peer received the two named requests in order"
            #["GET /first HTTP/1.1", "GET /second HTTP/1.1"]
            (report.requests.map reportedRequestLine)) && ok
          pure ok

/-- A request naming another origin is refused at the carrier boundary before any request byte
reaches the peer: the error names both origins and the accepted carrier carries no request.
`Connection.close` shuts down the socket write side, so the peer drains all bytes to EOF before
`END` completes the report. This is not a full close; Std.Async may retain the socket resources
until its handle is finalized. -/
def checkForeignOriginRefused (executable : String) : IO Bool :=
  runCase "carrier origin: a foreign-origin request is refused before a write"
    fun failures =>
      withReportPeer failures executable "guard" fun peer => do
        let originA : Url := {
          scheme := "http", host := "127.0.0.1", port := some peer.port, path := "/first" }
        let originB : Url := { originA with host := "127.0.0.2" }
        match ← connect {} { method := .get, url := originA } with
        | .error error => do
            fail failures "the carrier opens for origin A" (toString error)
            abandonCarrierCase
        | .ok connection => do
            let mut ok := true
            match ← Connection.start connection { method := .get, url := originB } with
            | .error (.exchange (.invalidUrl detail)) => do
                ok := (← checkTrue failures "the refusal names the carried origin"
                  (detail.contains s!"http://127.0.0.1:{peer.port}")) && ok
                ok := (← checkTrue failures "the refusal names the requested origin"
                  (detail.contains s!"http://127.0.0.2:{peer.port}")) && ok
            | .error error => do
                fail failures
                  "the foreign-origin request is refused as an origin mismatch"
                  (toString error)
                ok := false
            | .ok _ => do
                fail failures
                  "the foreign-origin request is refused as an origin mismatch"
                  "an exchange started"
                ok := false
            let closeNote ← closeOutcome connection
            ok := (← checkClosedCleanly failures
              "the carrier closes without an error" closeNote) && ok
            let (report, malformed, exitCode) ← finishReportPeer peer true
            ok := (← checkPeerReport failures report malformed exitCode #[1] #[]) && ok
            ok := (← checkTrue failures "the accepted carrier carried no request"
              report.requests.isEmpty) && ok
            ok := (← checkEq failures "the accepted carrier received no bytes"
              #[(1, 0)] report.bytes) && ok
            pure ok

/-! ## Start and close arbitration

One carrier carries a first request whose body is larger than the loopback send and receive
buffers. The peer reports that request's head and then stops reading until this check releases it,
so the first public `Connection.start` is still inside its request write when the competing call
is made. The competing call is the actor's public action: no carrier field is read, and the only
evidence is the two public results and the peer's received bytes. -/

/-- A body larger than any loopback send or receive buffer, so a peer that stops reading leaves
the request write outstanding without any clock or elapsed-time assumption. -/
def overlapBody : ByteArray :=
  ByteArray.mk (Array.ofFn (fun (_ : Fin (32 * 1024 * 1024)) => (0x5A : UInt8)))

def overlapUrl (port : Nat) : Url := {
  scheme := "http", host := "127.0.0.1", port := some port, path := "/held" }

/-- One public start run on a task of its own. A raised error is kept apart from the public
result so a failure names it rather than being read as busy. -/
abbrev StartTask := Task (Except IO.Error (Except ConnectionError Exchange))

/-- Wait for a task, keeping a raised error distinct from a returned public result. -/
def awaitTask {α : Type} (task : Task (Except IO.Error α)) : IO (Except String α) := do
  match ← IO.wait task with
  | .ok result => pure (.ok result)
  | .error error => pure (.error (toString error))

/-- Wait for a start task. -/
def awaitStart (task : StartTask) : IO (Except String (Except ConnectionError Exchange)) :=
  awaitTask task

/-- The first public start, on its own task, followed by the peer's `READY` row. The row means the
peer received the complete request head and paused, so the task that writes the body is still
outstanding. -/
def startWinner (connection : Connection) (request : Request) (peer : ReportPeer) :
    IO (StartTask × Array String) := do
  let task ← IO.asTask (do Connection.start connection request)
  let rows ← waitForPeerRow peer "READY"
  pure (task, rows)

/-- Issue the second public start on its own task, signalling once the call has been entered, so
the caller releases the peer only after the competing call is under way. -/
def startCompetitor (connection : Connection) (request : Request)
    (entered : IO.Promise Unit) : IO StartTask :=
  IO.asTask (do
    entered.resolve ()
    Connection.start connection request)

/-- The public start result as one line, so a failed assertion names what actually happened. -/
def describeStart (result : Except ConnectionError Exchange) : String :=
  match result with
  | .ok _ => ".ok exchange"
  | .error error => s!".error {toString error}"

/-- Release the paused peer so the first request's body is read and the carrier's remaining bytes
are drained. -/
def releasePeer (peer : ReportPeer) : IO Unit := do
  peer.child.stdin.putStr "RELEASE\n"
  peer.child.stdin.flush

/-- The peer's exact winning-request byte assertion: the request head it actually reported plus
the known body length this check wrote. -/
def checkWinningRequestBytes (failures : Failures) (bodyLength : Nat)
    (report : PeerReport) : IO Bool :=
  match report.requests[0]? with
  | none => do
      fail failures "the peer reported the winning request head" "no request row arrived"
      pure false
  | some request =>
      checkEq failures
        "the peer's byte total is the winning request head plus its known body"
        #[(1, request.head.size + bodyLength)] report.bytes

def checkOverlappingStarts (executable : String) : IO Bool :=
  runCase "arbitration: a second start during the first write is busy" fun failures =>
    withReportPeer failures executable "overlap" fun peer => do
      let url := overlapUrl peer.port
      let first : Request := { method := .post, url, body := overlapBody }
      match ← connect {} first with
      | .error error => do
          fail failures "the carrier opens for the request's origin" (toString error)
          abandonCarrierCase
      | .ok connection => do
          let mut ok := true
          let (winnerTask, prelude) ← startWinner connection first peer
          let entered ← IO.Promise.new
          let second : Request := { method := .get, url, body := ByteArray.empty }
          let competitor ← startCompetitor connection second entered
          let _ ← IO.wait entered.result!
          releasePeer peer
          let winner ← awaitStart winnerTask
          let competitorResult ← awaitStart competitor
          match winner with
          | .error detail => do
              fail failures "the first start returns a live exchange" detail
              ok := false
          | .ok (.error error) => do
              fail failures "the first start returns a live exchange" (toString error)
              ok := false
          | .ok (.ok live) => do
              match ← collectExchange failures "first exchange" live with
              | none => ok := false
              | some events =>
                  ok := (← checkFixedResponse failures "first exchange" events) && ok
          ok := (← (match competitorResult with
            | .error detail => do
                fail failures "the second start is refused as typed busy"
                  s!"the start task raised {detail}"
                pure false
            | .ok (.ok _) => do
                fail failures "the second start is refused as typed busy"
                  "the start returned a live exchange"
                pure false
            | .ok (.error .busy) => pure true
            | .ok (.error error) => do
                fail failures "the second start is refused as typed busy"
                  s!"expected .error .busy, got .error {toString error}"
                pure false)) && ok
          let closeNote ← closeOutcome connection
          ok := (← checkClosedCleanly failures
            "the winning carrier closes without an error" closeNote) && ok
          let (report, malformed, exitCode) ← finishReportPeerFrom peer prelude false
          ok := (← checkPeerReport failures report malformed exitCode #[1]
            #[(1, 1)]) && ok
          ok := (← checkTrue failures "the peer announced its pause" report.ready) && ok
          ok := (← checkEq failures "the peer received the winning request"
            #["POST /held HTTP/1.1"] (report.requests.map reportedRequestLine)) && ok
          ok := (← checkWinningRequestBytes failures overlapBody.size report) && ok
          pure ok

def checkStartRacingClose (executable : String) : IO Bool :=
  runCase "arbitration: a close during the first write is busy" fun failures =>
    withReportPeer failures executable "overlap" fun peer => do
      let url := overlapUrl peer.port
      let first : Request := { method := .post, url, body := overlapBody }
      match ← connect {} first with
      | .error error => do
          fail failures "the carrier opens for the request's origin" (toString error)
          abandonCarrierCase
      | .ok connection => do
          let mut ok := true
          let (winnerTask, prelude) ← startWinner connection first peer
          let entered ← IO.Promise.new
          let closeTask ← IO.asTask (do
            entered.resolve ()
            closeOutcome connection)
          let _ ← IO.wait entered.result!
          releasePeer peer
          let during ← awaitTask closeTask
          match during with
          | .error detail => do
              fail failures "the close is observed as a typed result" detail
              ok := false
          | .ok outcome =>
              ok := (← checkEq failures
                "the close during the winning write is refused as typed busy"
                CloseOutcome.busy outcome) && ok
          let winner ← awaitStart winnerTask
          match winner with
          | .ok (.ok live) => do
              match ← collectExchange failures "first exchange" live with
              | none => ok := false
              | some events =>
                  ok := (← checkFixedResponse failures "first exchange" events) && ok
          | .error detail => do
              fail failures "the winning exchange completes after the refused close" detail
              ok := false
          | .ok (.error error) => do
              fail failures "the winning exchange completes after the refused close"
                (toString error)
              ok := false
          let after ← closeOutcome connection
          ok := (← checkEq failures "the completed carrier closes successfully"
            (.closed none) after) && ok
          let later : Request := {
            method := .get, url := { url with path := "/after" } }
          match ← Connection.start connection later with
          | .error (.notReusable _) =>
              ok := (← checkTrue failures
                "a start after the close is refused as not reusable" true) && ok
          | .error error => do
              fail failures "a start after the close is refused as not reusable"
                s!"expected .error .notReusable, got .error {toString error}"
              ok := false
          | .ok _ => do
              fail failures "a start after the close is refused as not reusable"
                "an exchange started"
              ok := false
          let (report, malformed, exitCode) ← finishReportPeerFrom peer prelude false
          ok := (← checkPeerReport failures report malformed exitCode #[1]
            #[(1, 1)]) && ok
          ok := (← checkTrue failures "the peer announced its pause" report.ready) && ok
          ok := (← checkEq failures "the peer received the winning request"
            #["POST /held HTTP/1.1"] (report.requests.map reportedRequestLine)) && ok
          ok := (← checkWinningRequestBytes failures overlapBody.size report) && ok
          pure ok

/-- A readable rendering of one exchange event, for a failure that names what arrived instead of
the expected typed receive failure. -/
def describeEvent (event : Event) : String :=
  match event with
  | .head head => s!"a head event with status {head.status.code}"
  | .body bytes => s!"a body event of {bytes.size} bytes"
  | .trailers fields => s!"a trailer event with {fields.size} fields"
  | .complete => "the complete event"

/-! ## Release after the observed reset

One carrier carries one request; the peer reports the request it received, abortively closes, and
only then prints `RESET`. The caller reads that row before it pulls the exchange or releases the
carrier, so the write-side shutdown it reaches runs after the peer's abortive close. A shutdown
that finds the connection already gone is a completed shutdown, not a close error: the public
close reports no note. -/

/-- The public close of a carrier whose owner has observed the peer's reset: the peer's `RESET`
row is read before the exchange pull and the release, the pull is the typed receive failure, and
the close result carries no note. -/
def checkReleaseAfterObservedReset (executable : String) : IO Bool :=
  runCase "reset before release: the carrier closes without a close error" fun failures =>
    withReportPeer failures executable "close-before-release" fun peer => do
      let target : Url := {
        scheme := "http", host := "127.0.0.1", port := some peer.port, path := "/release" }
      match ← connect {} { method := .get, url := target } with
      | .error error => do
          fail failures "the carrier opens for the request's origin" (toString error)
          abandonCarrierCase
      | .ok connection => do
          let mut ok := true
          match ← Connection.start connection { method := .get, url := target } with
          | .error error => do
              fail failures "the exchange starts on the carrier" (toString error)
              abandonCarrierCase
          | .ok live => do
              -- The peer prints `RESET` after its abortive close, so reading that row proves the
              -- reset was sent before this caller pulls or releases the carrier. The rows before
              -- it are the peer's own report of the carrier and the request it received.
              let prelude ← waitForPeerRow peer "RESET"
              let reportPrelude := prelude.pop
              let (observed, observedMalformed) := parseReport reportPrelude
              ok := (← checkEq failures "the peer's accepted carriers" #[1]
                observed.accepts) && ok
              ok := (← checkEq failures
                "the request is bound to the carrier it arrived on"
                #[(1, 1)]
                (observed.requests.map fun request =>
                  (request.accept, request.ordinal))) && ok
              ok := (← checkEq failures "the peer received the named request"
                #["GET /release HTTP/1.1"]
                (observed.requests.map reportedRequestLine)) && ok
              ok := (← checkTrue failures "every peer report row is well formed"
                observedMalformed.isEmpty) && ok
              ok := (← checkEq failures
                "the peer reports its reset before the caller releases the carrier"
                (some "RESET") prelude.back?) && ok
              let first ← nextEvent live
              match first with
              | .error (.receiveFailed _) => pure ()
              | .error error => do
                  fail failures "the pull after the reset is a typed receive failure"
                    s!"expected a receive failure, got {toString error}"
                  ok := false
              | .ok none => do
                  fail failures "the pull after the reset is a typed receive failure"
                    "expected a receive failure, got .ok none"
                  ok := false
              | .ok (some event) => do
                  fail failures "the pull after the reset is a typed receive failure"
                    s!"expected a receive failure, got .ok (some {describeEvent event})"
                  ok := false
              let closeNote ← closeOutcome connection
              ok := (← checkClosedCleanly failures
                "the carrier closes after the observed reset without an error" closeNote) && ok
              let (report, malformed, exitCode) ←
                finishReportPeerFrom peer reportPrelude false
              ok := (← checkEq failures "the peer exits successfully" 0 exitCode) && ok
              ok := (← checkTrue failures "every trailing peer report row is well formed"
                malformed.isEmpty) && ok
              ok := (← checkTrue failures "the peer completed its report" report.settled) && ok
              pure ok

/-- The focused classifier check: every shutdown exception other than the Linux disconnect stays
a typed send failure, and an `invalidArgument` carrying errno 22 is one of them. -/
def checkShutdownErrnoControl : IO Bool :=
  runCase "classifier: invalidArgument errno 22 stays a send failure" fun failures => do
    let classified := TransportStd.InternalTesting.classifySocketShutdown
      (.invalidArgument none 22 "a controlled shutdown failure")
    match classified with
    | .error (.sendFailed _) => pure true
    | .error error => do
        fail failures "errno 22 is a typed send failure"
          s!"expected .error (.sendFailed _), got .error {toString error}"
        pure false
    | .ok () => do
        fail failures "errno 22 is a typed send failure"
          "expected .error (.sendFailed _), got .ok ()"
        pure false

/-- The focused carrier-read edge: a zero-count read reports an empty byte array without running
the underlying read callback, while a positive count runs it and reports its bytes. One shared
callback counter serves both reads, so the zero-count assertion uses a detector the positive
control proves counts: the counter stays at zero after the zero count, and the positive count
raises it by exactly one. The seam's callback stands in for the socket or TLS read, so the case
needs no peer and no network. -/
def checkZeroCountRead : IO Bool :=
  runCase "carrier read: a zero count reads nothing" fun failures => do
    let calls ← IO.mkRef (0 : Nat)
    let zero ← TransportStd.InternalTesting.readExchangeCount 0 fun _ => do
      calls.modify fun count => count + 1
      pure (.ok (some (ByteArray.mk #[42])))
    let zeroNotCalled ← checkEq failures
      "the zero-count read does not run the underlying read callback" 0 (← calls.get)
    let zeroEmpty ←
      match zero with
      | .ok (some bytes) =>
          checkEqBytes failures "the zero-count read reports an empty result"
            ByteArray.empty bytes
      | .ok none => do
          fail failures "the zero-count read reports an empty result"
            "expected .ok (some <empty>), got .ok none"
          pure false
      | .error error => do
          fail failures "the zero-count read reports an empty result"
            s!"expected .ok (some <empty>), got .error {toString error}"
          pure false
    let callsBeforePositive ← calls.get
    let positive ← TransportStd.InternalTesting.readExchangeCount 4 fun count => do
      calls.modify fun observed => observed + 1
      pure (.ok (some (ByteArray.mk #[UInt8.ofNat count])))
    let positiveInvoked ← checkEq failures
      "the positive-count read runs the underlying read callback exactly once"
      (callsBeforePositive + 1) (← calls.get)
    let positiveBytes ←
      match positive with
      | .ok (some bytes) =>
          checkEqBytes failures "the positive-count read reports the callback's bytes"
            (ByteArray.mk #[4]) bytes
      | .ok none => do
          fail failures "the positive-count read reports the callback's bytes"
            "expected .ok (some [4]), got .ok none"
          pure false
      | .error error => do
          fail failures "the positive-count read reports the callback's bytes"
            s!"expected .ok (some [4]), got .error {toString error}"
          pure false
    pure (zeroNotCalled && zeroEmpty && positiveInvoked && positiveBytes)

/-! ## Pooled close wait

Two public `Carrier.close` calls act on one acquired carrier, and no exchange ever starts on it,
so the peer sees the acquisition's accept and no request bytes. The first close reaches the seam's
gate after it has reserved the carrier. The second close is started while the first is held there:
its result is raced without a clock against the signal the non-owner close emits immediately
before it waits, so that signal must arrive while the second close is still pending, not after it
has reported the carrier's still-unfinished close note. -/

section PoolCloseWait

open Std.Async

/-- A `Unit` signal that settles at most once. The hook that reports a wait and the check's
cleanup can both try to settle it, so a losing selector observer always finishes and the same
promise is never resolved twice. -/
structure OneShot where
  /-- The underlying one-shot promise. -/
  promise : IO.Promise Unit
  /-- Whether the promise was already resolved, guarded by the mutex. -/
  resolved : Std.Mutex Bool

/-- A fresh unresolved signal. -/
def OneShot.new : IO OneShot := do
  let promise ← IO.Promise.new
  let resolved ← Std.Mutex.new false
  pure { promise, resolved }

/-- Settle the signal, at most once. A later call is a no-op; only the call that flips the
guarded flag resolves the promise. -/
def OneShot.resolve (signal : OneShot) : IO Unit := do
  let winner ← signal.resolved.atomically do
    let already ← get
    if already then
      return false
    else do
      set true
      return true
  if winner then signal.promise.resolve ()

/-- The signal's result task, so a check can await it or select on it. -/
def OneShot.result! (signal : OneShot) : Task Unit :=
  signal.promise.result!

/-- A selector that resolves with `task`'s result once it finishes. Its `unregisterFn` does
nothing: this selector owns only the observation, so a race that ends some other way leaves the
task running. -/
private def taskSelector {α : Type} (task : Task α) : Selector α where
  tryFn := do
    if ← IO.hasFinished task then
      return some task.get
    else
      return none
  registerFn waiter := do
    discard <| BaseIO.mapTask (fun result =>
      let lose := pure ()
      let win promise := promise.resolve (.ok result)
      waiter.race lose win) task
  unregisterFn := pure ()

/-- One acquired carrier, closed twice through the public pooled carrier. The first close is held
inside the seam's pre-release gate with the second close task launched while the gate is held, and
the second close's result is raced against the signal its wait emits: the signal must win while
the close is still pending. Releasing the gate requires both closes to return the same clean
result, and the guard peer must report one accept with no request and no bytes. -/
def checkPoolCloseWait (executable : String) : IO Bool :=
  runCase "pool close: a second close waits for the first to finish" fun failures =>
    withReportPeer failures executable "guard" fun peer => do
      let request : Request := {
        method := .get
        url := {
          scheme := "http", host := "127.0.0.1", port := some peer.port,
          path := "/pool-close-wait" } }
      let carrier : Http.Session.Pool.Carrier Connection Error := pooledCarrier {}
      match ← carrier.acquire request with
      | .error error => do
          fail failures "the pooled carrier opens without starting an exchange"
            (toString error)
          abandonCarrierCase
      | .ok connection => do
          let mut ok := true
          let hookEntered ← OneShot.new
          let hookRelease ← OneShot.new
          let waitSignal ← OneShot.new
          let hooks : InternalTesting.ConnectionCloseHooks := {
            beforeRelease := do
              hookEntered.resolve
              let _ ← IO.wait hookRelease.result!
              pure ()
            onWait := waitSignal.resolve }
          let gated := InternalTesting.connectionWithCloseHooks connection hooks
          let first ← IO.asTask (do carrier.close gated)
          let mut second : Option (Task (Except IO.Error (Option Error))) := none
          let mut gateEntered := false
          try
            let ownerAttempt : Selectable (Option (Except IO.Error (Option Error))) :=
              { selector := taskSelector first
                cont := fun result => pure (some result) }
            let ownerGate : Selectable (Option (Except IO.Error (Option Error))) :=
              { selector := taskSelector hookEntered.result!
                cont := fun () => pure none }
            match ← Async.block (Selectable.one #[ownerAttempt, ownerGate]) with
            | none => do
                gateEntered := true
                let secondTask ← IO.asTask (do carrier.close gated)
                second := some secondTask
                let attempt : Selectable (Option (Except IO.Error (Option Error))) :=
                  { selector := taskSelector secondTask
                    cont := fun result => pure (some result) }
                let signal : Selectable (Option (Except IO.Error (Option Error))) :=
                  { selector := taskSelector waitSignal.result!
                    cont := fun () => pure none }
                match ← Async.block (Selectable.one #[attempt, signal]) with
                | none => do
                    let secondFinished ← IO.hasFinished secondTask
                    ok := (← checkTrue failures
                      "the second public close is still pending while the first close holds the carrier"
                      (!secondFinished)) && ok
                | some (.ok result) => do
                    waitSignal.resolve
                    fail failures
                      "the second public close is still pending while the first close holds the carrier"
                      s!"it returned {repr result} without waiting"
                    ok := false
                | some (.error error) => do
                    waitSignal.resolve
                    fail failures
                      "the second public close is still pending while the first close holds the carrier"
                      s!"it raised {toString error} without waiting"
                    ok := false
            | some (.ok result) => do
                hookEntered.resolve
                fail failures "the first public close reaches the seam's pre-release gate"
                  s!"it returned {repr result} without reaching the gate"
                ok := false
            | some (.error error) => do
                hookEntered.resolve
                fail failures "the first public close reaches the seam's pre-release gate"
                  s!"it raised {toString error} before reaching the gate"
                ok := false
          catch error => do
            hookEntered.resolve
            waitSignal.resolve
            fail failures "the pooled close wait completes" s!"it raised {error}"
            ok := false
          finally
            hookRelease.resolve
          let firstOutcome ← IO.wait first
          let secondOutcome? ←
            match second with
            | none => pure none
            | some secondTask => do
                let outcome ← IO.wait secondTask
                pure (some outcome)
          if !gateEntered then do
            -- The reserving close never reached the gate, so the carrier may still hold an open
            -- socket whose EOF the guard peer needs. Release the original unhooked carrier, then
            -- stop or reap the peer; cleanup errors are recorded but are not close assertions.
            try
              match ← carrier.close connection with
              | none => pure ()
              | some error => do
                  fail failures "the setup-failure cleanup closes the carrier"
                    (toString error)
            catch error => do
              fail failures "the setup-failure cleanup closes the carrier" (toString error)
            let cleanup ← stopReportChild peer.child
            for (check, detail) in cleanup do
              fail failures check detail
            pure false
          else do
            let (report, malformed, exitCode) ← finishReportPeer peer true
            match firstOutcome with
            | .error taskError => do
                fail failures "the first public close completes" (toString taskError)
                ok := false
            | .ok result => do
                ok := (← checkEq failures "the first public close reports a clean result"
                  (none : Option Error) result) && ok
            match secondOutcome? with
            | none => do
                fail failures "the second public close completes" "its task was never started"
                ok := false
            | some (.error taskError) => do
                fail failures "the second public close completes" (toString taskError)
                ok := false
            | some (.ok result) => do
                ok := (← checkEq failures "the second public close reports a clean result"
                  (none : Option Error) result) && ok
            let identical ←
              match firstOutcome, secondOutcome? with
              | .ok firstNote, some (.ok secondNote) =>
                  checkEq failures "both public closes report the same result"
                    firstNote secondNote
              | _, _ => pure false
            ok := identical && ok
            ok := (← checkPeerReport failures report malformed exitCode #[1] #[]) && ok
            ok := (← checkTrue failures "the peer saw no request" report.requests.isEmpty) && ok
            ok := (← checkEq failures "the accepted carrier received no bytes"
              #[(1, 0)] report.bytes) && ok
            pure ok

end PoolCloseWait

/-! ## Terminal typed failure

A receive failure ends the exchange: the same exchange reports the typed failure once, and the
next pull reports that no further increment will arrive. -/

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

/-! ## Bounded whole-response checks

The response source is an in-file listener on an ephemeral `127.0.0.1` port: the package peer has
no large or compressed response mode, so these fixture bytes live in the check. Each case drives
the public `Http.Session.Pool.sendBounded` over `TransportStd.pooledPool` and asserts the exact
typed outcome. -/

/-- One deterministic local response source. The listener is bound before the case starts, so its
ephemeral port is known before the pool connects. -/
structure BoundedSource where
  port : Nat
  task : Task (Except IO.Error Unit)

/-- Bind, listen and serve `response` once to the first accepted connection, then shut the write
side down. A client that abandons the exchange after a bound refusal makes the send fail; the
fixture then ends quietly, because the case's assertion is the pool outcome, not the fixture. -/
def startBoundedSource (response : ByteArray) : IO BoundedSource := do
  let server ← Std.Async.TCP.Socket.Server.mk
  server.bind (Std.Net.SocketAddress.v4
    { addr := Std.Net.IPv4Addr.mk
        #v[(127 : UInt8), (0 : UInt8), (0 : UInt8), (1 : UInt8)]
      port := 0 })
  server.listen 8
  let bound ← server.getSockName
  let port ←
    match bound with
    | .v4 address => pure address.port.toNat
    | .v6 _ => throw (IO.userError "the bounded fixture listener bound a non-IPv4 address")
  let task ← IO.asTask (do
      try
        let client ← Std.Async.Async.block server.accept
        let _ ← Std.Async.Async.block (client.recv? 65536)
        Std.Async.Async.block (client.sendAll #[response])
        Std.Async.Async.block client.shutdown
      catch _ => pure ())
    _root_.Task.Priority.dedicated
  pure { port, task }

/-- Join the fixture only when it has finished: an exchange that failed before connecting leaves
the listener parked in `accept`, and the process must not wait on it. -/
def finishBoundedSource (source : BoundedSource) : IO Unit := do
  if ← IO.hasFinished source.task then
    match source.task.get with
    | .ok () => pure ()
    | .error _ => pure ()
  else
    pure ()

/-- One raw HTTP/1.1 response with a matching `Content-Length` and the fixture's extra fields. -/
def boundedResponseBytes (headers : Array (String × String))
    (body : ByteArray) : IO ByteArray := do
  let mut head := "HTTP/1.1 200 OK\r\nContent-Length: " ++ toString body.size ++ "\r\n"
  for (name, value) in headers do
    match Header.of? name value with
    | .error error =>
        throw (IO.userError s!"the bounded fixture header {name} is invalid: {reprStr error}")
    | .ok _ => head := head ++ name ++ ": " ++ value ++ "\r\n"
  pure ((head ++ "\r\n").toUTF8 ++ body)

/-- A pool over the public std adapter operation, with no idle retention, so every case closes its
own carrier and no case depends on another's reuse. -/
def boundedPool : IO (Http.Session.Pool Connection Error) := do
  let config : Http.Session.Pool.Config Error :=
    { maxIdlePerOrigin := 0, now := pure 0 }
  pooledPool config {}

def boundedRequest (port : Nat) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/bounded" } }

/-- `count` copies of `byte`. -/
def boundedOctets (count : Nat) (byte : UInt8) : ByteArray :=
  ByteArray.mk (Array.replicate count byte)

/-- The exact typed body-too-large failure at `expected`. -/
def checkBoundedTypedError (failures : Failures) (label : String)
    (expected : WireError)
    (outcome : Except (Http.Session.BoundedFailure Error) Response) : IO Bool :=
  match outcome with
  | .error (.error (.protocolFailed (.wire error))) =>
      checkEq failures label expected error
  | .error (.error error) => do
      fail failures label
        s!"expected the wire failure {repr expected}, got the adapter failure {reprStr error}"
      pure false
  | .error .cannotEnforceBodyBound => do
      fail failures label
        s!"expected the wire failure {repr expected}, got cannotEnforceBodyBound"
      pure false
  | .ok response => do
      fail failures label
        s!"expected the wire failure {repr expected}, got a response with {response.body.size} body octets"
      pure false

/-- The exact accepted response with `expectedBody`. -/
def checkBoundedAccepted (failures : Failures) (label : String)
    (expectedBody : ByteArray)
    (outcome : Except (Http.Session.BoundedFailure Error) Response) : IO Bool :=
  match outcome with
  | .ok response => do
      let sizeOk ← checkEq failures (label ++ ": body size")
        expectedBody.size response.body.size
      let bytesOk ← checkEqBytes failures (label ++ ": body bytes")
        expectedBody response.body
      pure (sizeOk && bytesOk)
  | .error (.error error) => do
      fail failures label
        s!"expected the response, got the adapter failure {reprStr error}"
      pure false
  | .error .cannotEnforceBodyBound => do
      fail failures label "expected the response, got cannotEnforceBodyBound"
      pure false

/-- A valid gzip member whose optional comment field is over 1 MiB and whose single fixed-Huffman
block still expands to 64 `A` octets. The ten-byte header sets only `FCOMMENT`, so a decoder that
bounds the plain output accepts the member while a bound on the encoded bytes refuses it. -/
def boundedGzipCommentBody : ByteArray :=
  let header := ByteArray.mk
    #[0x1F, 0x8B, 0x08, 0x10, 0x00, 0x00, 0x00, 0x00, 0x02, 0x03]
  let comment := ByteArray.mk
    ((Array.replicate 1048600 (0x41 : UInt8)).push (0x00 : UInt8))
  let deflateAndTrailer := ByteArray.mk
    #[0x73, 0x74, 0xA4, 0x0C, 0x00, 0x00,
      0x3C, 0x62, 0x4C, 0x41, 0x40, 0x00, 0x00, 0x00]
  header ++ comment ++ deflateAndTrailer

/-- The compressed fixture's own controls: its encoded size is over the shared default and its
opt-in decode is exactly the 64-octet plain body, so the case distinguishes a bound on assembled
bytes from a bound on decoded output. -/
def checkBoundedGzipFixture (failures : Failures) (label : String)
    (encoded : ByteArray) : IO Bool := do
  let sizeOk ← checkTrue failures
    (label ++ ": the gzip fixture's encoded size exceeds the shared default")
    (encoded.size > Http.Wire.defaultMaxBodyBytes)
  match Header.of? "Content-Encoding" "gzip" with
  | .error error => do
      fail failures (label ++ ": the gzip fixture decodes to exactly 64 A octets")
        s!"the Content-Encoding fixture was refused: {reprStr error}"
      pure false
  | .ok header =>
      match decodeContentEncoding { maxDecodedBodyBytes := 64 } #[header] encoded with
      | .ok plain => do
          let decodeOk ← checkEqBytes failures
            (label ++ ": the gzip fixture decodes to exactly 64 A octets")
            (boundedOctets 64 0x41) plain
          pure (sizeOk && decodeOk)
      | .error error => do
          fail failures (label ++ ": the gzip fixture decodes to exactly 64 A octets")
            s!"the decode reported {reprStr error}"
          pure false

/-- S1: an omitted limit selects the shared default, and the compressed fixture's assembled body
is over it, so the exact typed failure carries that default. -/
def checkBoundedCompressedDefault : IO Bool :=
  runCase "S1 std pooled: gzip over the shared default is the typed bound failure" fun failures => do
    let encoded := boundedGzipCommentBody
    let fixtureOk ← checkBoundedGzipFixture failures "S1" encoded
    let response ← boundedResponseBytes #[("Content-Encoding", "gzip")] encoded
    let source ← startBoundedSource response
    let pool ← boundedPool
    let outcome ← Http.Session.Pool.sendBounded pool (boundedRequest source.port)
    let resultOk ← checkBoundedTypedError failures
      "S1: the bounded call reports bodyTooLarge at the shared default"
      (.bodyTooLarge Http.Wire.defaultMaxBodyBytes) outcome
    finishBoundedSource source
    pure (fixtureOk && resultOk)

/-- S3: an omitted limit applies the shared default to an identity body of exactly one octet more
than that default, with a matching `Content-Length`. -/
def checkBoundedIdentityDefault : IO Bool :=
  runCase "S3 std pooled: identity over the shared default is the typed bound failure" fun failures => do
    let body := boundedOctets (Http.Wire.defaultMaxBodyBytes + 1) 0x42
    let fixtureOk ← checkTrue failures
      "S3: the identity fixture is exactly one octet over the shared default"
      (body.size == Http.Wire.defaultMaxBodyBytes + 1)
    let response ← boundedResponseBytes #[] body
    let source ← startBoundedSource response
    let pool ← boundedPool
    let outcome ← Http.Session.Pool.sendBounded pool (boundedRequest source.port)
    let resultOk ← checkBoundedTypedError failures
      "S3: the bounded call reports bodyTooLarge at the shared default"
      (.bodyTooLarge Http.Wire.defaultMaxBodyBytes) outcome
    finishBoundedSource source
    pure (fixtureOk && resultOk)

/-- S5: an explicit limit above the shared default admits a body that is above the default and at
or below that selected limit, returned byte for byte. -/
def checkBoundedRaisedLimit : IO Bool :=
  runCase "S5 std pooled: an explicit raised limit admits a body above the default" fun failures => do
    let selectedLimit := Http.Wire.defaultMaxBodyBytes + 1024
    let body := boundedOctets (Http.Wire.defaultMaxBodyBytes + 512) 0x43
    let fixtureOk ← checkTrue failures
      "S5: the fixture body is above the shared default and within the selected limit"
      (Http.Wire.defaultMaxBodyBytes < body.size && body.size <= selectedLimit)
    let response ← boundedResponseBytes #[] body
    let source ← startBoundedSource response
    let pool ← boundedPool
    let outcome ← Http.Session.Pool.sendBounded pool (boundedRequest source.port) selectedLimit
    let resultOk ← checkBoundedAccepted failures
      "S5: the bounded call returns the exact fixture body" body outcome
    finishBoundedSource source
    pure (fixtureOk && resultOk)

/-- S7: an explicit limit below the shared default refuses a body that exceeds the selected limit
while staying below the default, and the carried bound is the selected one. -/
def checkBoundedLoweredLimit : IO Bool :=
  runCase "S7 std pooled: an explicit lowered limit refuses a body below the default" fun failures => do
    let selectedLimit := 512
    let body := boundedOctets (selectedLimit + 1) 0x44
    let fixtureOk ← checkTrue failures
      "S7: the fixture body exceeds the selected limit and stays below the shared default"
      (body.size > selectedLimit && body.size < Http.Wire.defaultMaxBodyBytes)
    let response ← boundedResponseBytes #[] body
    let source ← startBoundedSource response
    let pool ← boundedPool
    let outcome ← Http.Session.Pool.sendBounded pool (boundedRequest source.port) selectedLimit
    let resultOk ← checkBoundedTypedError failures
      "S7: the bounded call reports bodyTooLarge at the selected limit"
      (.bodyTooLarge selectedLimit) outcome
    finishBoundedSource source
    pure (fixtureOk && resultOk)

/-- Run only the bounded whole-response cases, so the focused route needs no peer executable. -/
def runBoundedBody : IO UInt32 := do
  let mut ok := true
  ok := (← checkBoundedCompressedDefault) && ok
  ok := (← checkBoundedIdentityDefault) && ok
  ok := (← checkBoundedRaisedLimit) && ok
  ok := (← checkBoundedLoweredLimit) && ok
  pure (if ok then 0 else 1)

/-- Run only the zero-count carrier-read case, which needs no peer and no network. -/
def runZeroCountRead : IO UInt32 := do
  let ok ← checkZeroCountRead
  pure (if ok then 0 else 1)

/-! ## Entry point -/

/-- Run only the pooled close-wait case against the guard peer, so the focused route does not run
the rest of the check suite. -/
def runPoolCloseWait (peerExecutable : String) : IO UInt32 := do
  if !(← System.FilePath.pathExists peerExecutable) then do
    IO.println s!"FAIL peer: the loopback peer executable is missing at {peerExecutable}"
    IO.println
      s!"     build it with: cc -O2 -std=c11 -Wall -Wextra -o {peerExecutable} peer/peer.c"
    pure 1
  else do
    let ok ← checkPoolCloseWait peerExecutable
    pure (if ok then 0 else 1)

/-- Run the close-regression cases and the classifier control against the guard peers, so the
focused route does not run the rest of the check suite. -/
def runCloseRegressions (peerExecutable : String) : IO UInt32 := do
  if !(← System.FilePath.pathExists peerExecutable) then do
    IO.println s!"FAIL peer: the loopback peer executable is missing at {peerExecutable}"
    IO.println
      s!"     build it with: cc -O2 -std=c11 -Wall -Wextra -o {peerExecutable} peer/peer.c"
    pure 1
  else do
    let mut ok := true
    ok := (← checkStartRacingClose peerExecutable) && ok
    ok := (← checkCloseHeaderRefusesReuse peerExecutable) && ok
    ok := (← checkCloseDelimitedRefusesReuse peerExecutable) && ok
    ok := (← checkReleaseAfterObservedReset peerExecutable) && ok
    ok := (← checkShutdownErrnoControl) && ok
    pure (if ok then 0 else 1)

/-- Run every case, taking the peer path from the first argument or `TRANSPORT_STD_PEER`. -/
def runAll (args : List String) : IO UInt32 := do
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
  ok := (← checkZeroCountRead) && ok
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
    ok := (← checkStreamingUpload peerExecutable) && ok
    ok := (← checkShortBodySource peerExecutable) && ok
    ok := (← checkOverlongBodySource peerExecutable) && ok
    ok := (← checkHead peerExecutable) && ok
    ok := (← checkConnectionClose peerExecutable) && ok
    ok := (← checkReusableSecondExchange peerExecutable) && ok
    ok := (← checkCloseHeaderRefusesReuse peerExecutable) && ok
    ok := (← checkCloseDelimitedRefusesReuse peerExecutable) && ok
    ok := (← checkForeignOriginRefused peerExecutable) && ok
    ok := (← checkOverlappingStarts peerExecutable) && ok
    ok := (← checkStartRacingClose peerExecutable) && ok
    ok := (← checkTerminalReceiveFailure peerExecutable) && ok
    pure (if ok then 0 else 1)

/-- The focused `--pool-close-wait` or `--close-regressions` route, or the full suite. -/
def run (args : List String) : IO UInt32 := do
  match args with
  | ["--bounded-body"] => runBoundedBody
  | ["--zero-count-read"] => runZeroCountRead
  | "--pool-close-wait" :: rest =>
      match rest with
      | [peerExecutable] => runPoolCloseWait peerExecutable
      | _ => do
          IO.println "usage: transport-std-check --pool-close-wait <peer-executable>"
          pure 1
  | "--close-regressions" :: rest =>
      match rest with
      | [peerExecutable] => runCloseRegressions peerExecutable
      | _ => do
          IO.println "usage: transport-std-check --close-regressions <peer-executable>"
          pure 1
  | _ => runAll args

end StdCheck

def main (args : List String) : IO UInt32 := StdCheck.run args

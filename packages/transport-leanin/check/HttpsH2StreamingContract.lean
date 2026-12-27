/-
  Loopback behavior contract for HTTPS HTTP/2 `.streaming` with a gated `Request.bodySource`
  and `options := { retainBody := false }`.

  Actor: Lean caller tasks on a one-worker `LeanIn.Runtime.Executor` with carriers, driving the
  public `TransportLeanin.Client` `Standalone`, `StreamHandle` and typed outcomes; the wire actor
  is the check-owned `HttpsH2StreamingPeer` OpenSSL TLS process selecting ALPN `h2` on
  `127.0.0.1` at an ephemeral port, with runtime-generated certificates under an absolute
  temporary directory outside the repository.

  Boundary: public `Standalone.new`/`openStream`/`run`/`close`, `StreamHandle.streamId?`/`next?`/
  `await`/`cancel`/`deadline`, typed `StreamEvent`/`StreamPolicyFailure`/`Response`/`Client.Error`
  values, and peer observations (`PORT`/`LISTENING`, accepted connections, ALPN selection,
  decoded request paths, exact request DATA/END validation lines, response DATA/END lines,
  `WINDOW_UPDATE` direction/stream/increment observations, consumption timing lines, client
  `RST_STREAM` lines, `CLIENT_DATA_AFTER_RST`, `CLOSE`, `DONE`). No private connection/handle/
  lane/mutex/backend state is named or read, no public network is reached, and no wall-clock
  sleep or elapsed-time assertion is used.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `https-h2-streaming-bidi-early-response`: two concurrent `.streaming` POST streams with gated
    request body sources and `retainBody := false`; the peer sends `/bidi-a` response HEADERS and
    DATA `early-a` before any request body DATA, the client consumes them while the body gate is
    still parked, then releases gated body pieces totaling 80,000 octets under peer credit; the
    peer reconstructs both exact request bodies and END_STREAM and both streams deliver exact
    response events/trailers/empty terminal await with no client `RST_STREAM`.
  * `https-h2-streaming-nonretaining-credit`: `/credit-a` `.streaming` POST with a gated body
    source plus `/credit-sibling`; before the client consumes `/credit-a` DATA the peer observes
    the connection `WINDOW_UPDATE 0 4096` immediately and zero stream-level `WINDOW_UPDATE` for
    `/credit-a`, serves the sibling, then observes exactly one stream `WINDOW_UPDATE` increment
    4096 after consumption; trailers/END follow and a later `/credit-reuse` request completes on
    the same accepted connection.
  * `https-h2-streaming-headers-only`: the peer answers one HEADERS block with
    `END_HEADERS|END_STREAM`; `next?` yields `.head` then `.end` (never `.trailers`, then
    `.ok none`), and `await` returns the same status/headers with empty trailers and empty body,
    cached on repetition.
  * `https-h2-streaming-cancel-deadline`: `cancel` and `deadline` phases each signal a stream
    whose gated body reader has returned a first piece and is parked on a caller-owned IO latch;
    the peer sees exactly one client `RST_STREAM` CANCEL code 8 on that stream, none on the
    sibling, the sibling completes, the handle returns the sticky typed `.stream (.cancelled)` /
    `.stream (.deadline)` failure, the parked reader is not force-woken before the caller releases
    its own latch, and after release the peer sees zero late DATA frames after the reset.
  * `https-h2-streaming-interleaved-burst`: an interleaved request-body and response-burst script
    on one connection with `/burst-a` and `/burst-b`; exact both-stream reconstruction and event
    sequences, asserting no `.wantRead`-during-write typed failure (and reporting the exact typed
    failure if reproduced).
  * `https-h2-streaming-interleaved-burst-keyupdate`: the same script with a TLS 1.3 KeyUpdate
    request on the first `/burst-a` response write, probing a legitimate post-handshake
    read-on-write and reporting the exact typed failure if reproduced.

  Run from the package directory with the peer executable and a writable certificate directory
  passed through the environment:
    lake build transport-leanin-https-h2-streaming-contract &&
    TRANSPORT_LEANIN_HTTPS_H2_PEER=<peer> TRANSPORT_LEANIN_HTTPS_H2_CERTS=<dir> \
      lake exe transport-leanin-https-h2-streaming-contract
-/
import TransportLeanin
import TransportLeanin.Client
import Http.Client.Config
import Http.H2
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex

open Http
open TransportLeanin.Client

namespace HttpsH2StreamingContract

abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error
abbrev Push := LeanIn.Task.Item → BaseIO Unit

/-! ## Reporting and response assertions -/

def finishRow (label : String) (failures : List String) : IO Bool := do
  let result ← match failures with
    | [] => do
        IO.println s!"PASS {label}"
        pure true
    | _ => do
        IO.println s!"FAIL {label}: {String.intercalate "; " failures}"
        pure false
  (← IO.getStdout).flush
  pure result

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def headerPairs (headers : Array Header) : List (String × String) :=
  headers.toList.map fun header => (header.name, header.value)

def headersEqual (expected : List (String × String)) (headers : Array Header) : Bool :=
  headerPairs headers == expected

def bytesEqual (expected actual : ByteArray) : Bool :=
  expected.toList == actual.toList

def describeStreamEvent : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.head response) =>
      s!"head(status={response.status.code}, version={response.version.major}, headers={reprStr (headerPairs response.headers)})"
  | some (.data bytes) => s!"data({describeBytes bytes})"
  | some (.trailers fields) => s!"trailers({reprStr (headerPairs fields)})"
  | some .end => "end"
  | some (.piece (.data bytes)) => s!"piece.data({describeBytes bytes})"
  | some (.piece (.trailers fields)) =>
      s!"piece.trailers({reprStr (headerPairs fields)})"
  | some (.message bytes) => s!"message({describeBytes bytes})"

def isWantReadDuringWrite (failure : PolicyFailure) : Bool :=
  match failure with
  | .stream (.transport (.connectionLost detail)) =>
      detail ==
        "writing to the HTTP/2 connection failed: the TLS session asked for input during a write"
  | _ => false

def describeStreamFailure (failure : PolicyFailure) : String :=
  let text := reprStr failure
  if isWantReadDuringWrite failure then
    s!"{text} [REPRODUCED .wantRead during TLS write]"
  else text

def responseFailures (label : String) (expectedStatus : Nat) (expectedMajor : Nat)
    (expectedBody : ByteArray) (response : Response) : List String :=
  (if response.status.code != expectedStatus then
    [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
   else [])
  ++ (if response.version.major != expectedMajor then
    [s!"{label}: expected HTTP version major {expectedMajor}, got {response.version.major}"]
   else [])
  ++ (if !bytesEqual expectedBody response.body then
    [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
   else [])

def expectRunOk (label : String) (expectedStatus : Nat) (expectedMajor : Nat)
    (expectedBody : ByteArray)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) : List String :=
  match outcome with
  | .ok response => responseFailures label expectedStatus expectedMajor expectedBody response
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} major {expectedMajor} body {describeBytes expectedBody}, got error {reprStr failure}"]

def expectStreamFailure {α : Type} (label : String)
    (pred : PolicyFailure → Bool) (detail : String)
    (outcome : Except PolicyFailure α) : List String :=
  match outcome with
  | .error failure =>
      if pred failure then []
      else [s!"{label}: expected {detail}, got error {describeStreamFailure failure}"]
  | .ok _ => [s!"{label}: expected {detail}, got ok"]

def expectStreamOkUnit (label : String)
    (outcome : Except PolicyFailure Unit) : List String :=
  match outcome with
  | .ok () => []
  | .error failure => [s!"{label}: expected .ok (), got error {describeStreamFailure failure}"]

def expectHeadEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expectedStatus : Nat) (expectedHeaders : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.head response)) =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected head status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if response.version.major != 2 then
          [s!"{label}: expected head version major 2, got {response.version.major}"]
         else [])
      ++ (if !headersEqual expectedHeaders response.headers then
          [s!"{label}: expected head headers {reprStr expectedHeaders}, got {reprStr (headerPairs response.headers)}"]
         else [])
  | .ok event => [s!"{label}: expected head event, got {describeStreamEvent event}"]
  | .error failure => [s!"{label}: expected head event, got error {describeStreamFailure failure}"]

def expectDataEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expected : ByteArray) : List String :=
  match outcome with
  | .ok (some (.data bytes)) =>
      if bytesEqual expected bytes then []
      else [s!"{label}: expected data {describeBytes expected}, got {describeBytes bytes}"]
  | .ok event => [s!"{label}: expected data event, got {describeStreamEvent event}"]
  | .error failure => [s!"{label}: expected data event, got error {describeStreamFailure failure}"]

def expectTrailersEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expected : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.trailers fields)) =>
      if headersEqual expected fields then []
      else [s!"{label}: expected trailers {reprStr expected}, got {reprStr (headerPairs fields)}"]
  | .ok event => [s!"{label}: expected trailers event, got {describeStreamEvent event}"]
  | .error failure => [s!"{label}: expected trailers event, got error {describeStreamFailure failure}"]

def expectEndEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok (some .end) => []
  | .ok event => [s!"{label}: expected end event, got {describeStreamEvent event}"]
  | .error failure => [s!"{label}: expected end event, got error {describeStreamFailure failure}"]

def expectNextNone (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok none => []
  | .ok event => [s!"{label}: expected .ok none, got {describeStreamEvent event}"]
  | .error failure => [s!"{label}: expected .ok none, got error {describeStreamFailure failure}"]

def expectAwaitEmptyBody (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedTrailers : List (String × String))
    (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      (if response.version.major != 2 then
        [s!"{label}: expected response version major 2, got {response.version.major}"]
       else [])
      ++ (if response.status.code != expectedStatus then
          [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
         else [])
      ++ (if !headersEqual expectedHeaders response.headers then
          [s!"{label}: expected headers {reprStr expectedHeaders}, got {reprStr (headerPairs response.headers)}"]
         else [])
      ++ (if !headersEqual expectedTrailers response.trailers then
          [s!"{label}: expected trailers {reprStr expectedTrailers}, got {reprStr (headerPairs response.trailers)}"]
         else [])
      ++ (if response.body.size != 0 then
          [s!"{label}: expected an empty body, got {describeBytes response.body}"]
         else [])
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} with an empty body, got error {describeStreamFailure failure}"]

def expectAwaitCached (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedTrailers : List (String × String))
    (first second : Except PolicyFailure Response) : List String :=
  expectAwaitEmptyBody s!"{label} first" expectedStatus expectedHeaders expectedTrailers first
    ++ expectAwaitEmptyBody s!"{label} repeated" expectedStatus expectedHeaders
         expectedTrailers second

def expectStandaloneCloseNone (label : String)
    (outcome : Except TransportLeanin.Client.Error (Option TransportLeanin.Client.Error)) :
    List String :=
  match outcome with
  | .ok none => []
  | .ok (some error) => [s!"{label}: expected .ok none, got .ok (some {reprStr error})"]
  | .error error => [s!"{label}: expected .ok none, got .error {reprStr error}"]

def isCancelledStream : PolicyFailure → Bool
  | .stream (.cancelled) => true
  | _ => false

def isDeadlineStream : PolicyFailure → Bool
  | .stream (.deadline) => true
  | _ => false

def streamIdNat?
    (outcome : Except PolicyFailure (Option UInt32)) : Option Nat :=
  match outcome with
  | .ok (some id) => some id.toNat
  | _ => none

/-! ## Blocking gates, signals and parked-reader latch -/

structure BlockGate where
  released : Std.Mutex Bool
  cv : Std.Condvar

def BlockGate.new : IO BlockGate := do
  pure { released := ← Std.Mutex.new (false : Bool), cv := ← Std.Condvar.new }

def BlockGate.release (gate : BlockGate) : IO Unit := do
  gate.released.atomically do set true
  gate.cv.notifyAll

def BlockGate.wait (gate : BlockGate) : IO Unit :=
  gate.released.atomicallyOnce gate.cv
    (pred := do return (← get))
    (k := do pure ())

def newGates (count : Nat) : IO (Array BlockGate) := do
  let mut gates := #[]
  for _ in [:count] do
    gates := gates.push (← BlockGate.new)
  pure gates

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def runUnpinnedIO {α : Type} (push : Push) (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _task ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

/-- A caller-owned IO latch: `enter` announces the parked reader and blocks on a condition
variable; `release` unblocks it. `noteReturned` is called by the body source after `next`
returns, and `hasReturned` observes that without waking anything. -/
structure ParkLatch where
  push : Push
  released : Std.Mutex Bool
  cv : Std.Condvar
  entered : LeanIn.Task.Join Unit
  returned : LeanIn.Task.Join Unit
  returnedFlag : Std.Mutex Bool

def ParkLatch.new (push : Push) : IO ParkLatch := do
  pure { push := push
         released := ← Std.Mutex.new (false : Bool)
         cv := ← Std.Condvar.new
         entered := ← LeanIn.Task.Join.new (α := Unit)
         returned := ← LeanIn.Task.Join.new (α := Unit)
         returnedFlag := ← Std.Mutex.new (false : Bool) }

def ParkLatch.enter (latch : ParkLatch) : IO Unit := do
  LeanIn.Task.Join.resolveFirst latch.entered latch.push ()
  latch.released.atomicallyOnce latch.cv
    (pred := do return (← get))
    (k := do pure ())

def ParkLatch.release (latch : ParkLatch) : IO Unit := do
  latch.released.atomically do set true
  latch.cv.notifyAll

def ParkLatch.noteReturned (latch : ParkLatch) : IO Unit := do
  latch.returnedFlag.atomically do set true
  LeanIn.Task.Join.resolveFirst latch.returned latch.push ()

def ParkLatch.hasReturned (latch : ParkLatch) : IO Bool :=
  latch.returnedFlag.atomically do pure (← get)

/-! ## Body sources and fixed deterministic bytes -/

def repeatByte (size value : Nat) : ByteArray :=
  ByteArray.mk (Array.mk (List.replicate size (UInt8.ofNat value)))

def pieceSum (pieces : Array ByteArray) : Nat :=
  pieces.toList.foldl (fun total piece => total + piece.size) 0

def gatedPiecesSource (pieces : Array ByteArray) (gates : Array BlockGate) : BodySource :=
  { length := some (pieceSum pieces)
    openReader := do
      let cursor ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← cursor.get
        match pieces[index]?, gates[index]? with
        | some piece, some gate => do
            gate.wait
            cursor.set (index + 1)
            pure (.piece piece)
        | _, _ => pure .end } }

def parkingSource (firstPiece latePiece : ByteArray) (latch : ParkLatch) : BodySource :=
  { length := some (firstPiece.size + latePiece.size)
    openReader := do
      let step ← IO.mkRef (0 : Nat)
      pure { next := do
        let current ← step.get
        if current == 0 then
          step.set 1
          pure (.piece firstPiece)
        else if current == 1 then
          step.set 2
          latch.enter
          latch.noteReturned
          pure (.piece latePiece)
        else
          pure .end } }

def bidiAPieces : Array ByteArray :=
  #[repeatByte 20000 65, repeatByte 30000 66, repeatByte 30000 67]

def bidiBPieces : Array ByteArray := #["bidi-b-".toUTF8, "request".toUTF8]

def creditAPieces : Array ByteArray := #["credit-request-a".toUTF8]

def creditResponseBody : ByteArray :=
  ByteArray.mk ((Array.range 4096).map fun index => UInt8.ofNat ((index * 29 + 11) % 251))

def headersOnlyPieces : Array ByteArray :=
  #["headers-only-".toUTF8, "request".toUTF8]

def burstARequestPieces : Array ByteArray :=
  (Array.range 8).map fun index => repeatByte 2048 (index + 1)

def burstAResponseBursts : Array ByteArray :=
  (Array.range 8).map fun index => repeatByte 1024 (97 + index)

def burstBResponseBursts : Array ByteArray :=
  (Array.range 8).map fun index => repeatByte 512 (65 + index)

def bidiAHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "bidi-a")]

def bidiATrailers : List (String × String) :=
  [("x-checksum", "bidi-a-sum"), ("x-tail", "done-a")]

def bidiBHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "bidi-b")]

def bidiBTrailers : List (String × String) :=
  [("x-checksum", "bidi-b-sum"), ("x-tail", "done-b")]

def creditAHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "credit-a")]

def creditATrailers : List (String × String) :=
  [("x-checksum", "credit-sum"), ("x-tail", "done")]

def creditSiblingHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "credit-sibling")]

def headersOnlyHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-only", "yes")]

def siblingHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "sibling")]

def burstAHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "burst-a")]

def burstATrailers : List (String × String) :=
  [("x-checksum", "burst-a-sum"), ("x-tail", "done-a")]

def burstBHeaders : List (String × String) :=
  [("content-type", "text/plain"), ("x-stream-id", "burst-b")]

def burstBTrailers : List (String × String) :=
  [("x-checksum", "burst-b-sum"), ("x-tail", "done-b")]

/-! ## Peer process driver -/

structure Peer where
  port : Nat
  acceptCountNow : IO (Option Nat)
  sendLine : String → IO Bool
  waitForLinePrefix : String → IO (Option String)
  finish : IO (UInt32 × List String)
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

def startPeer (executable : String) (args : Array String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := args
    stdin := .piped
    stdout := .piped
    stderr := .inherit }
  let killAndWait : IO Unit := do
    try child.kill catch _ => pure ()
    try
      let _ ← child.wait
      pure ()
    catch _ => pure ()
  try
    let portLine ← readLineFrom child.stdout 128
    let portText := portLine.trimAscii.toString
    let port? : Option Nat :=
      if portText.startsWith "PORT " then
        (portText.drop 5).toString.toNat?
      else
        none
    match port? with
    | some port =>
        if port == 0 || port > 65535 then
          killAndWait
          throw (IO.userError
            s!"the loopback peer reported port {port}, not a nonzero port in 1..65535")
        else do
          let readyLine ← readLineFrom child.stdout 128
          let readyText := readyLine.trimAscii.toString
          if readyText != "LISTENING" then do
            killAndWait
            throw (IO.userError
              s!"the loopback peer printed {reprStr readyText} instead of LISTENING")
          let pending ← IO.mkRef ([] : List String)
          let resultRef ← IO.mkRef (none : Option (UInt32 × List String))
          let sendLine (text : String) : IO Bool := do
            try
              child.stdin.putStr (text ++ "\n")
              child.stdin.flush
              pure true
            catch _ => pure false
          let readLine? : IO (Option String) := do
            let line ← readLineFrom child.stdout 4096
            if line == "" then pure none else pure (some line)
          let collect : IO (UInt32 × List String) := do
            match ← resultRef.get with
            | some result => pure result
            | none => do
                let mut remaining : List String := []
                let mut go := true
                while go do
                  match ← readLine? with
                  | some line => remaining := line :: remaining
                  | none => go := false
                let code ← child.wait
                let buffered ← pending.get
                let lines := buffered ++ remaining.reverse
                resultRef.set (some (code, lines))
                pure (code, lines)
          let finish : IO (UInt32 × List String) := do
            match ← resultRef.get with
            | some result => pure result
            | none => do
                let _ ← sendLine "STOP"
                collect
          let stop : IO Unit := do
            match ← resultRef.get with
            | some _ => pure ()
            | none => do
                killAndWait
                let _ ← collect
                pure ()
          let acceptCountNow : IO (Option Nat) := do
            match ← resultRef.get with
            | some _ => pure none
            | none => do
                if !(← sendLine "COUNT") then pure none
                else do
                  let bufferedRef ← IO.mkRef ([] : List String)
                  let mut answer : Option Nat := none
                  let mut fuel := 64
                  while fuel > 0 && answer.isNone do
                    fuel := fuel - 1
                    match ← readLine? with
                    | none => fuel := 0
                    | some line =>
                        if line.startsWith "ACCEPT_COUNT " then
                          answer := (line.dropPrefix? "ACCEPT_COUNT ").bind fun text =>
                            text.toString.trimAscii.toString.toNat?
                        else do
                          let current ← bufferedRef.get
                          bufferedRef.set (line :: current)
                  let buffered ← bufferedRef.get
                  let previous ← pending.get
                  pending.set (previous ++ buffered.reverse)
                  pure answer
          let waitForLinePrefix (linePrefix : String) : IO (Option String) := do
            let existing ← pending.get
            match existing.find? (fun line => line.startsWith linePrefix) with
            | some line => pure (some line)
            | none => do
                let mut answer : Option String := none
                let mut stopped := false
                while !stopped do
                  match ← readLine? with
                  | none => stopped := true
                  | some line => do
                      let current ← pending.get
                      pending.set (current ++ [line])
                      if line.startsWith linePrefix then
                        answer := some line
                        stopped := true
                pure answer
          pure { port := port, acceptCountNow := acceptCountNow, sendLine := sendLine,
                 waitForLinePrefix := waitForLinePrefix, finish := finish, stop := stop }
    | none =>
        killAndWait
        throw (IO.userError
          s!"the loopback peer printed {reprStr portText} instead of a `PORT <n>` readiness line")
  catch error =>
    killAndWait
    throw error

def withPeer (label : String) (executable : String) (args : Array String)
    (body : Peer → IO (List String)) : IO (List String) := do
  let peer? ←
    try pure (some (← startPeer executable args))
    catch error => do
      IO.println s!"FAIL {label}: starting the loopback peer failed: {error}"
      pure none
  match peer? with
  | none => pure [s!"{label}: the loopback peer failed to start"]
  | some peer => do
      let bodyFailures ←
        try body peer
        catch error => do
          IO.println s!"FAIL {label}: the scenario threw: {error}"
          pure [s!"the scenario threw: {error}"]
      let collected? ← if bodyFailures.isEmpty then pure (some (← peer.finish)) else pure none
      match collected? with
      | none =>
          peer.stop
          pure bodyFailures
      | some (code, lines) =>
          let exitFailures :=
            (if code != 0 then
              [s!"the peer exited {code}: {String.intercalate " | " (lines.take 8)}"]
             else [])
            ++ (if code == 0 && !(lines.contains "DONE") then
                  ["the peer exited 0 without a DONE line"]
                else [])
          pure (bodyFailures ++ exitFailures)

/-! ## Peer observation parsing -/

def peerValues (start : String) (lines : List String) : List String :=
  lines.filterMap fun line =>
    match line.dropPrefix? start with
    | some value => some value.toString.trimAscii.toString
    | none => none

def peerHasExact (line : String) (lines : List String) : Bool :=
  lines.contains line

def peerAcceptLines (lines : List String) : List String :=
  lines.filter fun line => line.startsWith "ACCEPT "

def peerAlpnSelected (lines : List String) : List String :=
  peerValues "ALPN SELECTED " lines

def parseRequestLine (line : String) : Option (Nat × Nat × String) :=
  match line.splitOn " " with
  | ["REQUEST", connText, streamText, path] =>
      match connText.toNat?, streamText.toNat? with
      | some conn, some stream => some (conn, stream, path)
      | _, _ => none
  | _ => none

def peerRequests (lines : List String) : List (Nat × Nat × String) :=
  lines.filterMap parseRequestLine

def requestsForPath (requests : List (Nat × Nat × String)) (path : String) :
    List (Nat × Nat × String) :=
  requests.filter fun entry => entry.2.2 == path

def requestForPath? (requests : List (Nat × Nat × String)) (path : String) :
    Option (Nat × Nat × String) :=
  requests.find? fun entry => entry.2.2 == path

def requestStreamForPath? (requests : List (Nat × Nat × String)) (path : String) :
    Option Nat :=
  match requestForPath? requests path with
  | some (_, stream, _) => some stream
  | none => none

def lineIndex? (line : String) (lines : List String) : Option Nat :=
  let rec go (index : Nat) : List String → Option Nat
    | [] => none
    | head :: tail => if head == line then some index else go (index + 1) tail
  go 0 lines

def expectValues (label name : String) (expected actual : List String) : List String :=
  if actual == expected then []
  else [s!"{label}: expected {name} {reprStr expected}, got {reprStr actual}"]

def expectOrderedLines (label : String) (targets : List String) (lines : List String) :
    List String :=
  let rec go : List String → Option Nat → List String
    | [], _ => []
    | target :: rest, previous =>
        match lineIndex? target lines with
        | none => [s!"{label}: peer did not report {reprStr target}"] ++ go rest previous
        | some index =>
            let orderFailure :=
              match previous with
              | some p =>
                  if p < index then []
                  else [s!"{label}: peer line {reprStr target} at index {index} did not follow index {p}"]
              | none => []
            orderFailure ++ go rest (some index)
  go targets none

def acceptCountFailures (label : String) (expected : Nat) (lines : List String) : List String :=
  let actual := (peerAcceptLines lines).length
  if actual == expected then []
  else [s!"{label}: expected {expected} accepted connections, got {actual}"]

def commonPeerFailures (label : String) (lines : List String)
    (expectedPaths : List String) : List String :=
  acceptCountFailures label 1 lines
    ++ expectValues label "ALPN selected" ["h2"] (peerAlpnSelected lines)
    ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
        else [s!"{label}: peer did not observe PREFACE and CLIENT_SETTINGS"])
    ++ (if (peerRequests lines).map (fun entry => entry.2.2) == expectedPaths then []
        else [s!"{label}: expected request paths {reprStr expectedPaths}, got {reprStr ((peerRequests lines).map fun entry => entry.2.2)}"])
    ++ (if (peerRequests lines).length == expectedPaths.length &&
           (peerRequests lines).all (fun entry => entry.1 == 0) then []
        else [s!"{label}: expected {expectedPaths.length} request(s) on connection 0, got {reprStr (peerRequests lines)}"])
    ++ (if peerHasExact "CLOSE 0" lines then []
        else [s!"{label}: peer did not observe CLOSE 0"])

def checkAcceptCountNow (label : String) (peer : Peer) (expected : Nat) :
    LeanIn.Task.Async (List String) := do
  match ← LeanIn.Task.Async.ofIO peer.acceptCountNow with
  | some actual =>
      if actual == expected then pure []
      else pure [s!"{label}: expected {expected} accepted connections, got {actual}"]
  | none => pure [s!"{label}: the peer did not answer the accepted-connection count"]

/-! ## Certificate material (runtime, outside the repository) -/

structure CertPaths where
  certsDir : String
  ca : String
  serverCert : String
  serverKey : String

def runOpenSsl (label : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := "openssl", args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii.toString}")

def generateCertificates (certsDir : String) : IO CertPaths := do
  if !(← System.FilePath.pathExists certsDir) then
    IO.FS.createDirAll certsDir
  let caCert := certsDir ++ "/ca.crt"
  let caKey := certsDir ++ "/ca.key"
  let serverCert := certsDir ++ "/server.crt"
  let serverKey := certsDir ++ "/server.key"
  let leafCsr := certsDir ++ "/leaf.csr"
  let leafExt := certsDir ++ "/leaf.ext"
  runOpenSsl "CA root" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", caKey, "-out", caCert, "-days", "2",
    "-subj", "/CN=transport-leanin https h2 streaming check CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  runOpenSsl "leaf key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey, "-out", leafCsr, "-subj", "/CN=localhost"]
  IO.FS.writeFile leafExt
    ("subjectAltName=DNS:localhost\n"
      ++ "basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=serverAuth\n")
  runOpenSsl "leaf certificate signing" #[
    "x509", "-req", "-in", leafCsr, "-CA", caCert, "-CAkey", caKey,
    "-CAcreateserial", "-out", serverCert, "-days", "2", "-sha256",
    "-extfile", leafExt]
  pure { certsDir, ca := caCert, serverCert, serverKey }

/-! ## Executor, controls and request helpers -/

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def noteFailures (ref : Std.Mutex (List String)) (failures : List String) :
    LeanIn.Task.Async Unit := do
  LeanIn.Task.Async.ofIO do
    if !failures.isEmpty then
      ref.atomically do
        let current ← get
        set (current ++ failures)

def makeStandaloneConfig (port : Nat) (caFile : String) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := "https", host := "localhost", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError s!"https://localhost:{port} has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := .http2
          tls := { verification := { caFile := some caFile } }
          retry := { maxAttempts := 1 }
          maxBodyBytes := 65536 }
        recvChunkSize := 65536
        maxConnections := 1
        pendingLimit := 64
        drainDeadlineMs := 5000 }

def urlFor (scheme host : String) (port : Nat) (path : String) : Url :=
  { scheme := scheme, host := host, port := some port, path := path }

def requestFor (port : Nat) (path : String) : Request :=
  { method := .get, url := urlFor "https" "localhost" port path }

def peerArgs (certs : CertPaths) (mode : String) : Array String :=
  #[mode, "--cert", certs.serverCert, "--key", certs.serverKey]

/-! ## Row 1 - bidi early response -/

def peerIdMatches (handleId? : Option Nat) (peerId : Nat) : Bool :=
  match handleId? with
  | some id => id == peerId
  | none => false

def runBidiEarlyResponse (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "https-h2-streaming-bidi-early-response"
  let failures ← withPeer label exe (peerArgs certs "bidi-early-response") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig peer.port certs.ca
    let failRef ← Std.Mutex.new ([] : List String)
    let gatesA ← newGates bidiAPieces.size
    let gatesB ← newGates bidiBPieces.size
    let sourceA := gatedPiecesSource bidiAPieces gatesA
    let sourceB := gatedPiecesSource bidiBPieces gatesB
    let reqA : Request :=
      { method := .post, url := urlFor "https" "localhost" peer.port "/bidi-a",
        bodySource := some sourceA }
    let reqB : Request :=
      { method := .post, url := urlFor "https" "localhost" peer.port "/bidi-b",
        bodySource := some sourceB }
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone reqA .streaming
            (options := { retainBody := false })
          let bOut ← Standalone.openStream standalone reqB .streaming
            (options := { retainBody := false })
          match aOut, bOut with
          | .ok a, .ok b => do
              let headA ← StreamHandle.next? a
              let dataA ← StreamHandle.next? a
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} /bidi-a head" headA 200 bidiAHeaders
                  ++ expectDataEvent s!"{label} /bidi-a early data" dataA "early-a".toUTF8)
              for gate in gatesA do
                LeanIn.Task.Async.ofIO gate.release
              for gate in gatesB do
                LeanIn.Task.Async.ofIO gate.release
              let trailersA ← StreamHandle.next? a
              let endA ← StreamHandle.next? a
              let noneA ← StreamHandle.next? a
              let awaitA ← StreamHandle.await a
              let _ ← noteFailures failRef
                (expectTrailersEvent s!"{label} /bidi-a trailers" trailersA bidiATrailers
                  ++ expectEndEvent s!"{label} /bidi-a end" endA
                  ++ expectNextNone s!"{label} /bidi-a after end" noneA
                  ++ expectAwaitEmptyBody s!"{label} /bidi-a await" 200 bidiAHeaders
                       bidiATrailers awaitA)
              let headB ← StreamHandle.next? b
              let dataB ← StreamHandle.next? b
              let trailersB ← StreamHandle.next? b
              let endB ← StreamHandle.next? b
              let noneB ← StreamHandle.next? b
              let awaitB ← StreamHandle.await b
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} /bidi-b head" headB 200 bidiBHeaders
                  ++ expectDataEvent s!"{label} /bidi-b data" dataB "bidi-b-response".toUTF8
                  ++ expectTrailersEvent s!"{label} /bidi-b trailers" trailersB bidiBTrailers
                  ++ expectEndEvent s!"{label} /bidi-b end" endB
                  ++ expectNextNone s!"{label} /bidi-b after end" noneB
                  ++ expectAwaitEmptyBody s!"{label} /bidi-b await" 200 bidiBHeaders
                       bidiBTrailers awaitB)
              let idA? ← StreamHandle.streamId? a
              let idB? ← StreamHandle.streamId? b
              let _ ← noteFailures failRef
                (match streamIdNat? idA?, streamIdNat? idB? with
                 | some an, some bn =>
                     if an != bn then []
                     else [s!"{label}: stream ids {an}/{bn} are not distinct"]
                 | _, _ => [s!"{label}: streamId? did not report both handles"])
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let peerIdA := requestStreamForPath? requests "/bidi-a"
              let peerIdB := requestStreamForPath? requests "/bidi-b"
              let bodyOkLines := peerValues "REQUEST_BODY_OK " lines
              let idFailures :=
                (match peerIdA, peerIdB with
                 | some aId, some bId =>
                     (if peerIdMatches (streamIdNat? idA?) aId then [] else
                        [s!"{label}: handle A stream id differs from peer id {aId}"])
                     ++ (if peerIdMatches (streamIdNat? idB?) bId then [] else
                        [s!"{label}: handle B stream id differs from peer id {bId}"])
                 | _, _ => [s!"{label}: peer did not report both request streams"])
              let earlyFailures :=
                match peerIdA, peerIdB with
                | some aId, some bId =>
                    let earlyLine := s!"EARLY_RESPONSE_SENT {aId} 0"
                    let bodyOkLine := s!"0 {aId} /bidi-a 80000"
                    let bodyOkB := s!"0 {bId} /bidi-b 14"
                    (if peerHasExact earlyLine lines then []
                     else [s!"{label}: peer did not report {reprStr earlyLine}"])
                    ++ (if bodyOkLines.contains bodyOkLine then []
                        else [s!"{label}: expected request body validation {reprStr bodyOkLine}, got {reprStr bodyOkLines}"])
                    ++ (if bodyOkLines.contains bodyOkB then []
                        else [s!"{label}: expected request body validation {reprStr bodyOkB}, got {reprStr bodyOkLines}"])
                    ++ expectOrderedLines label [earlyLine, s!"REQUEST_BODY_OK {bodyOkLine}"] lines
                | _, _ => []
              let _ ← noteFailures failRef
                (commonPeerFailures label lines ["/bidi-a", "/bidi-b"]
                  ++ idFailures ++ earlyFailures
                  ++ (if (peerValues "RST_CLIENT " lines).isEmpty then []
                      else [s!"{label}: peer observed client RST_STREAM {reprStr (peerValues "RST_CLIENT " lines)}"])
                  ++ (if peerHasExact "CLOSE 0" lines then []
                      else [s!"{label}: peer did not observe CLOSE 0"]))
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match aOut with | .error f => [s!"{label}: openStream /bidi-a failed: {describeStreamFailure f}"] | _ => [])
                 ++ (match bOut with | .error f => [s!"{label}: openStream /bidi-b failed: {describeStreamFailure f}"] | _ => []))
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close after open failure" closeOut)
              let _ ← LeanIn.Task.Async.ofIO peer.finish
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 2 - non-retaining credit and reuse -/

def runNonRetainingCredit (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "https-h2-streaming-nonretaining-credit"
  let failures ← withPeer label exe (peerArgs certs "nonretaining-credit") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let config ← makeStandaloneConfig peer.port certs.ca
    let failRef ← Std.Mutex.new ([] : List String)
    let gatesA ← newGates creditAPieces.size
    let sourceA := gatedPiecesSource creditAPieces gatesA
    let reqA : Request :=
      { method := .post, url := urlFor "https" "localhost" peer.port "/credit-a",
        bodySource := some sourceA }
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone reqA .streaming
            (options := { retainBody := false })
          let bOut ← Standalone.openStream standalone
            (requestFor peer.port "/credit-sibling") .streaming
            (options := { retainBody := false })
          match aOut, bOut with
          | .ok a, .ok b => do
              let idAOut ← StreamHandle.streamId? a
              let idA : Nat := (streamIdNat? idAOut).getD 0
              let _ ← noteFailures failRef
                (if idA > 0 then [] else [s!"{label}: A streamId? returned no stream id"])
              for gate in gatesA do
                LeanIn.Task.Async.ofIO gate.release
              let headA ← StreamHandle.next? a
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} /credit-a head" headA 200 creditAHeaders)
              if idA > 0 then do
                let beforeLine ← runUnpinnedIO push
                  (peer.waitForLinePrefix s!"STREAM_UPDATE_BEFORE_POP {idA} ")
                match beforeLine with
                | some line =>
                    if line == s!"STREAM_UPDATE_BEFORE_POP {idA} 0" then pure ()
                    else
                      let _ ← noteFailures failRef
                        [s!"{label}: expected STREAM_UPDATE_BEFORE_POP {idA} 0, got {reprStr line}"]
                      pure ()
                | none =>
                    noteFailures failRef
                      [s!"{label}: peer did not report STREAM_UPDATE_BEFORE_POP"]
              let headB ← StreamHandle.next? b
              let dataB ← StreamHandle.next? b
              let endB ← StreamHandle.next? b
              let noneB ← StreamHandle.next? b
              let awaitB ← StreamHandle.await b
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} /credit-sibling head" headB 200 creditSiblingHeaders
                  ++ expectDataEvent s!"{label} /credit-sibling data" dataB "sibling".toUTF8
                  ++ expectEndEvent s!"{label} /credit-sibling end" endB
                  ++ expectNextNone s!"{label} /credit-sibling after end" noneB
                  ++ expectAwaitEmptyBody s!"{label} /credit-sibling await" 200
                       creditSiblingHeaders [] awaitB)
              let dataA ← StreamHandle.next? a
              let _ ← noteFailures failRef
                (expectDataEvent s!"{label} /credit-a data" dataA creditResponseBody)
              if idA > 0 then do
                let okLine ← runUnpinnedIO push
                  (peer.waitForLinePrefix s!"STREAM_UPDATE_OK {idA} ")
                match okLine with
                | some line =>
                    if line == s!"STREAM_UPDATE_OK {idA} 4096" then pure ()
                    else
                      let _ ← noteFailures failRef
                        [s!"{label}: expected STREAM_UPDATE_OK {idA} 4096, got {reprStr line}"]
                      pure ()
                | none =>
                    noteFailures failRef [s!"{label}: peer did not report STREAM_UPDATE_OK"]
              let trailersA ← StreamHandle.next? a
              let endA ← StreamHandle.next? a
              let noneA ← StreamHandle.next? a
              let awaitA ← StreamHandle.await a
              let _ ← noteFailures failRef
                (expectTrailersEvent s!"{label} /credit-a trailers" trailersA creditATrailers
                  ++ expectEndEvent s!"{label} /credit-a end" endA
                  ++ expectNextNone s!"{label} /credit-a after end" noneA
                  ++ expectAwaitEmptyBody s!"{label} /credit-a await" 200 creditAHeaders
                       creditATrailers awaitA)
              let reuseOut ← Standalone.run standalone
                (requestFor peer.port "/credit-reuse")
              let _ ← noteFailures failRef
                (expectRunOk s!"{label} /credit-reuse" 200 2 "credit-reuse".toUTF8 reuseOut)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let peerIdA? := requestStreamForPath? requests "/credit-a"
              let bodyOkLines := peerValues "REQUEST_BODY_OK " lines
              let idFailures :=
                match peerIdA? with
                | some peerId =>
                    (if idA > 0 && idA == peerId then [] else
                       [s!"{label}: handle stream id {idA} differs from peer /credit-a id {peerId}"])
                    ++ (if bodyOkLines.contains s!"0 {peerId} /credit-a 16" then []
                        else [s!"{label}: expected /credit-a request body validation, got {reprStr bodyOkLines}"])
                | none => [s!"{label}: peer did not report /credit-a request"]
              let streamUpdateIncrements :=
                match peerIdA? with
                | some peerId => peerValues s!"WINDOW_UPDATE client {peerId} " lines
                | none => []
              let orderingFailures :=
                match peerIdA? with
                | some peerId =>
                    let connLine := "WINDOW_UPDATE client 0 4096"
                    let beforeLine := s!"STREAM_UPDATE_BEFORE_POP {peerId} 0"
                    let streamLine := s!"WINDOW_UPDATE client {peerId} 4096"
                    let okLine := s!"STREAM_UPDATE_OK {peerId} 4096"
                    (if peerHasExact connLine lines then []
                     else [s!"{label}: peer did not report {reprStr connLine}"])
                    ++ (if peerHasExact beforeLine lines then []
                        else [s!"{label}: peer did not report {reprStr beforeLine}"])
                    ++ (if peerHasExact streamLine lines then []
                        else [s!"{label}: peer did not report {reprStr streamLine}"])
                    ++ (if peerHasExact okLine lines then []
                        else [s!"{label}: peer did not report {reprStr okLine}"])
                    ++ expectOrderedLines label [connLine, beforeLine, streamLine, okLine] lines
                | none => []
              let _ ← noteFailures failRef
                (commonPeerFailures label lines
                   ["/credit-a", "/credit-sibling", "/credit-reuse"]
                  ++ idFailures
                  ++ expectValues label "/credit-a stream WINDOW_UPDATE increments"
                       ["4096"] streamUpdateIncrements
                  ++ orderingFailures
                  ++ (if (peerValues "RST_CLIENT " lines).isEmpty then []
                      else [s!"{label}: peer observed client RST_STREAM {reprStr (peerValues "RST_CLIENT " lines)}"])
                  ++ (if peerHasExact "CLOSE 0" lines then []
                      else [s!"{label}: peer did not observe CLOSE 0"]))
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match aOut with | .error f => [s!"{label}: openStream /credit-a failed: {describeStreamFailure f}"] | _ => [])
                 ++ (match bOut with | .error f => [s!"{label}: openStream /credit-sibling failed: {describeStreamFailure f}"] | _ => []))
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close after open failure" closeOut)
              let _ ← LeanIn.Task.Async.ofIO peer.finish
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 3 - headers-only response -/

def runHeadersOnly (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "https-h2-streaming-headers-only"
  let failures ← withPeer label exe (peerArgs certs "headers-only") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig peer.port certs.ca
    let failRef ← Std.Mutex.new ([] : List String)
    let gates ← newGates headersOnlyPieces.size
    let source := gatedPiecesSource headersOnlyPieces gates
    let request : Request :=
      { method := .post, url := urlFor "https" "localhost" peer.port "/headers-only",
        bodySource := some source }
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          match ← Standalone.openStream standalone request .streaming
              (options := { retainBody := false }) with
          | .error failure =>
              noteFailures failRef
                [s!"{label}: openStream failed: {describeStreamFailure failure}"]
          | .ok handle => do
              for gate in gates do
                LeanIn.Task.Async.ofIO gate.release
              let headOut ← StreamHandle.next? handle
              let endOut ← StreamHandle.next? handle
              let noneOut ← StreamHandle.next? handle
              let awaitOne ← StreamHandle.await handle
              let awaitTwo ← StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} head" headOut 200 headersOnlyHeaders
                  ++ expectEndEvent s!"{label} end" endOut
                  ++ expectNextNone s!"{label} after end" noneOut
                  ++ expectAwaitCached s!"{label} await" 200 headersOnlyHeaders []
                       awaitOne awaitTwo)
              let id? ← StreamHandle.streamId? handle
              let _ ← noteFailures failRef
                (if (streamIdNat? id?).isSome then []
                 else [s!"{label}: streamId? returned no stream id"])
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let requests := peerRequests lines
          let idFailures :=
            match requestStreamForPath? requests "/headers-only" with
            | some peerId =>
                (if peerValues "REQUEST_BODY_OK " lines == [s!"0 {peerId} /headers-only 20"] then []
                 else [s!"{label}: expected /headers-only request body validation, got {reprStr (peerValues "REQUEST_BODY_OK " lines)}"])
                ++ (if peerHasExact s!"RESPONSE_HEAD {peerId} 200 1" lines then []
                    else [s!"{label}: peer did not report RESPONSE_HEAD {peerId} 200 1"])
            | none => [s!"{label}: peer did not report /headers-only request"]
          let _ ← noteFailures failRef
            (commonPeerFailures label lines ["/headers-only"]
              ++ idFailures
              ++ (if (peerValues "RESPONSE_DATA " lines).isEmpty then []
                  else [s!"{label}: peer sent response DATA for a headers-only response: {reprStr (peerValues "RESPONSE_DATA " lines)}"])
              ++ (if (peerValues "RST_CLIENT " lines).isEmpty then []
                  else [s!"{label}: peer observed client RST_STREAM {reprStr (peerValues "RST_CLIENT " lines)}"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe CLOSE 0"]))
          pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 4 - cancel and deadline phases -/

def runCancelDeadlinePhase (exe : String) (certs : CertPaths)
    (phase mode pathA pathB firstPiece latePiece : String) (useDeadline : Bool)
    (pred : PolicyFailure → Bool) (detail : String) : IO (List String) := do
  let label := s!"https-h2-streaming-cancel-deadline {phase}"
  withPeer label exe (peerArgs certs mode) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let config ← makeStandaloneConfig peer.port certs.ca
    let failRef ← Std.Mutex.new ([] : List String)
    let latch ← ParkLatch.new push
    let source := parkingSource firstPiece.toUTF8 latePiece.toUTF8 latch
    let requestA : Request :=
      { method := .post, url := urlFor "https" "localhost" peer.port pathA,
        bodySource := some source }
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone requestA .streaming
            (options := { retainBody := false })
          let bOut ← Standalone.openStream standalone
            (requestFor peer.port pathB) .streaming
            (options := { retainBody := false })
          match aOut, bOut with
          | .ok a, .ok b => do
              let idAOut ← StreamHandle.streamId? a
              let idA : Nat := (streamIdNat? idAOut).getD 0
              let _ ← noteFailures failRef
                (if idA > 0 then [] else [s!"{label}: A streamId? returned no stream id"])
              if idA > 0 then do
                let firstLine? ← runUnpinnedIO push
                  (peer.waitForLinePrefix s!"FIRST_PIECE {idA} ")
                match firstLine? with
                | some line =>
                    let expectedLine := s!"FIRST_PIECE {idA} {firstPiece.toUTF8.size}"
                    if line == expectedLine then pure ()
                    else
                      let _ ← noteFailures failRef
                        [s!"{label}: expected {reprStr expectedLine}, got {reprStr line}"]
                      pure ()
                | none =>
                    noteFailures failRef [s!"{label}: peer did not report FIRST_PIECE"]
                let _ ← awaitJoinCell latch.entered
                let returnedBefore ← LeanIn.Task.Async.ofIO latch.hasReturned
                let _ ← noteFailures failRef
                  (if returnedBefore then
                     [s!"{label}: parked BodyReader.next returned before the caller released its latch"]
                   else [])
                let signalOut ←
                  if useDeadline then StreamHandle.deadline a else StreamHandle.cancel a
                let _ ← noteFailures failRef
                  (expectStreamOkUnit s!"{label} first signal on A" signalOut)
                let aNext ← StreamHandle.next? a
                let aNext2 ← StreamHandle.next? a
                let aAwait ← StreamHandle.await a
                let aAwait2 ← StreamHandle.await a
                let _ ← noteFailures failRef
                  (expectStreamFailure s!"{label} A next?" pred detail aNext
                    ++ expectStreamFailure s!"{label} A sticky next?" pred detail aNext2
                    ++ expectStreamFailure s!"{label} A await" pred detail aAwait
                    ++ expectStreamFailure s!"{label} A sticky await" pred detail aAwait2)
                let returnedMid ← LeanIn.Task.Async.ofIO latch.hasReturned
                let _ ← noteFailures failRef
                  (if returnedMid then
                     [s!"{label}: adapter force-woke parked BodyReader.next on cancel/deadline"]
                   else [])
                LeanIn.Task.Async.ofIO latch.release
                let _ ← awaitJoinCell latch.returned
                let returnedAfter ← LeanIn.Task.Async.ofIO latch.hasReturned
                let _ ← noteFailures failRef
                  (if returnedAfter then []
                   else [s!"{label}: the caller-released BodyReader.next did not return"])
              let headB ← StreamHandle.next? b
              let dataB ← StreamHandle.next? b
              let endB ← StreamHandle.next? b
              let noneB ← StreamHandle.next? b
              let awaitB ← StreamHandle.await b
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} sibling head" headB 200 siblingHeaders
                  ++ expectDataEvent s!"{label} sibling data" dataB "sibling".toUTF8
                  ++ expectEndEvent s!"{label} sibling end" endB
                  ++ expectNextNone s!"{label} sibling after end" noneB
                  ++ expectAwaitEmptyBody s!"{label} sibling await" 200 siblingHeaders []
                       awaitB)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let peerIdA := requestStreamForPath? requests pathA
              let rstFailures :=
                match peerIdA with
                | some peerId =>
                    let expectedRst := s!"{peerId} 8"
                    (if idA > 0 && idA == peerId then []
                     else [s!"{label}: handle stream id {idA} differs from peer {pathA} id {peerId}"])
                    ++ expectValues label "client RST_STREAM lines" [expectedRst]
                         (peerValues "RST_CLIENT " lines)
                    ++ (if peerHasExact s!"FIRST_PIECE {peerId} {firstPiece.toUTF8.size}" lines then []
                        else [s!"{label}: peer did not report the first piece for stream {peerId}"])
                    ++ (if peerHasExact s!"CLIENT_DATA_AFTER_RST {peerId} 0" lines then []
                        else [s!"{label}: expected CLIENT_DATA_AFTER_RST {peerId} 0, got {reprStr (peerValues "CLIENT_DATA_AFTER_RST " lines)}"])
                | none => [s!"{label}: peer did not report {pathA}"]
              let _ ← noteFailures failRef
                (commonPeerFailures label lines [pathA, pathB]
                  ++ rstFailures
                  ++ (if peerHasExact "CLOSE 0" lines then []
                      else [s!"{label}: peer did not observe CLOSE 0"]))
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match aOut with | .error f => [s!"{label}: openStream {pathA} failed: {describeStreamFailure f}"] | _ => [])
                 ++ (match bOut with | .error f => [s!"{label}: openStream {pathB} failed: {describeStreamFailure f}"] | _ => []))
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close after open failure" closeOut)
              let _ ← LeanIn.Task.Async.ofIO peer.finish
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runCancelDeadline (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "https-h2-streaming-cancel-deadline"
  let fCancel ← runCancelDeadlinePhase exe certs "cancel" "cancel-gated-body"
    "/cancel-source" "/cancel-sibling" "first-cancel-piece" "late-cancel-piece" false
    isCancelledStream ".stream (.cancelled)"
  let fDeadline ← runCancelDeadlinePhase exe certs "deadline" "deadline-gated-body"
    "/deadline-source" "/deadline-sibling" "first-deadline-piece" "late-deadline-piece" true
    isDeadlineStream ".stream (.deadline)"
  finishRow label (fCancel ++ fDeadline)

/-! ## Row 5 - interleaved burst and optional KeyUpdate probe -/

def runInterleavedBurst (exe : String) (certs : CertPaths) (modeName labelName : String)
    (keyUpdate : Bool) : IO Bool := do
  let label := labelName
  let failures ← withPeer label exe (peerArgs certs modeName) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig peer.port certs.ca
    let failRef ← Std.Mutex.new ([] : List String)
    let gatesA ← newGates burstARequestPieces.size
    let sourceA := gatedPiecesSource burstARequestPieces gatesA
    let requestA : Request :=
      { method := .post, url := urlFor "https" "localhost" peer.port "/burst-a",
        bodySource := some sourceA }
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone requestA .streaming
            (options := { retainBody := false })
          let bOut ← Standalone.openStream standalone
            (requestFor peer.port "/burst-b") .streaming
            (options := { retainBody := false })
          match aOut, bOut with
          | .ok a, .ok b => do
              for gate in gatesA do
                LeanIn.Task.Async.ofIO gate.release
              let headA ← StreamHandle.next? a
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} /burst-a head" headA 200 burstAHeaders)
              let mut dataFailures : List String := []
              for index in [:8] do
                let out ← StreamHandle.next? a
                match burstAResponseBursts[index]? with
                | some expected =>
                    dataFailures := dataFailures
                      ++ expectDataEvent s!"{label} /burst-a data {index}" out expected
                | none => pure ()
              let _ ← noteFailures failRef dataFailures
              let trailersA ← StreamHandle.next? a
              let endA ← StreamHandle.next? a
              let noneA ← StreamHandle.next? a
              let awaitA ← StreamHandle.await a
              let _ ← noteFailures failRef
                (expectTrailersEvent s!"{label} /burst-a trailers" trailersA burstATrailers
                  ++ expectEndEvent s!"{label} /burst-a end" endA
                  ++ expectNextNone s!"{label} /burst-a after end" noneA
                  ++ expectAwaitEmptyBody s!"{label} /burst-a await" 200 burstAHeaders
                       burstATrailers awaitA)
              let headB ← StreamHandle.next? b
              let _ ← noteFailures failRef
                (expectHeadEvent s!"{label} /burst-b head" headB 200 burstBHeaders)
              let mut dataFailuresB : List String := []
              for index in [:8] do
                let out ← StreamHandle.next? b
                match burstBResponseBursts[index]? with
                | some expected =>
                    dataFailuresB := dataFailuresB
                      ++ expectDataEvent s!"{label} /burst-b data {index}" out expected
                | none => pure ()
              let _ ← noteFailures failRef dataFailuresB
              let trailersB ← StreamHandle.next? b
              let endB ← StreamHandle.next? b
              let noneB ← StreamHandle.next? b
              let awaitB ← StreamHandle.await b
              let _ ← noteFailures failRef
                (expectTrailersEvent s!"{label} /burst-b trailers" trailersB burstBTrailers
                  ++ expectEndEvent s!"{label} /burst-b end" endB
                  ++ expectNextNone s!"{label} /burst-b after end" noneB
                  ++ expectAwaitEmptyBody s!"{label} /burst-b await" 200 burstBHeaders
                       burstBTrailers awaitB)
              let idA? ← StreamHandle.streamId? a
              let idB? ← StreamHandle.streamId? b
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let peerIdA := requestStreamForPath? requests "/burst-a"
              let peerIdB := requestStreamForPath? requests "/burst-b"
              let bodyOkLines := peerValues "REQUEST_BODY_OK " lines
              let specificFailures :=
                match peerIdA, peerIdB with
                | some aId, some bId =>
                    (if streamIdNat? idA? == some aId && streamIdNat? idB? == some bId then []
                     else [s!"{label}: handle stream ids {reprStr (streamIdNat? idA?, streamIdNat? idB?)} differ from peer ids ({aId}, {bId})"])
                    ++ (if bodyOkLines.contains s!"0 {aId} /burst-a 16384" then []
                        else [s!"{label}: expected /burst-a body validation, got {reprStr bodyOkLines}"])
                    ++ expectValues s!"{label} /burst-a response DATA" "lines"
                         (List.replicate 8 "1024 0")
                         (peerValues s!"RESPONSE_DATA {aId} " lines)
                    ++ expectValues s!"{label} /burst-b response DATA" "lines"
                         (List.replicate 8 "512 0")
                         (peerValues s!"RESPONSE_DATA {bId} " lines)
                    ++ (if peerHasExact s!"RESPONSE_TRAILERS {aId} 2" lines then []
                        else [s!"{label}: peer did not report /burst-a trailers"])
                    ++ (if peerHasExact s!"RESPONSE_TRAILERS {bId} 2" lines then []
                        else [s!"{label}: peer did not report /burst-b trailers"])
                    ++ (if keyUpdate then
                          (if (peerValues "KEYUPDATE_SENT " lines).length == 1 then []
                           else [s!"{label}: expected one KEYUPDATE_SENT observation, got {reprStr (peerValues "KEYUPDATE_SENT " lines)}"])
                        else
                          (if (peerValues "KEYUPDATE_SENT " lines).isEmpty then []
                           else [s!"{label}: unexpected KEYUPDATE_SENT observation"]))
                | _, _ => [s!"{label}: peer did not report both /burst-a and /burst-b requests"]
              let _ ← noteFailures failRef
                (commonPeerFailures label lines ["/burst-a", "/burst-b"]
                  ++ specificFailures
                  ++ (if (peerValues "RST_CLIENT " lines).isEmpty then []
                      else [s!"{label}: peer observed client RST_STREAM {reprStr (peerValues "RST_CLIENT " lines)}"])
                  ++ (if peerHasExact "CLOSE 0" lines then []
                      else [s!"{label}: peer did not observe CLOSE 0"]))
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match aOut with | .error f => [s!"{label}: openStream /burst-a failed: {describeStreamFailure f}"] | _ => [])
                 ++ (match bOut with | .error f => [s!"{label}: openStream /burst-b failed: {describeStreamFailure f}"] | _ => []))
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close after open failure" closeOut)
              let _ ← LeanIn.Task.Async.ofIO peer.finish
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Entrypoint -/

def absolutePath (path : String) : Bool :=
  path.startsWith "/"

def run (args : List String) : IO UInt32 := do
  let _ := args
  let setupFailure (detail : String) : IO UInt32 := do
    IO.println s!"FAIL setup: {detail}"
    pure 1
  let peerEnv? ← IO.getEnv "TRANSPORT_LEANIN_HTTPS_H2_PEER"
  match peerEnv? with
  | none =>
      setupFailure
        "TRANSPORT_LEANIN_HTTPS_H2_PEER must name the compiled loopback peer executable"
  | some exe =>
      if !absolutePath exe then
        setupFailure s!"TRANSPORT_LEANIN_HTTPS_H2_PEER must be an absolute path, got {reprStr exe}"
      else if !(← System.FilePath.pathExists exe) then
        setupFailure s!"the loopback peer executable is missing at {exe}"
      else do
        let certsEnv? ← IO.getEnv "TRANSPORT_LEANIN_HTTPS_H2_CERTS"
        match certsEnv? with
        | none =>
            setupFailure
              "TRANSPORT_LEANIN_HTTPS_H2_CERTS must name a writable certificate directory outside the repository"
        | some certsDir =>
            if !absolutePath certsDir then
              setupFailure s!"TRANSPORT_LEANIN_HTTPS_H2_CERTS must be an absolute path, got {reprStr certsDir}"
            else if !(← System.FilePath.pathExists certsDir) then
              setupFailure s!"the certificate directory is missing at {certsDir}"
            else do
              let certs? ←
                try pure (some (← generateCertificates certsDir))
                catch error => do
                  IO.println s!"FAIL setup: certificate generation failed: {error}"
                  pure none
              match certs? with
              | none => pure 1
              | some certs => do
                  let rows : List (String × IO Bool) := [
                    ("https-h2-streaming-bidi-early-response", runBidiEarlyResponse exe certs),
                    ("https-h2-streaming-nonretaining-credit", runNonRetainingCredit exe certs),
                    ("https-h2-streaming-headers-only", runHeadersOnly exe certs),
                    ("https-h2-streaming-cancel-deadline", runCancelDeadline exe certs),
                    ("https-h2-streaming-interleaved-burst",
                      runInterleavedBurst exe certs "interleaved-burst"
                        "https-h2-streaming-interleaved-burst" false),
                    ("https-h2-streaming-interleaved-burst-keyupdate",
                      runInterleavedBurst exe certs "interleaved-burst-keyupdate"
                        "https-h2-streaming-interleaved-burst-keyupdate" true)
                  ]
                  let mut ok := true
                  for (_id, action) in rows do
                    let passed ← action
                    if !passed then
                      ok := false
                  IO.println (if ok then
                    "PASS transport-leanin-https-h2-streaming-contract: all cases passed"
                  else
                    "FAIL transport-leanin-https-h2-streaming-contract: one or more cases failed")
                  pure (if ok then 0 else 1)

end HttpsH2StreamingContract

def main (args : List String) : IO UInt32 :=
  HttpsH2StreamingContract.run args

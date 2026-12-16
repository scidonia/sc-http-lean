/-
  Behavior contract for credit-bounded outbound request bodies over one pinned HTTP/2
  connection.

  Actor: one Lean caller of `TransportLeanin.H2.Outbound` per row, the owner thread inside
  `Runtime.withCarrierLoop`; each row that carries a streamed body supplies its own counting
  `Http.BodySource` whose open and pull counts the caller observes.

  Boundary: the dispatcher route end to end against the tracked loopback HTTP/2 peer
  `fixtures/h2/h2-peer.c` in mode `zero-window-upload` over `127.0.0.1`:
  `Outbound.connect` → `Outbound.Session.openStream` → `Outbound.StreamHandle.await` →
  `Outbound.Session.close`. The peer observes the wire; the scenario observes only the public
  API's returns and its own source's open and pull counts.

  Scenarios:

  * `h2-outbound-credit-streaming-zero-window`: stream A carries a `bodySource` that yields the
    deterministic 70,000-octet indexed body (octet `i` is `i % 251`) as nine pieces — eight of
    8,192 octets and one of 4,464 — with declared length 70,000, and stream B is a bodyless GET
    opened before either is awaited. The peer advertises a zero initial stream window and a
    16,384-octet frame limit, holds DATA until its PING acknowledgement and B's HEADERS arrive,
    grants 20,000-octet stream-credit steps, and validates every DATA frame's stream, octets,
    credit, frame limit and END_STREAM position. The peer exits 0, both handles yield status 200
    and body `ok`, the counting source records exactly 10 `next` observations (nine pieces and
    the end), and `Session.close` returns `none`.
  * `h2-outbound-credit-buffered-zero-window-sibling`: the same exchange with A's 70,000-octet
    indexed body carried as buffered `Request.body`; the same peer, response, close and peer-exit
    assertions hold while the buffered body waits in the core until credit is granted.
  * `h2-outbound-credit-body-failed-typed`: stream A's `bodySource` yields two 8,192-octet
    indexed pieces and then reports `.error "the staged source failure"`, with the bodyless B
    the peer barrier requires. A's handle yields
    `.error (.refused "the request body source failed: the staged source failure")`, the counting
    source records exactly 3 `next` observations and none after the handle outcome, and
    `Session.close` returns `none`; the peer is killed and reaped without an exit assertion.
  * `h2-outbound-credit-post-close-refusal-no-pull`: after connect and `Session.close`, opening a
    bodySource request returns a typed `.error` (the constructor is not asserted) and the
    counting source records zero `openReader` calls and zero `next` observations; the peer is
    killed and reaped without an exit assertion.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit; the peer needs `-pthread` and `-lssl -lcrypto`):

    nix develop "path:$PWD" -c timeout --kill-after=1s 40s bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-outbound-credit-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-outbound-credit.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
      TRANSPORT_LEANIN_PEER="$artifacts/h2-peer" lake exe transport-leanin-h2-outbound-credit-contract'
-/
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.H2.Outbound

open Http
open TransportLeanin

namespace TransportLeaninH2OutboundCreditContract

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- Report one boolean assertion with a caller-supplied failure detail. -/
def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance, so
byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-- Compare the bytes by content, so a body assertion binds the exact octets rather than a
rendering or a length. -/
def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  /-- Wait for the peer to exit on its own and return its exit status. -/
  waitExit : IO UInt32
  /-- Release the peer: kill it if still running and reap the process; idempotent. -/
  stop : IO Unit

/-- Read one line from a pipe one byte at a time. The runtime's `read` may fill its requested count
before returning, so a one-byte request is what makes an unflushed-looking pipe safe. -/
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

/-- Start the tracked peer in `mode` and read the `PORT <n>` line it prints after binding an
ephemeral port on `127.0.0.1`. Any other readiness line, or a port outside 1..65535, is a named
setup failure. The peer is reaped on failure. -/
def startPeer (executable mode : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let waited ← IO.mkRef (false : Bool)
  let exitCode ← IO.mkRef (0 : UInt32)
  let waitOnce : IO UInt32 := do
    if ← waited.get then
      pure (← exitCode.get)
    else do
      let code ← child.wait
      exitCode.set code
      waited.set true
      pure code
  let reap : IO Unit := do
    if ← waited.get then
      pure ()
    else do
      try child.kill catch _ => pure ()
      try
        let code ← child.wait
        exitCode.set code
        waited.set true
      catch _ => pure ()
  try
    let line ← readLineFrom child.stdout 128
    let text := line.trimAscii.toString
    let port? : Option Nat :=
      if text.startsWith "PORT " then
        (text.drop 5).toString.toNat?
      else
        none
    match port? with
    | some port =>
        if port == 0 || port > 65535 then
          reap
          throw (IO.userError
            s!"the loopback h2 peer reported port {port}, not a nonzero port in 1..65535")
        else do
          let stopped ← Std.Mutex.new false
          let stop : IO Unit := do
            let first ← stopped.atomically do
              let already ← get
              if already then
                return false
              else do
                set true
                return true
            if first then reap
          pure { port := port, waitExit := waitOnce, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback h2 peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback h2 peer in mode {mode} failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        reportFailure label s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-! ## Deterministic bodies and the counting source -/

/-- The deterministic indexed body: octet `i` is `i % 251`. -/
def indexedBody (size : Nat) : ByteArray :=
  ByteArray.mk ((Array.range size).map fun index => UInt8.ofNat (index % 251))

/-- A slice of the deterministic indexed body starting at `start`, so every piece continues the
same octet sequence the peer validates. -/
def indexedPiece (start size : Nat) : ByteArray :=
  ByteArray.mk ((Array.range size).map fun offset => UInt8.ofNat ((start + offset) % 251))

/-- The streamed upload's nine pieces: eight of 8,192 octets and one of 4,464. -/
def streamedUploadPieces : Array ByteArray := Id.run do
  let mut pieces : Array ByteArray := #[]
  let mut offset := 0
  for _ in [0:8] do
    pieces := pieces.push (indexedPiece offset 8192)
    offset := offset + 8192
  pieces := pieces.push (indexedPiece offset 4464)
  pieces

/-- A caller-owned body source that yields `pieces` from successive `next` calls, then reports
`failure?` as `.error` when present or `.end` otherwise. It counts `openReader` calls and every
`next` observation in refs the caller holds, so its consumption is observable outside the
dispatcher. -/
structure CountingBodySource where
  source : Http.BodySource
  openReaderCount : IO.Ref Nat
  nextCount : IO.Ref Nat

def CountingBodySource.new (pieces : Array ByteArray) (failure? : Option String)
    (declaredLength : Option Nat) : IO CountingBodySource := do
  let openReaderCount ← IO.mkRef (0 : Nat)
  let nextCount ← IO.mkRef (0 : Nat)
  let source : Http.BodySource :=
    { length := declaredLength
      openReader := do
        openReaderCount.modify (· + 1)
        let cursor ← IO.mkRef (0 : Nat)
        pure {
          next := do
            nextCount.modify (· + 1)
            let index ← cursor.get
            cursor.set (index + 1)
            match pieces[index]? with
            | some piece => pure (.piece piece)
            | none =>
                match failure? with
                | some detail => pure (.error detail)
                | none => pure .end } }
  pure { source := source, openReaderCount := openReaderCount, nextCount := nextCount }

/-! ## The scenarios -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def streamRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def sourceRequest (port : Nat) (path : String) (source : Http.BodySource) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path }
    bodySource := some source }

def bufferedRequest (port : Nat) (path : String) (body : ByteArray) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path }
    body := body }

def peerAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def freshControls (executor : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  Controls.withoutStop hooks clock

/-- Assert one stream outcome is a parsed response with the expected status, body octets, and
version major 2 on the handle that produced it. -/
def checkResponseOutcome (label : String) (expectedStatus : Nat) (expectedBody : ByteArray)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) : IO Bool :=
  match outcome with
  | .error failure => do
      reportFailure label
        s!"expected a parsed response, got typed failure {reprStr failure}"
      pure false
  | .ok response => do
      let statusOk ← checkEq s!"{label}: the response status is {expectedStatus}"
        expectedStatus response.status.code
      let bodyOk ← checkEqBytes
        s!"{label}: the response body is exactly {describeBytes expectedBody}"
        expectedBody response.body
      let versionOk ← checkEq s!"{label}: the response version major is 2"
        2 response.version.major
      pure (statusOk && bodyOk && versionOk)

def checkCloseNone (label : String) (session : TransportLeanin.H2.Outbound.Session) :
    IO Bool := do
  let note ← TransportLeanin.H2.Outbound.Session.close session
  checkThat s!"{label}: Outbound.Session.close returns none"
    (match note with
     | none => "the condition was false"
     | some error => s!"expected none, got some {reprStr error}")
    note.isNone

/-- Row `h2-outbound-credit-streaming-zero-window`: a streamed 70,000-octet upload and a bodyless
sibling are opened before either is awaited under a zero initial stream window; the peer validates
every DATA frame against its credit rows and exits 0, both handles report 200 `ok`, the source
records exactly 10 `next` observations, and close returns none. -/
def checkStreamingZeroWindowRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "zero-window-upload"
      "h2-outbound-credit-streaming-zero-window" fun peer => do
    let label := "h2-outbound-credit-streaming-zero-window"
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        let source ← CountingBodySource.new streamedUploadPieces none (some 70000)
        match ← TransportLeanin.H2.Outbound.Session.openStream session
            (sourceRequest peer.port "/upload" source.source) with
        | .error failure => do
            reportFailure s!"{label}: opening stream A with a bodySource returns an .ok handle"
              s!"Outbound.Session.openStream returned a typed failure: {reprStr failure}"
            let pulled ← source.nextCount.get
            let _ ← checkEq
              s!"{label}: the body source records exactly 10 next observations" 10 pulled
            let _ ← checkCloseNone label session
            pure false
        | .ok handleA => do
            IO.println s!"PASS {label}: stream A with a bodySource opens as an .ok handle"
            match ← TransportLeanin.H2.Outbound.Session.openStream session
                (streamRequest peer.port "/sibling") with
            | .error failure => do
                reportFailure s!"{label}: opening the bodyless stream B returns an .ok handle"
                  s!"Outbound.Session.openStream returned a typed failure: {reprStr failure}"
                let _ ← checkCloseNone label session
                pure false
            | .ok handleB => do
                IO.println s!"PASS {label}: the bodyless stream B opens while A has no credit"
                let aOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await handleA
                let aOk ← checkResponseOutcome s!"{label}: stream A" 200 "ok".toUTF8 aOutcome
                let bOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await handleB
                let bOk ← checkResponseOutcome s!"{label}: stream B" 200 "ok".toUTF8 bOutcome
                let pulled ← source.nextCount.get
                let pullOk ← checkEq
                  s!"{label}: the body source records exactly 10 next observations (nine pieces and the end)"
                  10 pulled
                let closeOk ← checkCloseNone label session
                let exitOk ← do
                  let code ← peer.waitExit
                  checkEq
                    s!"{label}: the loopback peer exits 0 after validating every DATA frame"
                    0 code
                pure (aOk && bOk && pullOk && closeOk && exitOk)

/-- Row `h2-outbound-credit-buffered-zero-window-sibling`: the same 70,000-octet indexed upload
carried as buffered `Request.body`; the peer validates every DATA frame against its credit rows
and exits 0, both handles report 200 `ok`, and close returns none. -/
def checkBufferedZeroWindowRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "zero-window-upload"
      "h2-outbound-credit-buffered-zero-window-sibling" fun peer => do
    let label := "h2-outbound-credit-buffered-zero-window-sibling"
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        match ← TransportLeanin.H2.Outbound.Session.openStream session
            (bufferedRequest peer.port "/upload" (indexedBody 70000)) with
        | .error failure => do
            reportFailure s!"{label}: opening stream A with the buffered body returns an .ok handle"
              s!"Outbound.Session.openStream returned a typed failure: {reprStr failure}"
            let _ ← checkCloseNone label session
            pure false
        | .ok handleA => do
            IO.println s!"PASS {label}: stream A with the buffered body opens as an .ok handle"
            match ← TransportLeanin.H2.Outbound.Session.openStream session
                (streamRequest peer.port "/sibling") with
            | .error failure => do
                reportFailure s!"{label}: opening the bodyless stream B returns an .ok handle"
                  s!"Outbound.Session.openStream returned a typed failure: {reprStr failure}"
                let _ ← checkCloseNone label session
                pure false
            | .ok handleB => do
                IO.println s!"PASS {label}: the bodyless stream B opens while A has no credit"
                let aOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await handleA
                let aOk ← checkResponseOutcome s!"{label}: stream A" 200 "ok".toUTF8 aOutcome
                let bOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await handleB
                let bOk ← checkResponseOutcome s!"{label}: stream B" 200 "ok".toUTF8 bOutcome
                let closeOk ← checkCloseNone label session
                let exitOk ← do
                  let code ← peer.waitExit
                  checkEq
                    s!"{label}: the loopback peer exits 0 after validating every DATA frame"
                    0 code
                pure (aOk && bOk && closeOk && exitOk)

/-- Row `h2-outbound-credit-body-failed-typed`: stream A's body source fails after two pieces;
A's handle yields `StreamFailure.refused` with the worker's wrapped detail byte-equal, the source
records exactly 3 `next` observations and none after the handle outcome, and close returns none.
The peer is killed and reaped without an exit assertion because the stream ends by reset rather
than a complete upload. -/
def checkBodyFailedTypedRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "zero-window-upload"
      "h2-outbound-credit-body-failed-typed" fun peer => do
    let label := "h2-outbound-credit-body-failed-typed"
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        let pieces : Array ByteArray := #[indexedPiece 0 8192, indexedPiece 8192 8192]
        let source ← CountingBodySource.new pieces (some "the staged source failure") none
        match ← TransportLeanin.H2.Outbound.Session.openStream session
            (sourceRequest peer.port "/failing-upload" source.source) with
        | .error failure => do
            reportFailure s!"{label}: opening stream A with the failing bodySource returns an .ok handle"
              s!"Outbound.Session.openStream returned a typed failure: {reprStr failure}"
            let pulled ← source.nextCount.get
            let _ ← checkEq
              s!"{label}: the body source records exactly 3 next observations (two pieces, then the error)"
              3 pulled
            let _ ← checkCloseNone label session
            pure false
        | .ok handleA => do
            IO.println s!"PASS {label}: stream A with the failing bodySource opens as an .ok handle"
            match ← TransportLeanin.H2.Outbound.Session.openStream session
                (streamRequest peer.port "/sibling") with
            | .error failure => do
                reportFailure s!"{label}: opening the bodyless stream B the peer barrier requires"
                  s!"Outbound.Session.openStream returned a typed failure: {reprStr failure}"
                let _ ← checkCloseNone label session
                pure false
            | .ok _handleB => do
                IO.println s!"PASS {label}: the bodyless stream B opens to satisfy the peer barrier"
                let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await handleA
                let awaitedOk ←
                  match outcome with
                  | .error (.refused detail) => do
                      IO.println s!"PASS {label}: stream A's await yields StreamFailure.refused"
                      checkEq
                        s!"{label}: stream A's refusal detail is byte-equal to the worker's wrapped source failure"
                        "the request body source failed: the staged source failure" detail
                  | .error other => do
                      reportFailure s!"{label}: stream A's await yields StreamFailure.refused"
                        s!"expected StreamFailure.refused \"the request body source failed: the staged source failure\", got {reprStr other}"
                      pure false
                  | .ok response => do
                      reportFailure s!"{label}: stream A's await yields StreamFailure.refused"
                        s!"expected a typed source failure, got a response with status {response.status.code} and body {describeBytes response.body}"
                      pure false
                let pulled ← source.nextCount.get
                let pullOk ← checkEq
                  s!"{label}: the body source records exactly 3 next observations (two pieces, then the error)"
                  3 pulled
                let closeOk ← checkCloseNone label session
                let afterPulls ← source.nextCount.get
                let stopOk ← checkEq
                  s!"{label}: the body source records no next observation after the handle outcome"
                  3 afterPulls
                pure (awaitedOk && pullOk && closeOk && stopOk)

/-- Row `h2-outbound-credit-post-close-refusal-no-pull`: after connect and close, openStream with
a bodySource request returns a typed `.error` and the source records zero open and zero pulls.
The refusal constructor is not asserted: the behavior under test is that the refusal is typed and
pulls nothing. The peer is connected but serves no request, so it is killed and reaped without an
exit assertion. -/
def checkPostCloseRefusalNoPullRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "zero-window-upload"
      "h2-outbound-credit-post-close-refusal-no-pull" fun peer => do
    let label := "h2-outbound-credit-post-close-refusal-no-pull"
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        let _ ← TransportLeanin.H2.Outbound.Session.close session
        let source ← CountingBodySource.new #[indexedPiece 0 1024] none none
        let openOutcome ← TransportLeanin.H2.Outbound.Session.openStream session
            (sourceRequest peer.port "/after-close" source.source)
        let refusedOk ←
          match openOutcome with
          | .error _ => do
              IO.println
                s!"PASS {label}: openStream after close returns a typed StreamFailure"
              pure true
          | .ok _ => do
              reportFailure s!"{label}: openStream after close returns a typed StreamFailure"
                "openStream returned .ok with a stream handle instead of a typed refusal"
              pure false
        let opened ← source.openReaderCount.get
        let openOk ← checkEq
          s!"{label}: the body source records zero openReader calls" 0 opened
        let pulled ← source.nextCount.get
        let pullOk ← checkEq
          s!"{label}: the body source records zero next observations" 0 pulled
        pure (refusedOk && openOk && pullOk)

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback h2-peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback h2-peer executable is missing at {executable}"
        pure 1
      else do
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let streamingOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkStreamingZeroWindowRow lp e executable
        let bufferedOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkBufferedZeroWindowRow lp e executable
        let bodyFailedOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkBodyFailedTypedRow lp e executable
        let postCloseOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkPostCloseRefusalNoPullRow lp e executable
        let ok := streamingOk && bufferedOk && bodyFailedOk && postCloseOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-h2-outbound-credit-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-outbound-credit-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninH2OutboundCreditContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundCreditContract.run args

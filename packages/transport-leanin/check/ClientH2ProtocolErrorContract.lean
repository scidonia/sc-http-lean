/-
  Behavior contract for the typed HTTP/2 protocol cause and replay-safe unprocessed predicate on
  the public `TransportLeanin.Client` surface.

  Actor: a Lean caller using public `TransportLeanin.Client.Error` values and public
  `Standalone` `openStream` plus `StreamHandle` `streamId?`/`await`/`cancel`/`unprocessed?`
  against a check-owned loopback plaintext HTTP/2 peer process (`fixtures/h2/h2-peer.c`, compiled
  into a temporary directory outside the repository, binding only `127.0.0.1` on an ephemeral
  port and printing `PORT <n>`), with harness-clock controls and retry pinned to one attempt.

  Boundary: public `TransportLeanin.Client.Error` constructors, `Error.toString` and
  `Error.unprocessedFor?`, public `StreamHandle.unprocessed?` bound to the handle's allocated
  stream identifier, and the typed `Http.Session.StreamPolicyFailure TransportLeanin.Client.Error`
  outcomes of public `Standalone.openStream`/`StreamHandle.await`/`cancel`/`Standalone.close`
  against the peer's scripted HTTP/2 frames. No private connection, handle, lane, queue, mutex or
  backend state is named or read.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `h2-protocol-error-values`: `Error.streamProtocol` preserves the whole
    `Http.H2.ProtocolError` (structural equality and destructuring for `.reset 7`,
    `.goAway 11 1` and `.flowControl "x"`); its one-line `toString` is
    `HTTP/2 protocol refusal: {reprStr error}`; existing `h2ResponseFrameBudgetExceeded`,
    `goAwayUnprocessed`, `closed`, `connectionLost`, `busy` and `transport` arms are unchanged;
    and `Error.unprocessedFor?` implements the truth table: reset 7 true, other resets false,
    `streamProtocol (.goAway 11 1)` true above and false at/below last-stream 1,
    `goAwayUnprocessed 1` true above and false at/below 1, and non-protocol errors false.
  * `h2-protocol-error-reset-loopback`: against peer mode `two-stream-reset`, two bodyless GETs
    opened before either await report stream ids 1 and 3; the stream-1 await returns the typed
    `.stream (.transport (.streamProtocol (.reset 7)))` failure with the one-line rendered
    detail; the stream-3 sibling completes with status 201, version major 2 and body `sibling`;
    `StreamHandle.unprocessed?` on the reset handle is true for the returned error and false for
    `.streamProtocol (.reset 8)`; the peer exits 0.
  * `h2-protocol-error-goaway-loopback`: against peer mode `two-stream-goaway`, two bodyless
    GETs report stream ids 1 and 3; the stream-3 await returns
    `.stream (.transport (.goAwayUnprocessed 1))`; `StreamHandle.unprocessed?` on the stream-3
    handle is true for `.goAwayUnprocessed 1` and `.streamProtocol (.goAway 11 1)`, while on the
    stream-1 handle it is false for both; the stream-1 handle still reports id 1 before
    deterministic cleanup cancels it and closes the standalone; the peer exits 0.

  Run from the package directory after compiling the tracked peer into a temporary directory
  outside the repository:

    lake build transport-leanin-client-h2-protocol-error-contract &&
    TRANSPORT_LEANIN_PEER=<peer> lake exe transport-leanin-client-h2-protocol-error-contract

  The check uses no wall-clock sleep, elapsed-time assertion, external network service or TLS.
-/
import TransportLeanin
import TransportLeanin.Client
import Http.H2
import Http.H2.Exchange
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

namespace ClientH2ProtocolErrorContract

abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error

/-! ## Reporting and assertion helpers -/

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

def expectEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected actual : α) : List String :=
  if expected == actual then []
  else [s!"{label}: expected {repr expected}, got {repr actual}"]

def expectThat (label detail : String) (condition : Bool) : List String :=
  if condition then [] else [s!"{label}: {detail}"]

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      s!"<{bytes.size} octets: "
        ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def bytesEqual (expected actual : ByteArray) : Bool :=
  expected.toList == actual.toList

def noteFailures (ref : Std.Mutex (List String)) (failures : List String) :
    LeanIn.Task.Async Unit := do
  LeanIn.Task.Async.ofIO do
    ref.atomically do set ((← get) ++ failures)

/-! ## Pure values row -/

def existingToStringCases : List (String × Error × String) :=
  [ ("h2ResponseFrameBudgetExceeded 1024", .h2ResponseFrameBudgetExceeded 1024,
      "HTTP/2 response frame budget exceeded: 1024 frames")
  , ("goAwayUnprocessed 1", .goAwayUnprocessed 1,
      "the peer reported GOAWAY leaving stream 1 unprocessed")
  , ("closed", .closed, "the client is closed")
  , ("connectionLost carrier", .connectionLost "carrier", "connection lost: carrier")
  , ("busy queue", .busy "queue", "busy: queue")
  , ("transport receiveFailed",
      .transport (.receiveFailed "refused"), "carrier read failed: refused") ]

def existingToStringFailures : List String :=
  existingToStringCases.foldl (fun acc (name, error, expected) =>
    acc ++ expectEq s!"h2-protocol-error-values: {name} toString unchanged"
      expected (Error.toString error)) []

def unprocessedCase (label : String) (streamId : UInt32) (error : Error)
    (expected : Bool) : List String :=
  expectEq s!"h2-protocol-error-values: unprocessedFor? {label} stream {streamId}"
    expected (Error.unprocessedFor? streamId error)

def protocolCarryFailures : List String :=
  let reset7 : Error := .streamProtocol (.reset 7)
  let goAway : Error := .streamProtocol (.goAway 11 1)
  let flow : Error := .streamProtocol (.flowControl "x")
  let destructure : Error → Option Http.H2.ProtocolError
    | .streamProtocol protocol => some protocol
    | _ => none
  let expectedReset7 : Http.H2.ProtocolError := .reset 7
  let expectedGoAway : Http.H2.ProtocolError := .goAway 11 1
  let expectedFlow : Http.H2.ProtocolError := .flowControl "x"
  let resetText := Error.toString reset7
  let goAwayText := Error.toString goAway
  let flowText := Error.toString flow
  expectEq "h2-protocol-error-values: streamProtocol destructures reset 7"
      (some expectedReset7) (destructure reset7)
    ++ expectEq "h2-protocol-error-values: streamProtocol destructures goAway 11 1"
      (some expectedGoAway) (destructure goAway)
    ++ expectEq "h2-protocol-error-values: streamProtocol destructures flowControl x"
      (some expectedFlow) (destructure flow)
    ++ expectEq "h2-protocol-error-values: streamProtocol equality carries reset 7"
      true (reset7 == Error.streamProtocol (.reset 7))
    ++ expectEq "h2-protocol-error-values: streamProtocol equality carries goAway 11 1"
      true (goAway == Error.streamProtocol (.goAway 11 1))
    ++ expectEq "h2-protocol-error-values: streamProtocol distinguishes reset codes"
      false (reset7 == Error.streamProtocol (.reset 8))
    ++ expectEq "h2-protocol-error-values: reset 7 toString"
      s!"HTTP/2 protocol refusal: {reprStr expectedReset7}" resetText
    ++ expectEq "h2-protocol-error-values: goAway 11 1 toString"
      s!"HTTP/2 protocol refusal: {reprStr expectedGoAway}" goAwayText
    ++ expectEq "h2-protocol-error-values: flowControl x toString"
      s!"HTTP/2 protocol refusal: {reprStr expectedFlow}" flowText
    ++ expectThat "h2-protocol-error-values: streamProtocol toString is one line"
      "rendered text contains a newline"
      ((resetText.splitOn "\n").length == 1
        && (goAwayText.splitOn "\n").length == 1
        && (flowText.splitOn "\n").length == 1)

def unprocessedTruthTableFailures : List String :=
  let reset7 : Error := .streamProtocol (.reset 7)
  let reset8 : Error := .streamProtocol (.reset 8)
  let goAwayProtocol : Error := .streamProtocol (.goAway 11 1)
  let goAwayUntyped : Error := .goAwayUnprocessed 1
  let flow : Error := .streamProtocol (.flowControl "x")
  let tooMany : Error := .streamProtocol (.tooManyFrames 1024)
  unprocessedCase "reset 7" 1 reset7 true
    ++ unprocessedCase "reset 7 on stream 3" 3 reset7 true
    ++ unprocessedCase "other reset 8" 1 reset8 false
    ++ unprocessedCase "other reset 8 on stream 3" 3 reset8 false
    ++ unprocessedCase "streamProtocol goAway 11 1 above" 3 goAwayProtocol true
    ++ unprocessedCase "streamProtocol goAway 11 1 at last-stream" 1 goAwayProtocol false
    ++ unprocessedCase "streamProtocol goAway 11 1 below last-stream" 0 goAwayProtocol false
    ++ unprocessedCase "goAwayUnprocessed 1 above" 3 goAwayUntyped true
    ++ unprocessedCase "goAwayUnprocessed 1 at last-stream" 1 goAwayUntyped false
    ++ unprocessedCase "goAwayUnprocessed 1 below last-stream" 0 goAwayUntyped false
    ++ unprocessedCase "streamProtocol tooManyFrames" 3 tooMany false
    ++ unprocessedCase "streamProtocol flowControl" 3 flow false
    ++ unprocessedCase "transport receiveFailed" 3
      (.transport (.receiveFailed "HTTP/2 header-compression refusal: malformed")) false
    ++ unprocessedCase "closed" 3 .closed false
    ++ unprocessedCase "closing" 3 .closing false
    ++ unprocessedCase "connectionLost" 3 (.connectionLost "carrier") false
    ++ unprocessedCase "h2ResponseFrameBudgetExceeded" 3
      (.h2ResponseFrameBudgetExceeded 1024) false
    ++ unprocessedCase "busy" 3 (.busy "queue full") false

def valueRowFailures : List String :=
  protocolCarryFailures ++ existingToStringFailures ++ unprocessedTruthTableFailures

def runValuesRow : IO Bool :=
  finishRow "h2-protocol-error-values" valueRowFailures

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

def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL {label}: starting the loopback h2 peer in mode {mode} failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
      let result ←
        try body peer
        catch error => do
          IO.println s!"FAIL {label}: the scenario threw: {error}"
          pure false
      peer.stop
      pure result

/-! ## Client helpers -/

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def makeStandaloneConfig (port : Nat) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError "the loopback URL has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := .http2
          retry := { maxAttempts := 1 }
          maxBodyBytes := 4096 }
        maxConnections := 1
        pendingLimit := 64
        drainDeadlineMs := 5000 }

def getRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def expectStreamId (label : String) (expected : UInt32)
    (outcome : Except PolicyFailure (Option UInt32)) : List String :=
  match outcome with
  | .ok id? => expectEq label (some expected) id?
  | .error failure =>
      [s!"{label}: expected stream id {expected}, got error {reprStr failure}"]

def failureError? : PolicyFailure → Option Error
  | .stream (.transport error) => some error
  | _ => none

def isResetStream (code : UInt32) : PolicyFailure → Bool
  | .stream (.transport (.streamProtocol (.reset actualCode))) => actualCode == code
  | _ => false

def isGoAwayUnprocessedStream (lastStreamId : UInt32) : PolicyFailure → Bool
  | .stream (.transport (.goAwayUnprocessed actual)) => actual == lastStreamId
  | _ => false

def expectStreamFailure {α : Type} (label : String)
    (pred : PolicyFailure → Bool) (detail : String)
    (outcome : Except PolicyFailure α) : List String :=
  match outcome with
  | .error failure =>
      if pred failure then []
      else [s!"{label}: expected {detail}, got error {reprStr failure}"]
  | .ok _ => [s!"{label}: expected {detail}, got ok"]

def expectOkBool (label : String) (expected : Bool)
    (outcome : Except PolicyFailure Bool) : List String :=
  match outcome with
  | .ok actual => expectEq label expected actual
  | .error failure => [s!"{label}: expected .ok {expected}, got error {reprStr failure}"]

def expectOkUnit (label : String)
    (outcome : Except PolicyFailure Unit) : List String :=
  match outcome with
  | .ok () => []
  | .error failure => [s!"{label}: expected .ok (), got error {reprStr failure}"]

def expectResponse (label : String) (expectedStatus : Nat) (expectedMajor : Nat)
    (expectedBody : ByteArray)
    (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      expectEq s!"{label}: status" expectedStatus response.status.code
        ++ expectEq s!"{label}: version major" expectedMajor response.version.major
        ++ expectThat s!"{label}: body"
          s!"expected {describeBytes expectedBody}, got {describeBytes response.body}"
          (bytesEqual expectedBody response.body)
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus}, got error {reprStr failure}"]

def expectStandaloneCloseNone (label : String)
    (outcome : Except Error (Option Error)) : List String :=
  match outcome with
  | .ok none => []
  | .ok (some err) => [s!"{label}: expected .ok none, got .ok (some {reprStr err})"]
  | .error err => [s!"{label}: expected .ok none, got error {reprStr err}"]

def waitPeerExit (label : String) (peer : Peer) : IO (List String) := do
  try
    let code ← peer.waitExit
    if code == 0 then pure []
    else pure [s!"{label}: the loopback peer exited with code {code}, expected 0"]
  catch error =>
    pure [s!"{label}: waiting for the loopback peer to exit failed: {error}"]

def outcomeError? {α : Type} : Except PolicyFailure α → Option Error
  | .error (.stream (.transport error)) => some error
  | _ => none

/-! ## Row `h2-protocol-error-reset-loopback` -/

def checkResetRow (executable : String) : IO Bool :=
  withPeer executable "two-stream-reset" "h2-protocol-error-reset-loopback" fun peer => do
    let label := "h2-protocol-error-reset-loopback"
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e config controls with
      | .error err =>
          noteFailures failRef [s!"{label}: Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let firstOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest peer.port "/first") .awaitOnly
          let secondOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest peer.port "/second") .awaitOnly
          match firstOut, secondOut with
          | .ok firstHandle, .ok secondHandle => do
              let firstId ← TransportLeanin.Client.StreamHandle.streamId? firstHandle
              let secondId ← TransportLeanin.Client.StreamHandle.streamId? secondHandle
              let idsFailures :=
                expectStreamId s!"{label}: first handle reports stream 1" 1 firstId
                  ++ expectStreamId s!"{label}: second handle reports stream 3" 3 secondId
              let resetOutcome ← TransportLeanin.Client.StreamHandle.await firstHandle
              let resetTypedFailures :=
                expectStreamFailure s!"{label}: stream-1 await"
                  (isResetStream 7)
                  ".stream (.transport (.streamProtocol (.reset 7)))"
                  resetOutcome
              let errorFailures ←
                match outcomeError? resetOutcome with
                | some error => do
                    let unprocReturned ←
                      TransportLeanin.Client.StreamHandle.unprocessed? firstHandle error
                    let unprocReset8 ←
                      TransportLeanin.Client.StreamHandle.unprocessed?
                        firstHandle (.streamProtocol (.reset 8))
                    let rendered := Error.toString error
                    let expectedRendered :=
                      s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset 7)}"
                    pure (
                      expectEq s!"{label}: stream-1 error equals streamProtocol (.reset 7)"
                        true (error == .streamProtocol (.reset 7))
                        ++ (match error with
                            | .streamProtocol protocol =>
                                (match protocol with
                                 | .reset code =>
                                     expectEq s!"{label}: stream-1 protocol carries reset 7"
                                       (7 : UInt32) code
                                 | other =>
                                     [s!"{label}: expected ProtocolError.reset 7, got {reprStr other}"])
                            | other =>
                                [s!"{label}: expected Error.streamProtocol, got {reprStr other}"])
                        ++ expectEq s!"{label}: stream-1 error toString" expectedRendered rendered
                        ++ expectThat s!"{label}: stream-1 error toString is one line"
                          "rendered text contains a newline"
                          ((rendered.splitOn "\n").length == 1)
                        ++ expectOkBool
                          s!"{label}: unprocessed? is true for the returned error"
                          true unprocReturned
                        ++ expectOkBool
                          s!"{label}: unprocessed? is false for reset 8"
                          false unprocReset8)
                | none =>
                    match resetOutcome with
                    | .error failure =>
                        pure [s!"{label}: stream-1 await failure is not a typed transport error: {reprStr failure}"]
                    | .ok response =>
                        pure [s!"{label}: stream-1 await returned status {response.status.code}, expected typed reset failure"]
              let siblingOutcome ← TransportLeanin.Client.StreamHandle.await secondHandle
              let siblingFailures :=
                expectResponse s!"{label}: stream-3 sibling" 201 2 "sibling".toUTF8
                  siblingOutcome
              noteFailures failRef
                (idsFailures ++ resetTypedFailures ++ errorFailures ++ siblingFailures)
          | firstOut, secondOut =>
              noteFailures failRef
                ((match firstOut with
                  | .error failure =>
                      [s!"{label}: openStream /first failed: {reprStr failure}"]
                  | _ => [])
                 ++ (match secondOut with
                  | .error failure =>
                      [s!"{label}: openStream /second failed: {reprStr failure}"]
                  | _ => []))
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          noteFailures failRef (expectStandaloneCloseNone s!"{label}: close" closeOut)
    let runError? ←
      try
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        pure (none : Option String)
      catch error => pure (some (toString error))
    let driverFailures ← failRef.atomically do pure (← get)
    let failures :=
      driverFailures
        ++ (match runError? with
            | some detail => [s!"{label}: the driver failed: {detail}"]
            | none => [])
    let finalFailures ←
      if failures.isEmpty then waitPeerExit label peer
      else pure failures
    finishRow label finalFailures

/-! ## Row `h2-protocol-error-goaway-loopback` -/

def checkGoAwayRow (executable : String) : IO Bool :=
  withPeer executable "two-stream-goaway" "h2-protocol-error-goaway-loopback" fun peer => do
    let label := "h2-protocol-error-goaway-loopback"
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig peer.port
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async Unit := do
      match ← TransportLeanin.Client.Standalone.new e config controls with
      | .error err =>
          noteFailures failRef [s!"{label}: Standalone.new failed: {reprStr err}"]
      | .ok standalone => do
          let firstOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest peer.port "/first") .awaitOnly
          let secondOut ← TransportLeanin.Client.Standalone.openStream standalone
            (getRequest peer.port "/second") .awaitOnly
          match firstOut, secondOut with
          | .ok firstHandle, .ok secondHandle => do
              let firstId ← TransportLeanin.Client.StreamHandle.streamId? firstHandle
              let secondId ← TransportLeanin.Client.StreamHandle.streamId? secondHandle
              let idsFailures :=
                expectStreamId s!"{label}: first handle reports stream 1" 1 firstId
                  ++ expectStreamId s!"{label}: second handle reports stream 3" 3 secondId
              let aboveOutcome ← TransportLeanin.Client.StreamHandle.await secondHandle
              let aboveFailures :=
                expectStreamFailure s!"{label}: stream-3 await"
                    (isGoAwayUnprocessedStream 1)
                    ".stream (.transport (.goAwayUnprocessed 1))"
                    aboveOutcome
                  ++ (match aboveOutcome with
                      | .error failure =>
                          expectEq s!"{label}: stream-3 error equals goAwayUnprocessed 1"
                            true (failure == .stream (.transport (.goAwayUnprocessed 1)))
                      | .ok response =>
                          [s!"{label}: expected typed goAwayUnprocessed 1 failure, got status {response.status.code}"])
              let firstIdBefore ← TransportLeanin.Client.StreamHandle.streamId? firstHandle
              let firstIdFailures :=
                expectStreamId
                  s!"{label}: stream-1 handle still reports id 1 before cleanup"
                  1 firstIdBefore
              let unprocStream3Typed ←
                TransportLeanin.Client.StreamHandle.unprocessed?
                  secondHandle (.goAwayUnprocessed 1)
              let unprocStream3Protocol ←
                TransportLeanin.Client.StreamHandle.unprocessed?
                  secondHandle (.streamProtocol (.goAway 11 1))
              let unprocStream1Typed ←
                TransportLeanin.Client.StreamHandle.unprocessed?
                  firstHandle (.goAwayUnprocessed 1)
              let unprocStream1Protocol ←
                TransportLeanin.Client.StreamHandle.unprocessed?
                  firstHandle (.streamProtocol (.goAway 11 1))
              let unprocFailures :=
                expectOkBool
                    s!"{label}: stream-3 unprocessed? true for goAwayUnprocessed 1"
                    true unprocStream3Typed
                  ++ expectOkBool
                    s!"{label}: stream-3 unprocessed? true for streamProtocol (.goAway 11 1)"
                    true unprocStream3Protocol
                  ++ expectOkBool
                    s!"{label}: stream-1 unprocessed? false for goAwayUnprocessed 1"
                    false unprocStream1Typed
                  ++ expectOkBool
                    s!"{label}: stream-1 unprocessed? false for streamProtocol (.goAway 11 1)"
                    false unprocStream1Protocol
              let cancelOut ← TransportLeanin.Client.StreamHandle.cancel firstHandle
              let cancelFailures := expectOkUnit s!"{label}: cancel stream 1" cancelOut
              noteFailures failRef
                (idsFailures ++ aboveFailures ++ firstIdFailures
                  ++ unprocFailures ++ cancelFailures)
          | firstOut, secondOut =>
              noteFailures failRef
                ((match firstOut with
                  | .error failure =>
                      [s!"{label}: openStream /first failed: {reprStr failure}"]
                  | _ => [])
                 ++ (match secondOut with
                  | .error failure =>
                      [s!"{label}: openStream /second failed: {reprStr failure}"]
                  | _ => []))
          let closeOut ← TransportLeanin.Client.Standalone.close standalone
          noteFailures failRef (expectStandaloneCloseNone s!"{label}: close" closeOut)
    let runError? ←
      try
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        pure (none : Option String)
      catch error => pure (some (toString error))
    let driverFailures ← failRef.atomically do pure (← get)
    let failures :=
      driverFailures
        ++ (match runError? with
            | some detail => [s!"{label}: the driver failed: {detail}"]
            | none => [])
    let finalFailures ←
      if failures.isEmpty then waitPeerExit label peer
      else pure failures
    finishRow label finalFailures

/-! ## Entry point -/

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
        let valuesOk ← runValuesRow
        let resetOk ← checkResetRow executable
        let goAwayOk ← checkGoAwayRow executable
        let ok := valuesOk && resetOk && goAwayOk
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-client-h2-protocol-error-contract: all cases passed"
        else
          "FAIL transport-leanin-client-h2-protocol-error-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end ClientH2ProtocolErrorContract

def main (args : List String) : IO UInt32 :=
  ClientH2ProtocolErrorContract.run args

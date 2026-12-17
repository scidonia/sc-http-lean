/-
  Behavior contract for the send-side admission boundary at the public exchange entry.

  Actor: a Lean caller driving the public `openExchange` and
  `Exchange.nextEventWhileSending` entries on its own carrier loop inside
  `Runtime.withCarrierLoop`, with a caller-supplied gated `Http.BodySource` and its own
  `LeanIn.Runtime.HarnessClock` controls per row.

  Boundary: the send pump's source-step admission at the caller-controlled gated
  `BodySource`/`BodyReader` callbacks and the typed outcomes of the public exchange route.
  The only doubles are the gated source callbacks; the loopback peer is the tracked suite
  fixture peer, started and stopped per row.

  Scenario `send-admission-gated-step-ordering`: a gated first source callback is entered
  (evidence the pool job admitted the source step), then its piece is written and observed
  at the peer. The ordered log records callback entry before the peer observes the piece,
  and the peer reads exactly the gated piece's four bytes.

  Scenario `send-admission-withholds-writes-while-response-progresses`: the first piece is
  written and the second source callback is gated. While that callback is still gated the
  public route delivers the final 200 response head; releasing the gated callback starts no
  further source pull and leaves the source unexhausted; closing the exchange leaves zero
  request-body bytes queued at the peer beyond the four-byte prefix.

  Scenario `send-admission-source-step-refusal`: a source reader whose next callback refuses
  the step surfaces at the public entry as the typed `Error.sendFailed` carrying the
  refusal detail.

  Each row opens its own `Runtime.withCarrierLoop` bound to its own `HarnessClock`, and the
  executable exits nonzero when any assertion fails.
-/
import TransportLeanin
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Async.Basic
import Std.Async.TCP

open Http
open TransportLeanin

namespace TransportLeaninSendAdmissionContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync Error α) :
    IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool := do
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    IO.println s!"FAIL {label}: expected {repr expected}, got {repr actual}"
    pure false

def checkThat (label detail : String) (condition : Bool) : IO Bool := do
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    IO.println s!"FAIL {label}: {detail}"
    pure false

def utf8 (text : String) : ByteArray := text.toUTF8

def sendConfig : Config :=
  { clientKind := .pinned
    connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000 }

def harnessControlsOf (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock) :
    IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  Controls.withoutStop hooks clock

/-! ## The tracked loopback fixture peer -/

structure PeerProc where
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

def locateFixtures : IO System.FilePath := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd / ".." / ".." / "fixtures" / "suite",
    cwd / "fixtures" / "suite",
    cwd / ".." / ".." / ".." / "fixtures" / "suite"]
  for candidate in candidates do
    if ← System.FilePath.pathExists (candidate / "peer.c") then
      return candidate
  throw (IO.userError s!"the fixture peer source was not found from {cwd}")

/-- Compile the tracked fixture peer into a temporary directory and start it. -/
def startPeer : IO PeerProc := do
  let fixtures ← locateFixtures
  let tempDir ← IO.FS.createTempDir
  let executable := tempDir / "http-suite-peer"
  let source := fixtures / "peer.c"
  let compiled ←
    try
      IO.Process.output {
        cmd := "cc"
        args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
          "-o", executable.toString, source.toString] }
    catch error => do
      try IO.FS.removeDirAll tempDir catch _ => pure ()
      throw (IO.userError s!"cc could not be started for the fixture peer: {error}")
  if compiled.exitCode != 0 then do
    try IO.FS.removeDirAll tempDir catch _ => pure ()
    throw (IO.userError
      s!"cc failed to build the fixture peer: {compiled.stderr.trimAscii.toString}")
  let child ←
    try
      IO.Process.spawn {
        cmd := executable.toString
        args := #[fixtures.toString]
        stdin := .null
        stdout := .piped
        stderr := .null }
    catch error => do
      try IO.FS.removeDirAll tempDir catch _ => pure ()
      throw (IO.userError s!"the fixture peer could not be started: {error}")
  let line ←
    try readLineFrom child.stdout 128
    catch error => do
      try child.kill catch _ => pure ()
      try let _ ← child.wait; pure () catch _ => pure ()
      try IO.FS.removeDirAll tempDir catch _ => pure ()
      throw (IO.userError s!"reading the fixture peer readiness line failed: {error}")
  let text := line.trimAscii.toString
  let port? : Option Nat :=
    if text.startsWith "PORT " then (text.drop 5).toString.toNat? else none
  match port? with
  | some port => do
      let stopped ← IO.mkRef false
      pure {
        port
        stop := do
          if !(← stopped.get) then do
            stopped.set true
            try child.kill catch _ => pure ()
            try
              let _ ← child.wait
              pure ()
            catch _ => pure ()
            try IO.FS.removeDirAll tempDir catch _ => pure () }
  | none => do
      try child.kill catch _ => pure ()
      try let _ ← child.wait; pure () catch _ => pure ()
      try IO.FS.removeDirAll tempDir catch _ => pure ()
      throw (IO.userError s!"the fixture peer printed {reprStr text} instead of a port line")

/-- Open one loopback control connection to the fixture peer. -/
def connectControl (port : Nat) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  let address : Std.Net.SocketAddress :=
    .v4 { addr := .ofParts 127 0 0 1, port := UInt16.ofNat port }
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  pure client

def sendControl (client : Std.Async.TCP.Socket.Client) (target : String) : IO Unit := do
  let request := s!"GET {target} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client request.toUTF8)

partial def receiveAll (client : Std.Async.TCP.Socket.Client)
    (accumulated : ByteArray) : IO ByteArray := do
  match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 4096) with
  | none => pure accumulated
  | some bytes => receiveAll client (accumulated ++ bytes)

def headerOfText (text : String) (name : String) : Option String :=
  (text.splitOn "\r\n").findSome? fun line =>
    if line.startsWith (name ++ ": ") then
      some ((line.drop (name.length + 2)).toString.trimAscii.toString)
    else
      none

/-- Ask the peer for the watched `/prefix-response` target's report. The peer answers only after
that target read its bounded prefix and after it wrote the whole response the report releases. -/
def reportPrefix (port : Nat) (target : String) : IO (String × Nat) := do
  let client ← connectControl port
  sendControl client s!"{target}-report"
  let response ← receiveAll client .empty
  let text := (String.fromUTF8? response).getD ""
  let reported := (headerOfText text "X-Peer-Target").getD ""
  let count := ((headerOfText text "X-Peer-Prefix").getD "0").toNat?.getD 0
  pure (reported, count)

/-- Ask the peer for the watched `/prefix-response` target's half-close snapshot. -/
def reportPrefixQueue (port : Nat) (target : String) : IO (String × Nat × Nat) := do
  let client ← connectControl port
  sendControl client s!"{target}-queue-report"
  let response ← receiveAll client .empty
  let text := (String.fromUTF8? response).getD ""
  let reported := (headerOfText text "X-Peer-Target").getD ""
  let prefixBytes := ((headerOfText text "X-Peer-Prefix").getD "0").toNat?.getD 0
  let queued := ((headerOfText text "X-Peer-Queued").getD "0").toNat?.getD 0
  pure (reported, prefixBytes, queued)

def prefixResponseRequest (port : Nat) (source : BodySource) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/prefix-response" }
    bodySource := some source }

/-! ## Scenario rows -/

/-- `send-admission-gated-step-ordering`: the gated first callback is entered — the observable
evidence that the pool job admitted the source step — and only after the gate is released does
its piece reach the peer. The ordered log binds callback entry before the peer's observation of
the piece, and the peer's prefix report binds the four-byte gated piece. -/
def gatedStepOrderingRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let label := "send-admission-gated-step-ordering"
  let peer ← startPeer
  let release ← (IO.Promise.new : IO (IO.Promise Unit))
  try
    let hc ← LeanIn.Runtime.HarnessClock.new
    let controls ← harnessControlsOf e hc
    let events ← IO.mkRef (#[] : Array String)
    let entered ← (IO.Promise.new : IO (IO.Promise Unit))
    let enteredFlag ← IO.mkRef false
    let piece := utf8 "abcd"
    let source : BodySource :=
      { length := some piece.size
        openReader := do
          let cursor ← IO.mkRef (0 : Nat)
          pure { next := do
            let index ← cursor.get
            cursor.set (index + 1)
            if index == 0 then do
              events.modify fun xs => xs.push "callback-entered"
              enteredFlag.set true
              entered.resolve ()
              let _ ← IO.wait release.result?
              pure (.piece piece)
            else
              pure .end } }
    let request := prefixResponseRequest peer.port source
    match ← runEA lp e (openExchange sendConfig request controls) with
    | .error error => do
        let _ ← checkThat s!"{label}: the public exchange opens" (toString error) false
        peer.stop
        pure false
    | .ok exchange => do
        let reportRef ← IO.mkRef (none : Option (String × Nat))
        let orchestrator ← IO.asTask (do
          let _ ← IO.wait entered.result?
          IO.Promise.resolve () release
          let report ← reportPrefix peer.port "/prefix-response"
          events.modify fun xs => xs.push "piece-write-observed"
          reportRef.set (some report)) _root_.Task.Priority.dedicated
        let stepOutcome ← runEA lp e (Exchange.nextEventWhileSending exchange)
        let mut ok := true
        ok := (← match stepOutcome with
          | .ok (some (.head head)) =>
              checkEq s!"{label}: the response head arrives after the admitted source step is written"
                200 head.status.code
          | .error error =>
              checkThat s!"{label}: the response head arrives after the admitted source step is written"
                (toString error) false
          | _ =>
              checkThat s!"{label}: the response head arrives after the admitted source step is written"
                "no response head arrived" false) && ok
        let orchestratorResult ← IO.wait orchestrator
        ok := (← match orchestratorResult with
          | .ok _ => pure true
          | .error error => do
              let _ ← checkThat s!"{label}: the peer prefix report completes" (toString error) false
              pure false) && ok
        ok := (← checkThat s!"{label}: the gated callback was entered"
          "the gated source callback set no entry mark" (← enteredFlag.get)) && ok
        let observed ← events.get
        ok := (← checkEq
          s!"{label}: the callback is entered before its piece is observed written at the peer"
          (["callback-entered", "piece-write-observed"] : List String)
          observed.toList) && ok
        let report ← reportRef.get
        ok := (← checkEq
          s!"{label}: the peer reads the gated piece's four bytes for its route"
          (some ("/prefix-response", 4)) report) && ok
        let _ ← runEA lp e (Exchange.close exchange)
        peer.stop
        pure ok
  catch error =>
    IO.Promise.resolve () release
    peer.stop
    throw error

/-- `send-admission-withholds-writes-while-response-progresses`: while the gated second source
callback is still gated, the public route delivers the final 200 response head; releasing the
callback starts no further source pull, leaves the source unexhausted, and closing the exchange
leaves zero body bytes queued at the peer beyond the four-byte prefix. -/
def withholdsWritesRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let label := "send-admission-withholds-writes-while-response-progresses"
  let peer ← startPeer
  let release ← (IO.Promise.new : IO (IO.Promise Unit))
  try
    let hc ← LeanIn.Runtime.HarnessClock.new
    let controls ← harnessControlsOf e hc
    let firstPiece := utf8 "abcd"
    let restPiece := utf8 "efgh"
    let pulls ← IO.mkRef (0 : Nat)
    let secondEntered ← (IO.Promise.new : IO (IO.Promise Unit))
    let secondReturned ← (IO.Promise.new : IO (IO.Promise Unit))
    let ended ← (IO.Promise.new : IO (IO.Promise Unit))
    let source : BodySource :=
      { length := some (firstPiece.size + restPiece.size)
        openReader := do
          let cursor ← IO.mkRef (0 : Nat)
          pure { next := do
            let index ← cursor.get
            cursor.set (index + 1)
            pulls.modify (· + 1)
            if index == 0 then
              pure (.piece firstPiece)
            else if index == 1 then do
              secondEntered.resolve ()
              let _ ← IO.wait release.result?
              secondReturned.resolve ()
              pure (.piece restPiece)
            else do
              ended.resolve ()
              pure .end } }
    let request := prefixResponseRequest peer.port source
    match ← runEA lp e (openExchange sendConfig request controls) with
    | .error error => do
        let _ ← checkThat s!"{label}: the public exchange opens" (toString error) false
        peer.stop
        pure false
    | .ok exchange => do
        let mut ok := true
        let reportRef ← IO.mkRef (none : Option (String × Nat))
        let orchestrator ← IO.asTask (do
          let _ ← IO.wait secondEntered.result?
          let report ← reportPrefix peer.port "/prefix-response"
          reportRef.set (some report)) _root_.Task.Priority.dedicated
        let stepOutcome ← runEA lp e (Exchange.nextEventWhileSending exchange)
        ok := (← match stepOutcome with
          | .ok (some (.head head)) =>
              checkEq s!"{label}: the response side progresses to the final 200 head while the callback is gated"
                200 head.status.code
          | .error error =>
              checkThat s!"{label}: the response side progresses to the final 200 head while the callback is gated"
                (toString error) false
          | _ =>
              checkThat s!"{label}: the response side progresses to the final 200 head while the callback is gated"
                "no response head arrived" false) && ok
        let gatedAtHead ← checkThat
          s!"{label}: the gated callback has not returned when the response head arrives"
          "the second source callback returned before the head"
          (!(← secondReturned.isResolved))
        ok := gatedAtHead && ok
        let pullsAtHead ← pulls.get
        let endedAtHead ← ended.isResolved
        ok := (← checkEq
          s!"{label}: the source stays at two pulls and unexhausted at the response head"
          (2, false) (pullsAtHead, endedAtHead)) && ok
        let orchestratorResult ← IO.wait orchestrator
        ok := (← match orchestratorResult with
          | .ok _ => pure true
          | .error error => do
              let _ ← checkThat s!"{label}: the peer prefix report completes" (toString error) false
              pure false) && ok
        let report ← reportRef.get
        ok := (← checkEq
          s!"{label}: the peer reads exactly the four-byte prefix before releasing its response"
          (some ("/prefix-response", 4)) report) && ok
        IO.Promise.resolve () release
        let _ ← IO.wait secondReturned.result?
        let pullsAfter ← pulls.get
        let endedAfter ← ended.isResolved
        ok := (← checkEq
          s!"{label}: releasing the gated callback starts no further source pull"
          (2, false) (pullsAfter, endedAfter)) && ok
        ok := (← match ← runEA lp e (Exchange.close exchange) with
          | .ok (.ok ()) => pure true
          | .ok (.error error) => do
              let _ ← checkThat s!"{label}: the exchange closes cleanly" (reprStr error) false
              pure false
          | .error error => do
              let _ ← checkThat s!"{label}: the exchange closes cleanly" (toString error) false
              pure false) && ok
        let (qTarget, qPrefix, qQueued) ← reportPrefixQueue peer.port "/prefix-response"
        ok := (← checkEq
          s!"{label}: no request-body byte beyond the prefix reaches the peer"
          ("/prefix-response", 4, 0) (qTarget, qPrefix, qQueued)) && ok
        peer.stop
        pure ok
  catch error =>
    IO.Promise.resolve () release
    peer.stop
    throw error

/-- `send-admission-source-step-refusal`: a source reader whose next callback refuses the step
surfaces at the public entry as the typed send failure with its detail. -/
def sourceRefusalRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let label := "send-admission-source-step-refusal"
  let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
  try
    let address ← LeanIn.Runtime.Listener.sockName listener
    let port : Nat :=
      match address with
      | .v4 a => a.port.toNat
      | .v6 a => a.port.toNat
    let hc ← LeanIn.Runtime.HarnessClock.new
    let controls ← harnessControlsOf e hc
    let refusalDetail := "the fixture source refused this step"
    let source : BodySource :=
      { length := some 4
        openReader := pure { next := pure (.error refusalDetail) } }
    let request : Request :=
      { method := .post
        url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/send-source-refusal" }
        bodySource := some source }
    let mut ok := true
    match ← runEA lp e (openExchange sendConfig request controls) with
    | .error error => do
        ok := (← checkThat s!"{label}: the public exchange opens" (toString error) false) && ok
    | .ok exchange => do
        let outcome ← runEA lp e (Exchange.nextEventWhileSending exchange)
        ok := (← match outcome with
          | .error (.sendFailed detail) =>
              checkEq
                s!"{label}: the source step refusal surfaces as the typed send failure"
                s!"the request body source failed: {refusalDetail}" detail
          | .error error =>
              checkThat
                s!"{label}: the source step refusal surfaces as the typed send failure"
                s!"got {reprStr error}" false
          | .ok _ =>
              checkThat
                s!"{label}: the source step refusal surfaces as the typed send failure"
                "the public pull returned an event instead of the typed failure" false) && ok
        let _ ← runEA lp e (Exchange.close exchange)
        pure ()
    LeanIn.Runtime.Listener.close listener
    pure ok
  catch error =>
    try LeanIn.Runtime.Listener.close listener catch _ => pure ()
    throw error

def run : IO UInt32 := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let mut ok := true
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => gatedStepOrderingRow lp e) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => withholdsWritesRow lp e) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => sourceRefusalRow lp e) && ok
  LeanIn.Runtime.Io.stop
  IO.println (if ok then
    "PASS transport-leanin-send-admission-contract: all scenarios passed"
  else
    "FAIL transport-leanin-send-admission-contract: one or more scenarios failed")
  pure (if ok then 0 else 1)

end TransportLeaninSendAdmissionContract

def main : IO UInt32 := TransportLeaninSendAdmissionContract.run

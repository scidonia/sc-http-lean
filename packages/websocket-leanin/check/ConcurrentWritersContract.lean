/-
  C1: concurrent application writers on one client are serialized and non-fatal; every
  `sendText`/`sendBinary` succeeds, the peer observes all frames intact in per-producer order,
  and the client remains open until it closes cleanly.

  Actor: the `websocket-leanin` check, as a caller of the public `WebSocketLeanin.Client` surface
  (`connect`, `sendBinary`, `sendText`, `close`, `ended?`, `closed?`, `localClose?`, `peerClosed?`,
  `peerCloseInfo?`) over a check-local loopback peer.

  Boundary: the public Client send/close API over one taken-over `TransportLeanin` carrier, with
  the peer's own wire-frame report as the observation of what reached the wire.

  Given: the check-local loopback C peer `check/fixtures/concurrent-peer.c`, bound only to
  `127.0.0.1` on an ephemeral port, validating the RFC 6455 upgrade, reading masked client frames,
  and reporting each complete data frame as `FRAME <T|B> <hex payload>`, each close as
  `CLOSE <hex>`, and clean end as `EOF`; a client connected over unscripted controls; four Lean
  tasks on one executor synchronizing on one start Join, then each performing 50 sends: producers
  0 and 1 call `sendBinary` with exact payloads `#[p, s]` (two bytes, producer id and sequence),
  and producers 2 and 3 call `sendText` with exact payloads `"w<p>-<s>"`, for sequences 0..49.

  When: the four concurrent send bursts run to completion; then state predicates are observed,
  one post-burst binary probe `sendBinary` is sent, and `close` is called.

  Then:
    * every one of the 200 send results is `.ok ()`;
    * the peer observes exactly 200 burst frames — 100 binary and 100 text — with exact opcode
      and payload per frame, and each producer's frames in sequence 0..49 order;
    * before the probe and close, `ended? = false`, `closed? = false`, `localClose? = false`, and
      `peerClosed? = false`;
    * the 201st probe frame reaches the peer with its exact binary payload;
    * `close` succeeds, the peer observes exactly one client close and a clean `EOF`, the client
      reports `closed? = true`, and `peerCloseInfo?` names the peer's close code 1000 with an
      empty reason.

  Why: concurrent `sendText`/`sendBinary` calls on one client must not corrupt the carrier or fail
  the connection; they must all complete and reach the peer as intact, ordered per-producer frames.

  Run from the package directory after building the library and compiling the peer:
    cc -O2 -std=c11 -Wall -Wextra -o /tmp/websocket-leanin-concurrent-peer \
      check/fixtures/concurrent-peer.c
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/ConcurrentWritersContract.lean /tmp/websocket-leanin-concurrent-peer

  The plain `lake env lean --run` shape fails before the check starts for this package with the
  missing native implementation of `LeanIn.Runtime.AtomicUInt64.new`; the loader flag above
  supplies the already-built LeanIn library the interpreter needs.
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io

open WebSocketLeanin

namespace ConcurrentWritersContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def utf8 (text : String) : ByteArray := text.toUTF8

def liftIOE {ε α : Type} (action : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def awaitJoin {ε α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync
    ⟨fun k ctx =>
      (LeanIn.Task.Async.await (⟨cell, ctx.cancel⟩ : LeanIn.Task.Task α)).step k ctx⟩

def resolveJoin {ε α : Type} (cell : LeanIn.Task.Join α) (value : α) :
    LeanIn.Task.EAsync ε Unit := do
  let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
    LeanIn.Task.EAsync ε (LeanIn.Task.Item → BaseIO Unit))
  liftIOE (ε := ε) (LeanIn.Task.Join.resolveFirst cell push value)

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

def checkEqNat (label : String) (expected actual : Nat) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {expected}, got {actual}"
    pure false

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

def capture {α : Type} (action : EA α) : EA (Except Error α) := do
  try
    let value ← action
    pure (.ok value)
  catch error => pure (.error error)

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  nextLine : IO String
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

def startPeer (executable : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[]
    stdin := .piped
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
      let stopped ← IO.mkRef false
      let nextLine : IO String := do
        let line ← readLineFrom child.stdout 65536
        pure line.trimAscii.toString
      let stop : IO Unit := do
        let first ← stopped.modifyGet fun already => (already, true)
        unless first do
          try child.kill catch _ => pure ()
          try
            let _ ← child.wait
            pure ()
          catch _ => pure ()
      pure { port, nextLine, stop }
  | none => do
      try child.kill catch _ => pure ()
      throw (IO.userError s!"the peer printed {reprStr text} instead of a port line")

def withPeer (executable : String) (body : Peer → IO Bool) : IO Bool := do
  try
    let peer ← startPeer executable
    let result ←
      try body peer
      catch error => do
        reportFailure "concurrent peer" (toString error)
        pure false
    peer.stop
    pure result
  catch error => do
    reportFailure "concurrent peer" (toString error)
    pure false

/-! ## Peer report observation -/

inductive PeerEvent where
  | frame (isText : Bool) (payload : ByteArray)
  | close (payload : ByteArray)
  | eof
  | error (message : String)
deriving Inhabited

def hexValue? (character : Char) : Option UInt8 :=
  let value := character.toNat
  if 48 ≤ value && value ≤ 57 then
    some (UInt8.ofNat (value - 48))
  else if 97 ≤ value && value ≤ 102 then
    some (UInt8.ofNat (value - 87))
  else if 65 ≤ value && value ≤ 70 then
    some (UInt8.ofNat (value - 55))
  else
    none

def decodeHex (text : String) : Option ByteArray :=
  let rec go (characters : List Char) (bytes : ByteArray) : Option ByteArray :=
    match characters with
    | [] => some bytes
    | high :: low :: rest => do
        let high ← hexValue? high
        let low ← hexValue? low
        go rest (bytes.push (high * 16 + low))
    | _ => none
  go text.toList ByteArray.empty

def parseLine (line : String) : Option PeerEvent :=
  if line == "EOF" then
    some .eof
  else if line == "EOF-NO-CLOSE" then
    some (.error "the peer observed carrier EOF before any client close frame")
  else if line.startsWith "FRAME-ERROR " then
    some (.error s!"the peer refused a frame: {(line.drop 12).toString}")
  else if line.startsWith "HEAD-ERROR " then
    some (.error s!"the peer refused the upgrade head: {(line.drop 11).toString}")
  else
    match line.splitOn " " with
    | ["FRAME", kind, hex] =>
        match kind, decodeHex hex with
        | "T", some payload => some (.frame true payload)
        | "B", some payload => some (.frame false payload)
        | _, _ => some (.error s!"malformed FRAME row {reprStr line}")
    | ["CLOSE", hex] =>
        match decodeHex hex with
        | some payload => some (.close payload)
        | none => some (.error s!"malformed CLOSE row {reprStr line}")
    | _ => some (.error s!"unrecognized peer row {reprStr line}")

partial def collectPeer (nextLine : IO String) (fuel : Nat) (acc : List PeerEvent) :
    IO (List PeerEvent) := do
  if fuel == 0 then
    pure (acc.reverse ++ [.error "the peer printed more rows than the contract reads"])
  else
    let line ← nextLine
    if line.isEmpty then
      pure acc.reverse
    else
      match parseLine line with
      | some .eof => pure (acc.reverse ++ [.eof])
      | some event => collectPeer nextLine (fuel - 1) (event :: acc)
      | none => pure (acc.reverse ++ [.error s!"unrecognized peer row {reprStr line}"])

structure PeerReport where
  frames : List (Bool × ByteArray) := []
  closes : List ByteArray := []
  reachedEof : Bool := false
  errors : List String := []

def recordEvent (report : PeerReport) (event : PeerEvent) : PeerReport :=
  match event with
  | .frame isText payload =>
      { frames := report.frames ++ [(isText, payload)],
        closes := report.closes,
        reachedEof := report.reachedEof,
        errors := report.errors }
  | .close payload =>
      { frames := report.frames,
        closes := report.closes ++ [payload],
        reachedEof := report.reachedEof,
        errors := report.errors }
  | .eof =>
      { frames := report.frames,
        closes := report.closes,
        reachedEof := true,
        errors := report.errors }
  | .error message =>
      { frames := report.frames,
        closes := report.closes,
        reachedEof := report.reachedEof,
        errors := report.errors ++ [message] }

def foldPeerEvents (events : List PeerEvent) : PeerReport :=
  events.foldl recordEvent (PeerReport.mk [] [] false [])

/-! ## Burst program -/

def producerPayload (producer sequence : Nat) : ByteArray :=
  if producer < 2 then
    ByteArray.mk #[UInt8.ofNat producer, UInt8.ofNat sequence]
  else
    utf8 s!"w{producer}-{sequence}"

partial def sendSequence (client : Client) (producer sequence : Nat) :
    EA (List (Except Error Unit)) := do
  if sequence == 50 then
    pure []
  else if producer < 2 then
    let result ← capture (sendBinary client (producerPayload producer sequence))
    let rest ← sendSequence client producer (sequence + 1)
    pure (result :: rest)
  else
    let result ← capture (sendText client s!"w{producer}-{sequence}")
    let rest ← sendSequence client producer (sequence + 1)
    pure (result :: rest)

def producerTask (client : Client) (start : LeanIn.Task.Join Unit) (producer : Nat) :
    EA (List (Except Error Unit)) := do
  awaitJoin (ε := Error) start
  sendSequence client producer 0

def burstProgram (client : Client) : EA (List (List (Except Error Unit))) := do
  let start ← liftIOE (ε := Error) (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let task0 ← LeanIn.Task.MonadAsync.spawn (producerTask client start 0)
  let task1 ← LeanIn.Task.MonadAsync.spawn (producerTask client start 1)
  let task2 ← LeanIn.Task.MonadAsync.spawn (producerTask client start 2)
  let task3 ← LeanIn.Task.MonadAsync.spawn (producerTask client start 3)
  resolveJoin (ε := Error) start ()
  let r0 ← LeanIn.Task.Async.await task0
  let r1 ← LeanIn.Task.Async.await task1
  let r2 ← LeanIn.Task.Async.await task2
  let r3 ← LeanIn.Task.Async.await task3
  pure [r0, r1, r2, r3]

/-! ## Assertions -/

def describeError : Error → String
  | .busy => "busy"
  | error => reprStr error

def checkAllSendsOk (label : String) (groups : List (List (Except Error Unit))) : IO Bool := do
  let results := groups.foldl (· ++ ·) []
  let okCount := results.countP fun result =>
    match result with
    | .ok () => true
    | .error _ => false
  let failures := results.filterMap fun result =>
    match result with
    | .ok () => none
    | .error error => some (describeError error)
  let countOk ← checkEqNat s!"{label}: 200 send calls completed" 200 results.length
  let successOk ← checkEqNat s!"{label}: all 200 sends returned .ok ()" 200 okCount
  let errorsOk ←
    if failures.isEmpty then do
      IO.println s!"PASS {label}: no send returned an error"
      pure true
    else do
      let first := match failures with
        | failure :: _ => failure
        | [] => "unknown"
      reportFailure s!"{label}: no send returned an error"
        s!"{failures.length} error(s), first {first}"
      pure false
  pure (countOk && successOk && errorsOk)

def producerIndices (isText : Bool) : List Nat :=
  if isText then [2, 3] else [0, 1]

def nextProducerMatch (next : Array Nat) (isText : Bool) (payload : ByteArray) :
    Option Nat :=
  let rec go : List Nat → Option Nat
    | [] => none
    | producer :: rest =>
        let sequence := next.getD producer 0
        if sequence < 50 && payload == producerPayload producer sequence then
          some producer
        else
          go rest
  go (producerIndices isText)

def validateBurstFrames (frames : List (Bool × ByteArray)) :
    Except String (Nat × Nat × Array Nat) := do
  let mut next : Array Nat := #[0, 0, 0, 0]
  let mut binaryCount := 0
  let mut textCount := 0
  for (isText, payload) in frames do
    match nextProducerMatch next isText payload with
    | none =>
        throw s!"frame with isText={isText} payload size={payload.size} does not match any producer's next expected payload"
    | some producer =>
        next := next.set! producer (next.getD producer 0 + 1)
        if isText then textCount := textCount + 1 else binaryCount := binaryCount + 1
  pure (binaryCount, textCount, next)

def checkPeerReport (label : String) (report : PeerReport) : IO Bool := do
  let errorsOk ←
    if report.errors.isEmpty then do
      IO.println s!"PASS {label}: the peer reported no frame or head error"
      pure true
    else do
      let first := match report.errors with
        | error :: _ => error
        | [] => "unknown"
      reportFailure s!"{label}: the peer reported no frame or head error"
        s!"{report.errors.length} error(s), first {first}"
      pure false
  let eofOk ← checkTrue s!"{label}: the peer observed clean EOF" report.reachedEof
  let closeCountOk ←
    checkEqNat s!"{label}: the peer observed exactly one client close" 1 report.closes.length
  let burst := report.frames.take 200
  let probeFrames := report.frames.drop 200
  let framesTotalOk ←
    checkEqNat s!"{label}: the peer observed 201 data frames (200 burst plus one probe)"
      201 report.frames.length
  let burstOk ←
    match validateBurstFrames burst with
    | .error message => do
        reportFailure s!"{label}: the 200 burst frames match exact payloads and per-producer order"
          message
        pure false
    | .ok (binaryCount, textCount, next) => do
        let binaryOk ←
          checkEqNat s!"{label}: the peer observed 100 binary burst frames" 100 binaryCount
        let textOk ←
          checkEqNat s!"{label}: the peer observed 100 text burst frames" 100 textCount
        let orderOk ←
          checkTrue s!"{label}: every producer's burst frames arrived in sequence 0..49 order"
            (next == #[50, 50, 50, 50])
        pure (binaryOk && textOk && orderOk)
  let probeOk ←
    match probeFrames with
    | [(false, payload)] =>
        if payload == utf8 "probe" then do
          IO.println s!"PASS {label}: the post-burst probe frame reached the peer exactly"
          pure true
        else do
          reportFailure s!"{label}: the post-burst probe frame reached the peer exactly"
            s!"payload size={payload.size}"
          pure false
    | other => do
        reportFailure s!"{label}: the post-burst probe frame reached the peer exactly"
          s!"found {other.length} trailing frame(s)"
        pure false
  pure (errorsOk && eofOk && closeCountOk && framesTotalOk && burstOk && probeOk)

def wsConfig : Config := { maxMessageBytes := 1048576, maxMessageFragments := 65536 }

def wsUrl (port : Nat) (path : String) : String :=
  s!"ws://127.0.0.1:{port}{path}"

def checkPredicate (label : String) (expected : Bool) (action : BaseIO Bool) : IO Bool := do
  let actual ← BaseIO.toIO action
  checkEq label expected actual

def runScenario (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable fun peer => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let clock := LeanIn.Runtime.Clock.live hooks
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    match ← runEA lp e (connect wsConfig (wsUrl peer.port "/concurrent") controls) with
    | .error error => do
        reportFailure "the upgrade completes" (reprStr error)
        pure false
    | .ok client => do
        IO.println "PASS the upgrade completes"
        let burstOutcome ← runEA lp e (burstProgram client)
        let sendOk ←
          match burstOutcome with
          | .error error => do
              reportFailure "the concurrent burst program completes" (reprStr error)
              pure false
          | .ok groups => checkAllSendsOk "concurrent burst" groups
        let endedBefore ← checkPredicate "before close, ended? = false" false (ended? client)
        let closedBefore ← checkPredicate "before close, closed? = false" false (closed? client)
        let localBefore ← checkPredicate "before close, localClose? = false" false (localClose? client)
        let peerBefore ← checkPredicate "before close, peerClosed? = false" false (peerClosed? client)
        let probeOutcome ← runEA lp e (sendBinary client (utf8 "probe"))
        let probeOk ←
          match probeOutcome with
          | .ok () => do
              IO.println "PASS the post-burst probe send returns .ok ()"
              pure true
          | .error error => do
              reportFailure "the post-burst probe send returns .ok ()"
                s!"got error {reprStr error}"
              pure false
        let closeOutcome ← runEA lp e (close client)
        let closeOk ←
          match closeOutcome with
          | .ok () => do
              IO.println "PASS close completes the close handshake"
              pure true
          | .error error => do
              reportFailure "close completes the close handshake"
                s!"got error {reprStr error}"
              pure false
        let closedAfter ← checkPredicate "after close, closed? = true" true (closed? client)
        let info ← BaseIO.toIO (peerCloseInfo? client)
        let infoOk ←
          match info with
          | some closeInfo =>
              match closeInfo.code with
              | some code =>
                  let codeOk ←
                    checkEqNat "peerCloseInfo? names code 1000" 1000 code
                  let reasonOk ←
                    checkEq s!"peerCloseInfo? names the empty close reason" "" closeInfo.reason
                  pure (codeOk && reasonOk)
              | none => do
                  reportFailure "peerCloseInfo? names code 1000" "got no close code"
                  pure false
          | none => do
              reportFailure "peerCloseInfo? names the peer close" "got none"
              pure false
        let events ← collectPeer peer.nextLine 1000 []
        let report := foldPeerEvents events
        let peerOk ← checkPeerReport "concurrent peer" report
        pure (sendOk && endedBefore && closedBefore && localBefore && peerBefore &&
          probeOk && closeOk && closedAfter && infoOk && peerOk)

end ConcurrentWritersContract

open ConcurrentWritersContract

def main (args : List String) : IO UInt32 := do
  match args with
  | executable :: _ => do
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let ok ← LeanIn.Runtime.withCarrierLoop fun lp => runScenario lp executor executable
      LeanIn.Runtime.Io.stop
      if ok then do
        IO.println "ConcurrentWriters contract: all assertions passed"
        pure 0
      else do
        IO.println "ConcurrentWriters contract: at least one assertion failed"
        pure 1
  | [] => do
      IO.println
        "FAIL artifacts: pass the loopback peer executable as the first argument"
      IO.println
        "     build it with: cc -O2 -std=c11 -Wall -Wextra -o /tmp/websocket-leanin-concurrent-peer check/fixtures/concurrent-peer.c"
      pure 1

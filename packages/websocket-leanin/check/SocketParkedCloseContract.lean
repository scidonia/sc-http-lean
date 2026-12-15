/-
  C1: a carrier read parked at the view distinguishes a clean peer close from a clean carrier end
  with no close frame.

  Actor: the `websocket-leanin` check, as a caller of the view's read operation
  (`WebSocketLeanin.Socket.read?`) over a client built through
  `WebSocketLeanin.InternalTesting.clientFromTakeover`.

  Boundary: the view's read outcome over one carrier read parked on a gated scripted link, in the
  two variants that differ only in the bytes the gate releases.

  Given: a client over the DR-C6 scripted-takeover harness extended with a gated link — scripted
  `read`/`write`/`close` closures in the package's `failingLink` idiom, the write closure appending
  every written `ByteArray` to an `IO.Ref (List ByteArray)` log and returning success, with no
  prefetched frames. The first carrier read after the handoff parks on a loop-native task gate:
  the read task is submitted, the link signals that the read is in flight from inside its parked
  read, and only then does the case complete the gate with that variant's released bytes. Both
  variants use the same release point and the same gate machinery. Variant A releases the peer's
  close frame bytes — close code 1000 with an empty reason, an unmasked server frame built with the
  production `Http.WebSocket.closeFrame` and `Http.WebSocket.encodeServer`; variant B releases a
  clean end of input with no close frame. The clock is a harness clock at a fixed virtual instant,
  and the write log is cleared after the carrier handoff.

  When: one view `read? 65536` per variant, both in the same case, each over its own parked read.

  Then:
    * variant A's read is `none` — the clean peer close through the parked read — and the write
      log holds exactly one close echo, decoded with the package's client-frame decoder, with the
      carrier released;
    * variant B's read is the typed `.protocol` refusal carrying exactly the view's own message
      `the carrier ended without the peer's close frame`, never a clean `none`.

  Why: the view must tell a clean close from a dropped carrier at the same parked timing, so one
  variant's assertion is the other's contrast.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
      --run check/SocketParkedCloseContract.lean

  The plain `lake env lean --run` shape fails before the check starts for this package with the
  missing native implementation of `LeanIn.Runtime.AtomicUInt64.new`; the loader flags above
  supply the already-built LeanIn libraries the interpreter needs.
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex

open WebSocketLeanin

namespace SocketParkedCloseContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def runStreamEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync StreamError α) : IO (Except StreamError α) :=
  LeanIn.Runtime.runOn lp e program

def runTransportEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : TransportLeanin.EA α) : IO (Except TransportLeanin.Error α) :=
  LeanIn.Runtime.runOn lp e program

/-- Lift one `IO` action into an `EAsync` computation. -/
def liftIOE {ε α : Type} (action : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- Await a join cell as a loop-native task on the current executor, without blocking a thread. -/
def awaitJoin {ε α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync
    ⟨fun k ctx =>
      (LeanIn.Task.Async.await (⟨cell, ctx.cancel⟩ : LeanIn.Task.Task α)).step k ctx⟩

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

def utf8 (text : String) : ByteArray := text.toUTF8

def describeViewRead : Except StreamError (Option ByteArray) → String
  | .error error => s!"error {reprStr error}"
  | .ok none => "end of stream"
  | .ok (some bytes) => s!"bytes {bytes.size} octets"

def checkViewEnd (label : String)
    (outcome : Except StreamError (Option ByteArray)) : IO Bool :=
  match outcome with
  | .ok none => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label s!"expected end of stream, got {describeViewRead outcome}"
      pure false

/-- Assert that a view read is the typed `.protocol` refusal with exactly `expected` as its own
message. A clean `none` or any other error fails the assertion. -/
def checkProtocolRefusal (label : String) (expected : String)
    (outcome : Except StreamError (Option ByteArray)) : IO Bool :=
  match outcome with
  | .error (.protocol message) =>
      if message == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected .protocol {reprStr expected}, got .protocol {reprStr message}"
        pure false
  | _ => do
      reportFailure label
        s!"expected .protocol {reprStr expected}, got {describeViewRead outcome}"
      pure false

/-! ## Scripted gated carrier -/

structure Gate where
  /-- Resolved from inside the parked carrier read once the view read is in flight. -/
  entered : LeanIn.Task.Join Unit
  /-- Completed by the case with the variant's released bytes: `some bytes` is data, `none` is a
  clean end of input. -/
  release : LeanIn.Task.Join (Option ByteArray)
  /-- Every frame the client writes over the taken-over carrier, in order. -/
  log : IO.Ref (List ByteArray)
  /-- The carrier's total read count: the handshake read plus the gated read. -/
  reads : IO.Ref Nat
  /-- How many times the carrier was released. -/
  closes : IO.Ref Nat

def newGate : IO Gate := do
  let entered ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let release ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Option ByteArray)))
  let log ← IO.mkRef ([] : List ByteArray)
  let reads ← IO.mkRef (0 : Nat)
  let closes ← IO.mkRef (0 : Nat)
  pure { entered, release, log, reads, closes }

/-- The fixed `HTTP/1.1 101` head the scripted carrier answers with; the takeover has no
prefetched bytes, so the view's read is the first carrier read after the handoff and parks on the
gate. -/
def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

/-- A scripted carrier `Link` extended with the loop-native gate: its handshake read answers with
the fixed `101` head and no prefetch; its first post-handoff read signals `entered` from inside
the read and awaits the gate's release value; every write is appended to the write log and
succeeds; close counts its calls and succeeds. -/
def gatedLink (gate : Gate) (response : ByteArray) : TransportLeanin.Link :=
  { read := fun _ () => do
      let n ← liftIOE (gate.reads.modifyGet fun n => (n, n + 1))
      if n == 0 then
        pure (.data response)
      else if n == 1 then do
        let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
          LeanIn.Task.EAsync TransportLeanin.Error
            (LeanIn.Task.Item → BaseIO Unit))
        liftIOE (LeanIn.Task.Join.resolveFirst gate.entered push ())
        let released ← awaitJoin (ε := TransportLeanin.Error) gate.release
        pure (match released with
          | some bytes => (.data bytes : TransportLeanin.RawRead)
          | none => (.eof : TransportLeanin.RawRead))
      else
        pure (.eof : TransportLeanin.RawRead)
    write := fun _ bytes => do
      liftIOE (gate.log.modify fun entries => entries ++ [bytes])
      pure ()
    close := fun () => do
      let _ ← liftIOE (gate.closes.modifyGet fun n => (n + 1, n + 1))
      pure none }

/-- Build a `Connection` over the gated link, start the exchange to its `101`, and take over the
carrier under a harness clock at a fixed virtual instant. The handshake request write is not a
frame, so the log is cleared once the carrier is taken over. -/
def startGatedTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (gate : Gate) : IO (Except String TransportLeanin.Takeover) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/parked-close" }
  match upgradeRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let link := gatedLink gate (utf8 switchingHead)
      let hooks ← LeanIn.Runtime.Hooks.new
      let hc ← LeanIn.Runtime.HarnessClock.new
      let clock := LeanIn.Runtime.HarnessClock.clock hc
      let controls ← TransportLeanin.Controls.withoutStop hooks clock
      match ← runTransportEA lp e
          (TransportLeanin.InternalTesting.connectionWithLink
            ({} : TransportLeanin.Config) request link) with
      | .error error => pure (.error (toString error))
      | .ok connection =>
          match ← runTransportEA lp e
              (TransportLeanin.Connection.start connection request controls .keepAlive) with
          | .error error => pure (.error (toString error))
          | .ok (.error error) => pure (.error (reprStr error))
          | .ok (.ok stream) =>
              match ← runTransportEA lp e (TransportLeanin.Stream.takeover? stream) with
              | .error error => pure (.error (toString error))
              | .ok none => pure (.error "the 101 response did not hand over its carrier")
              | .ok (some takeover) => do
                  gate.log.set []
                  pure (.ok takeover)

def makeClient (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (gate : Gate) :
    IO (Except String Client) := do
  match ← startGatedTakeover lp e gate with
  | .error message => pure (.error message)
  | .ok takeover =>
      match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
      | .error error => pure (.error (reprStr error))
      | .ok client => pure (.ok client)

/-! ## Gated read orchestration -/

/-- Keep one view read's failure as a value so the case can assert on it after the read
completes. -/
def captureRead {α : Type} (action : LeanIn.Task.EAsync StreamError α) :
    LeanIn.Task.EAsync StreamError (Except StreamError α) := do
  try
    let value ← action
    pure (.ok value)
  catch error => pure (.error error)

/-- Submit one view read as a task on the current executor, wait for the link to signal from
inside the parked read that the operation is in flight, complete the gate with `released`, and
await the read's completion. One operation is in flight at the gate and completion is observed
after the release; no wall time, sleep, or second thread is involved. -/
def gatedReadProgram (sock : Socket) (gate : Gate) (released : Option ByteArray) :
    LeanIn.Task.EAsync StreamError (Except StreamError (Option ByteArray)) := do
  let readTask ← LeanIn.Task.MonadAsync.spawn (captureRead (Socket.read? sock 65536))
  let _ ← awaitJoin gate.entered
  let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
    LeanIn.Task.EAsync StreamError (LeanIn.Task.Item → BaseIO Unit))
  let _ ← (liftIOE (LeanIn.Task.Join.resolveFirst gate.release push released) :
    LeanIn.Task.EAsync StreamError Unit)
  LeanIn.Task.MonadAwait.await readTask

/-! ## Write-log observation -/

def decodeLoggedFrames (entries : List ByteArray) :
    Except String (List Http.WebSocket.Frame) := do
  let mut frames : List Http.WebSocket.Frame := []
  for entry in entries do
    match Http.WebSocket.decodeClient entry with
    | .ok (.complete frame rest) =>
        if !rest.isEmpty then
          throw "a client write carried bytes after its frame"
        frames := frames ++ [frame]
    | .ok .incomplete =>
        throw "a client write was an incomplete frame"
    | .error error =>
        throw s!"a client write did not decode as a client frame: {reprStr error}"
  pure frames

/-- Assert that the write log holds exactly one close echo: a final close frame with an empty
payload, decoded with the package's client-frame decoder. -/
def checkCloseEcho (label : String) (log : IO.Ref (List ByteArray)) : IO Bool := do
  let entries ← log.get
  match decodeLoggedFrames entries with
  | .error message => do
      reportFailure s!"{label}: the write log decodes as client frames" message
      pure false
  | .ok frames =>
      let expected : Http.WebSocket.Frame :=
        { fin := true, opcode := .close, payload := ByteArray.empty }
      let closeFrames := frames.filter fun frame => frame.opcode == .close
      let countOk ←
        if frames.length == 1 && closeFrames.length == 1 then do
          IO.println s!"PASS {label}: the write log holds exactly one close echo"
          pure true
        else do
          reportFailure s!"{label}: the write log holds exactly one close echo"
            s!"found {frames.length} written frame(s), {closeFrames.length} close frame(s)"
          pure false
      let echoOk ←
        match closeFrames with
        | [frame] =>
            if frame == expected then do
              IO.println s!"PASS {label}: the close echo is final with an empty payload"
              pure true
            else do
              reportFailure s!"{label}: the close echo is final with an empty payload"
                s!"got fin={frame.fin} opcode={reprStr frame.opcode} payload={frame.payload.size} octets"
              pure false
        | _ => pure false
      pure (countOk && echoOk)

/-! ## Scenarios -/

/-- The close frame bytes variant A releases: a server close with code 1000 and empty reason,
built with the production `closeFrame` and `encodeServer`. -/
def closeFrameBytes : Except String ByteArray := do
  let frame ←
    match Http.WebSocket.closeFrame (some 1000) "" with
    | .ok frame => pure frame
    | .error error => throw (reprStr error)
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => pure bytes
  | .error error => throw (reprStr error)

/-- Run one parked-read variant: build a fresh gate, submit one view read, release the gate with
`released` once the read is in flight, and assert the variant's view outcome. -/
def runVariant (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (label : String) (released : Option ByteArray) (expectClose : Bool) : IO Bool := do
  let gate ← newGate
  match ← makeClient lp e gate with
  | .error message => do
      reportFailure s!"{label}: the scripted client is built" message
      pure false
  | .ok client => do
      let sock ← BaseIO.toIO (Socket.over client)
      let outcome ← runStreamEA lp e (gatedReadProgram sock gate released)
      match outcome with
      | .error error => do
          reportFailure s!"{label}: the gated view read completes" (reprStr error)
          pure false
      | .ok result => do
          let reads ← gate.reads.get
          let readsOk ←
            checkEqNat s!"{label}: the gate served one carrier read after the handoff" 2 reads
          if expectClose then do
            let viewOk ← checkViewEnd s!"{label}: the view read is the clean close (none)" result
            let echoOk ← checkCloseEcho label gate.log
            let closes ← gate.closes.get
            let releaseOk ←
              checkEqNat s!"{label}: the carrier is released exactly once" 1 closes
            pure (readsOk && viewOk && echoOk && releaseOk)
          else do
            let refusalOk ←
              checkProtocolRefusal
                s!"{label}: the view read is the typed .protocol refusal naming the missing close handshake"
                "the carrier ended without the peer's close frame" result
            pure (readsOk && refusalOk)

/-- Both variants in one case, each over its own gated link and identical release point,
differing only in the released bytes. -/
def runScenario (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match closeFrameBytes with
  | .error message => do
      reportFailure "parked close: the production close frame encodes" message
      pure false
  | .ok bytes => do
      let variantA ← runVariant lp e "variant A (peer close)" (some bytes) true
      let variantB ← runVariant lp e "variant B (clean EOF, no close)" none false
      pure (variantA && variantB)

end SocketParkedCloseContract

open SocketParkedCloseContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let ok ← LeanIn.Runtime.withCarrierLoop fun lp => runScenario lp executor
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "SocketParkedClose contract: all assertions passed"
    pure 0
  else do
    IO.println "SocketParkedClose contract: at least one assertion failed"
    pure 1

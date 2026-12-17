/-
  A caller of `WebSocketLeanin.Socket.stream` observes data, end of stream, caller stop, typed
  deadline, and protocol refusal through `LeanIn.Net.ConnectedStream.recv?` and
  `LeanIn.Net.BufReader.read?` over the view.

  Actor: the `websocket-leanin` check, as a public caller of `WebSocketLeanin.Socket.stream`
  (`LeanIn.Net.ConnectedStream.recv?`) and `LeanIn.Net.BufReader.read?` over a `Socket` built
  through `WebSocketLeanin.InternalTesting.clientFromTakeover`.

  Boundary: the external `LeanIn.Net.ConnectedStream.recv?` field advertised by
  `WebSocketLeanin.Socket.stream` and the public `LeanIn.Net.BufReader.read?` entry point over
  that stream, driven against a scripted gated `TransportLeanin.Link` carrier.

  Given: a client over a scripted in-memory takeover link — scripted `read`/`write`/`close`
  closures in the package's `failingLink` idiom, the write closure appending every written
  `ByteArray` to an `IO.Ref (List ByteArray)` log and returning success, with the fixed
  `HTTP/1.1 101 Switching Protocols` response head and no prefetched frames. Post-handoff reads
  are gated by loop-native `Task.Join` cells: the parked read signals that it is in flight from
  inside the link's `read`, and the check releases either a staged pending frame encoded with
  the production `Http.WebSocket.encodeServer` and `Http.WebSocket.closeFrame`, a clean carrier
  end, a raw deadline observation, or fires the caller's stop while the read observes
  `TransportLeanin.Controls.stop`. The clock is a harness clock at a fixed virtual instant,
  shared by the takeover controls and the `BufReader.read?` calls.

  When: `Socket.stream.recv?` and `BufReader.read?` over the same `Socket.stream` for each
  case, after one presence check of the `recv?` field.

  Then:
    * `Socket.stream` advertises a `recv?` field, and that presence check runs before any gated
      read;
    * direct `recv?` returns `some (some P)` for the exact payload P of a released binary frame,
      `some none` for a released peer close frame, outer `none` for a caller stop (both fired
      while parked and set before the call) with the pending frame still delivered to a later
      read, the typed `.deadline` for a spent zero-length relative deadline and for a carrier
      read reporting `RawRead.deadline`, and the exact typed `.protocol` refusal when the
      carrier ends with no peer close frame;
    * `BufReader.read?` over the same stream returns the exact payload for a released data frame
      (and the exact leading prefix and remainder across two reads), `some none` for a released
      peer close frame, outer `none` on a caller stop fired while parked with the pending frame
      delivered to a later read under fresh unset controls, and the typed `.deadline` for a
      spent zero-length relative deadline.

  Why: callers that use the stream as a `ConnectedStream` or through `BufReader` must observe
  the view's data, end, stop, deadline, and protocol outcomes rather than fall back to a plain
  read that ignores stop and deadline.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
      --run check/SocketStreamRecvContract.lean

  The plain `lake env lean --run` shape fails before the check starts for this package with the
  missing native implementation of `LeanIn.Runtime.AtomicUInt64.new`; the loader flags above
  supply the already-built LeanIn libraries the interpreter needs.
-/
import WebSocketLeanin
import LeanIn.Net.BufReader
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex

open WebSocketLeanin

namespace SocketStreamRecvContract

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

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      s!"<{bytes.size} octets: "
        ++ String.intercalate " " (bytes.toList.map fun byte => toString byte.toNat)
        ++ ">"

def describeRecv : Except StreamError (Option (Option ByteArray)) → String
  | .error error => s!"error {reprStr error}"
  | .ok none => "caller stop (outer none)"
  | .ok (some none) => "end of stream (some none)"
  | .ok (some (some bytes)) => s!"data {describeBytes bytes}"

def checkRecvBytes (label : String) (expected : ByteArray)
    (outcome : Except StreamError (Option (Option ByteArray))) : IO Bool :=
  match outcome with
  | .ok (some (some bytes)) =>
      if bytes == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected {describeBytes expected}, got {describeBytes bytes}"
        pure false
  | _ => do
      reportFailure label
        s!"expected data {describeBytes expected}, got {describeRecv outcome}"
      pure false

def checkRecvEnd (label : String)
    (outcome : Except StreamError (Option (Option ByteArray))) : IO Bool :=
  match outcome with
  | .ok (some none) => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label
        s!"expected end of stream (some none), got {describeRecv outcome}"
      pure false

def checkRecvStop (label : String)
    (outcome : Except StreamError (Option (Option ByteArray))) : IO Bool :=
  match outcome with
  | .ok none => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label
        s!"expected caller stop (outer none), got {describeRecv outcome}"
      pure false

def checkRecvDeadline (label : String)
    (outcome : Except StreamError (Option (Option ByteArray))) : IO Bool :=
  match outcome with
  | .error (.deadline) => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label
        s!"expected the typed .deadline, got {describeRecv outcome}"
      pure false

/-- Assert that a receive is the typed `.protocol` refusal with exactly `expected` as its own
message. A clean `none` or any other error fails the assertion. -/
def checkRecvProtocol (label : String) (expected : String)
    (outcome : Except StreamError (Option (Option ByteArray))) : IO Bool :=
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
        s!"expected .protocol {reprStr expected}, got {describeRecv outcome}"
      pure false

/-! ## Scripted gated carrier -/

inductive ParkMode where
  | onRelease
  | onStop

inductive Release where
  | ready
  | deadline

structure Gate where
  /-- Resolved from inside the parked carrier read once the receive read is in flight. -/
  entered : LeanIn.Task.Join Unit
  /-- Completed by the check with the release variant: ready delivers the pending frame or a
  clean end, deadline reports a carrier deadline. -/
  release : LeanIn.Task.Join Release
  /-- How the first post-handoff read parks. -/
  mode : ParkMode
  /-- Frames the carrier still owes the stream, in order. The parked read consumes one only on a
  release; a stop leaves them untouched. -/
  pending : IO.Ref (List ByteArray)
  /-- Every frame the client writes over the taken-over carrier, in order. -/
  log : IO.Ref (List ByteArray)
  /-- The carrier's total read count: the handshake read plus post-handoff reads. -/
  reads : IO.Ref Nat
  /-- How many times the carrier was released. -/
  closes : IO.Ref Nat

def newGate (mode : ParkMode) (pending : List ByteArray) : IO Gate := do
  let entered ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let release ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Release))
  let pendingRef ← IO.mkRef pending
  let log ← IO.mkRef ([] : List ByteArray)
  let reads ← IO.mkRef (0 : Nat)
  let closes ← IO.mkRef (0 : Nat)
  pure { entered, release, mode, pending := pendingRef, log, reads, closes }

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

/-- Serve the next pending frame, or a clean end when none remains. -/
def deliverPending (gate : Gate) : TransportLeanin.EA TransportLeanin.RawRead := do
  let queue ← liftIOE (ε := TransportLeanin.Error) gate.pending.get
  match queue with
  | [] => pure .eof
  | bytes :: rest => do
      liftIOE (ε := TransportLeanin.Error) (gate.pending.set rest)
      pure (.data bytes)

/-- A scripted carrier `Link`: its handshake read answers the fixed `101` head with no prefetch;
its first post-handoff read parks according to the gate mode, resolving `entered` and then
awaiting either the release cell (delivering a pending frame, clean end, or deadline) or the
caller's `controls.stop` cell (returning a stopped read without consuming the pending frame);
later reads serve the remaining pending frames or a clean end. Every write appends to the log
and succeeds; close counts its calls and succeeds. -/
def gatedLink (gate : Gate) (response : ByteArray) : TransportLeanin.Link :=
  { read := fun controls () => do
      let n ← liftIOE (ε := TransportLeanin.Error)
        (gate.reads.modifyGet fun n => (n, n + 1))
      if n == 0 then
        pure (.data response)
      else if n == 1 then
        match gate.mode with
        | .onStop =>
            let already ← liftIOE (ε := TransportLeanin.Error)
              (BaseIO.toIO (LeanIn.Task.Cancel.isSet controls.stop.token))
            if already then
              pure (.stopped : TransportLeanin.RawRead)
            else do
              let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
                LeanIn.Task.EAsync TransportLeanin.Error
                  (LeanIn.Task.Item → BaseIO Unit))
              liftIOE (ε := TransportLeanin.Error)
                (LeanIn.Task.Join.resolveFirst gate.entered push ())
              let _ ← awaitJoin (ε := TransportLeanin.Error) controls.stop.cell
              pure (.stopped : TransportLeanin.RawRead)
        | .onRelease => do
            let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
              LeanIn.Task.EAsync TransportLeanin.Error
                (LeanIn.Task.Item → BaseIO Unit))
            liftIOE (ε := TransportLeanin.Error)
              (LeanIn.Task.Join.resolveFirst gate.entered push ())
            let released ← awaitJoin (ε := TransportLeanin.Error) gate.release
            match released with
            | .deadline => pure (.deadline : TransportLeanin.RawRead)
            | .ready => deliverPending gate
      else
        deliverPending gate
    write := fun _ bytes => do
      liftIOE (ε := TransportLeanin.Error) (gate.log.modify fun entries => entries ++ [bytes])
      pure ()
    close := fun () => do
      let _ ← liftIOE (ε := TransportLeanin.Error)
        (gate.closes.modifyGet fun n => (n + 1, n + 1))
      pure none }

/-- Build a `Connection` over the gated link, start the exchange to its `101`, and take over the
carrier under a harness clock at a fixed virtual instant. The handshake request write is not a
frame, so the log is cleared once the carrier is taken over. -/
def startGatedTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (gate : Gate) :
    IO (Except String
      (TransportLeanin.Takeover × LeanIn.Runtime.Hooks × LeanIn.Runtime.Clock)) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/stream-recv" }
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
                  pure (.ok (takeover, hooks, clock))

def makeClient (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (gate : Gate) :
    IO (Except String
      (Client × LeanIn.Runtime.Hooks × LeanIn.Runtime.Clock)) := do
  match ← startGatedTakeover lp e gate with
  | .error message => pure (.error message)
  | .ok (takeover, hooks, clock) =>
      match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
      | .error error => pure (.error (reprStr error))
      | .ok client => pure (.ok (client, hooks, clock))

def withSocket (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (gate : Gate)
    (label : String) (body : Socket → LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock → IO Bool) :
    IO Bool := do
  match ← makeClient lp e gate with
  | .error message => do
      reportFailure s!"{label}: the scripted client is built" message
      pure false
  | .ok (client, hooks, clock) => do
      let sock ← BaseIO.toIO (Socket.over client)
      body sock hooks clock

/-! ## Receive orchestration -/

def freshStop : IO (LeanIn.Task.Join Unit × LeanIn.Task.Cancel) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure (cell, token)

def neverSetStop : IO (LeanIn.Task.Task Unit) := do
  let (cell, token) ← freshStop
  pure { cell, token }

def captureRecv {α : Type} (action : LeanIn.Task.EAsync StreamError α) :
    LeanIn.Task.EAsync StreamError (Except StreamError α) := do
  try
    let value ← action
    pure (.ok value)
  catch error => pure (.error error)

/-- Submit one receive as a task on the current executor, wait for the link to signal from inside
the parked read that the operation is in flight, complete the release gate with `release`, and
await the receive's completion. No wall time, sleep, or second thread is involved. -/
def gatedReleaseProgram {α : Type} (action : LeanIn.Task.EAsync StreamError α)
    (gate : Gate) (release : Release) :
    LeanIn.Task.EAsync StreamError (Except StreamError α) := do
  let receiveTask ← LeanIn.Task.MonadAsync.spawn (captureRecv action)
  let _ ← awaitJoin (ε := StreamError) gate.entered
  let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
    LeanIn.Task.EAsync StreamError (LeanIn.Task.Item → BaseIO Unit))
  let _ ← liftIOE (LeanIn.Task.Join.resolveFirst gate.release push release)
  LeanIn.Task.MonadAwait.await receiveTask

/-- Submit one receive as a task, wait for the parked carrier read to signal entry, fire the
caller's stop token and cell, and await the receive's completion. -/
def parkedStopProgram {α : Type} (action : LeanIn.Task.EAsync StreamError α)
    (gate : Gate) (stopCell : LeanIn.Task.Join Unit) (stopToken : LeanIn.Task.Cancel) :
    LeanIn.Task.EAsync StreamError (Except StreamError α) := do
  let receiveTask ← LeanIn.Task.MonadAsync.spawn (captureRecv action)
  let _ ← awaitJoin (ε := StreamError) gate.entered
  let push ← (LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push :
    LeanIn.Task.EAsync StreamError (LeanIn.Task.Item → BaseIO Unit))
  let _ ← liftIOE (BaseIO.toIO (LeanIn.Task.Cancel.set stopToken))
  let _ ← liftIOE (LeanIn.Task.Join.resolveFirst stopCell push ())
  LeanIn.Task.MonadAwait.await receiveTask

/-! ## Released server frames -/

/-- A distinct binary payload carrying octets outside UTF-8, so a binary message's bytes are
bound exactly. -/
def payloadBytes : ByteArray :=
  ByteArray.mk #[0x00, 0x01, 0x7F, 0x80, 0xFE, 0xFF, 0x10, 0x20, 0x30, 0x40]

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

def binaryFrameBytes (bytes : ByteArray) : Except String ByteArray :=
  serverFrame { fin := true, opcode := .binary, payload := bytes }

/-- The peer's close frame bytes: a server close with code 1000 and empty reason, built with the
production `closeFrame` and `encodeServer`. -/
def closeFrameBytes : Except String ByteArray := do
  let frame ←
    match Http.WebSocket.closeFrame (some 1000) "" with
    | .ok frame => pure frame
    | .error error => throw (reprStr error)
  serverFrame frame

/-! ## Direct field cases -/

def runDirectData (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (recvFn : LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock → Socket →
      LeanIn.Task.Task Unit → Option Std.Time.Millisecond.Offset →
      LeanIn.Task.EAsync StreamError (Option (Option ByteArray))) : IO Bool := do
  match binaryFrameBytes payloadBytes with
  | .error message => do
      reportFailure "direct data: the payload frame encodes" message
      pure false
  | .ok frame => do
      let gate ← newGate .onRelease [frame]
      withSocket lp e gate "direct data" fun sock hooks clock => do
        let stop ← neverSetStop
        let outcome ← runStreamEA lp e
          (gatedReleaseProgram (recvFn hooks clock sock stop none) gate Release.ready)
        match outcome with
        | .error error => do
            reportFailure "direct data: the gated receive completes" (reprStr error)
            pure false
        | .ok result => do
            let dataOk ←
              checkRecvBytes "direct data: recv? returns exactly the released payload"
                payloadBytes result
            let reads ← gate.reads.get
            let readsOk ←
              checkEqNat "direct data: one handshake read and one payload read" 2 reads
            pure (dataOk && readsOk)

def runDirectPeerClose (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (recvFn : LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock → Socket →
      LeanIn.Task.Task Unit → Option Std.Time.Millisecond.Offset →
      LeanIn.Task.EAsync StreamError (Option (Option ByteArray))) : IO Bool := do
  match closeFrameBytes with
  | .error message => do
      reportFailure "direct peer close: the close frame encodes" message
      pure false
  | .ok frame => do
      let gate ← newGate .onRelease [frame]
      withSocket lp e gate "direct peer close" fun sock hooks clock => do
        let stop ← neverSetStop
        let outcome ← runStreamEA lp e
          (gatedReleaseProgram (recvFn hooks clock sock stop none) gate Release.ready)
        match outcome with
        | .error error => do
            reportFailure "direct peer close: the gated receive completes" (reprStr error)
            pure false
        | .ok result => do
            let endOk ←
              checkRecvEnd "direct peer close: recv? returns some none" result
            let reads ← gate.reads.get
            let readsOk ←
              checkEqNat "direct peer close: one handshake read and one close read" 2 reads
            pure (endOk && readsOk)

def runDirectStopParked (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (recvFn : LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock → Socket →
      LeanIn.Task.Task Unit → Option Std.Time.Millisecond.Offset →
      LeanIn.Task.EAsync StreamError (Option (Option ByteArray))) : IO Bool := do
  match binaryFrameBytes payloadBytes with
  | .error message => do
      reportFailure "direct stop while parked: the pending frame encodes" message
      pure false
  | .ok frame => do
      let gate ← newGate .onStop [frame]
      withSocket lp e gate "direct stop while parked" fun sock hooks clock => do
        let (stopCell, stopToken) ← freshStop
        let stop : LeanIn.Task.Task Unit := { cell := stopCell, token := stopToken }
        let outcome ← runStreamEA lp e
          (parkedStopProgram (recvFn hooks clock sock stop none) gate stopCell stopToken)
        match outcome with
        | .error error => do
            reportFailure "direct stop while parked: the gated receive completes"
              (reprStr error)
            pure false
        | .ok result => do
            let stopOk ←
              checkRecvStop "direct stop while parked: recv? returns outer none" result
            let fresh ← neverSetStop
            let later ← runStreamEA lp e (recvFn hooks clock sock fresh none)
            let laterOk ←
              checkRecvBytes
                "direct stop while parked: the pending frame is delivered to a later read"
                payloadBytes later
            let reads ← gate.reads.get
            let readsOk ←
              checkEqNat
                "direct stop while parked: handshake, parked read, and later read"
                3 reads
            pure (stopOk && laterOk && readsOk)

def runDirectStopPreset (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (recvFn : LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock → Socket →
      LeanIn.Task.Task Unit → Option Std.Time.Millisecond.Offset →
      LeanIn.Task.EAsync StreamError (Option (Option ByteArray))) : IO Bool := do
  match binaryFrameBytes payloadBytes with
  | .error message => do
      reportFailure "direct stop set before the call: the pending frame encodes" message
      pure false
  | .ok frame => do
      let gate ← newGate .onStop [frame]
      withSocket lp e gate "direct stop set before the call" fun sock hooks clock => do
        let (stopCell, stopToken) ← freshStop
        let _ ← BaseIO.toIO (LeanIn.Task.Cancel.set stopToken)
        let stop : LeanIn.Task.Task Unit := { cell := stopCell, token := stopToken }
        let outcome ← runStreamEA lp e (recvFn hooks clock sock stop none)
        let stopOk ←
          checkRecvStop "direct stop set before the call: recv? returns outer none" outcome
        let fresh ← neverSetStop
        let later ← runStreamEA lp e (recvFn hooks clock sock fresh none)
        let laterOk ←
          checkRecvBytes
            "direct stop set before the call: the pending frame is delivered to a later read"
            payloadBytes later
        let reads ← gate.reads.get
        let readsOk ←
          checkEqNat
            "direct stop set before the call: handshake, stopped read, and later read"
            3 reads
        pure (stopOk && laterOk && readsOk)

def runDirectDeadlineSpent (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (recvFn : LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock → Socket →
      LeanIn.Task.Task Unit → Option Std.Time.Millisecond.Offset →
      LeanIn.Task.EAsync StreamError (Option (Option ByteArray))) : IO Bool := do
  match binaryFrameBytes payloadBytes with
  | .error message => do
      reportFailure "direct spent zero deadline: the pending frame encodes" message
      pure false
  | .ok frame => do
      let gate ← newGate .onRelease [frame]
      let _ ← LeanIn.Task.Join.resolveFirst gate.release
        (LeanIn.Runtime.sharedPush e) Release.ready
      withSocket lp e gate "direct spent zero deadline" fun sock hooks clock => do
        let stop ← neverSetStop
        let deadline := some (Std.Time.Millisecond.Offset.ofNat 0)
        let outcome ← runStreamEA lp e (recvFn hooks clock sock stop deadline)
        let deadlineOk ←
          checkRecvDeadline
            "direct spent zero deadline: recv? returns the typed .deadline" outcome
        let reads ← gate.reads.get
        let readsOk ←
          checkEqNat
            "direct spent zero deadline: no carrier read after the handoff" 1 reads
        pure (deadlineOk && readsOk)

def runDirectCarrierDeadline (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (recvFn : LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock → Socket →
      LeanIn.Task.Task Unit → Option Std.Time.Millisecond.Offset →
      LeanIn.Task.EAsync StreamError (Option (Option ByteArray))) : IO Bool := do
  let gate ← newGate .onRelease []
  withSocket lp e gate "direct carrier deadline" fun sock hooks clock => do
    let stop ← neverSetStop
    let deadline := some (Std.Time.Millisecond.Offset.ofNat 500)
    let outcome ← runStreamEA lp e
      (gatedReleaseProgram (recvFn hooks clock sock stop deadline) gate Release.deadline)
    match outcome with
    | .error error => do
        reportFailure "direct carrier deadline: the gated receive completes" (reprStr error)
        pure false
    | .ok result => do
        let deadlineOk ←
          checkRecvDeadline
            "direct carrier deadline: recv? returns the typed .deadline" result
        let reads ← gate.reads.get
        let readsOk ←
          checkEqNat
            "direct carrier deadline: one handshake read and one carrier read" 2 reads
        pure (deadlineOk && readsOk)

def runDirectProtocolEof (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (recvFn : LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock → Socket →
      LeanIn.Task.Task Unit → Option Std.Time.Millisecond.Offset →
      LeanIn.Task.EAsync StreamError (Option (Option ByteArray))) : IO Bool := do
  let gate ← newGate .onRelease []
  withSocket lp e gate "direct clean carrier end" fun sock hooks clock => do
    let stop ← neverSetStop
    let outcome ← runStreamEA lp e
      (gatedReleaseProgram (recvFn hooks clock sock stop none) gate Release.ready)
    match outcome with
    | .error error => do
        reportFailure "direct clean carrier end: the gated receive completes" (reprStr error)
        pure false
    | .ok result => do
        let refusalOk ←
          checkRecvProtocol
            "direct clean carrier end: recv? is the typed .protocol refusal naming the missing close handshake"
            "the carrier ended without the peer's close frame" result
        let reads ← gate.reads.get
        let readsOk ←
          checkEqNat "direct clean carrier end: one handshake read and one carrier read"
            2 reads
        pure (refusalOk && readsOk)

/-! ## BufReader cases -/

def runReaderData (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match binaryFrameBytes payloadBytes with
  | .error message => do
      reportFailure "BufReader data: the payload frame encodes" message
      pure false
  | .ok frame => do
      let gate ← newGate .onRelease [frame]
      withSocket lp e gate "BufReader data" fun sock hooks clock => do
        let reader ← BaseIO.toIO (LeanIn.Net.BufReader.create Socket.stream sock)
        let stop ← neverSetStop
        let outcome ← runStreamEA lp e
          (gatedReleaseProgram
            (LeanIn.Net.BufReader.read? reader hooks clock stop none payloadBytes.size.toUInt64)
            gate Release.ready)
        match outcome with
        | .error error => do
            reportFailure "BufReader data: the gated read completes" (reprStr error)
            pure false
        | .ok result => do
            let dataOk ←
              checkRecvBytes
                "BufReader data: read? returns exactly the released payload"
                payloadBytes result
            let reads ← gate.reads.get
            let readsOk ←
              checkEqNat "BufReader data: one handshake read and one payload read" 2 reads
            pure (dataOk && readsOk)

def runReaderDataSplit (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match binaryFrameBytes payloadBytes with
  | .error message => do
      reportFailure "BufReader data split: the payload frame encodes" message
      pure false
  | .ok frame => do
      let gate ← newGate .onRelease [frame]
      withSocket lp e gate "BufReader data split" fun sock hooks clock => do
        let reader ← BaseIO.toIO (LeanIn.Net.BufReader.create Socket.stream sock)
        let firstPrefix := payloadBytes.extract 0 4
        let remainder := payloadBytes.extract 4 payloadBytes.size
        let stop1 ← neverSetStop
        let first ← runStreamEA lp e
          (gatedReleaseProgram
            (LeanIn.Net.BufReader.read? reader hooks clock stop1 none 4)
            gate Release.ready)
        match first with
        | .error error => do
            reportFailure "BufReader data split: the gated read completes" (reprStr error)
            pure false
        | .ok result => do
            let firstOk ←
              checkRecvBytes
                "BufReader data split: the first read returns the exact leading prefix"
                firstPrefix result
            let stop2 ← neverSetStop
            let second ← runStreamEA lp e
              (LeanIn.Net.BufReader.read? reader hooks clock stop2 none
                remainder.size.toUInt64)
            let secondOk ←
              checkRecvBytes
                "BufReader data split: the next read returns the exact remainder"
                remainder second
            let reads ← gate.reads.get
            let readsOk ←
              checkEqNat
                "BufReader data split: the remainder is served from retained bytes without another carrier read"
                2 reads
            pure (firstOk && secondOk && readsOk)

def runReaderPeerClose (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match closeFrameBytes with
  | .error message => do
      reportFailure "BufReader peer close: the close frame encodes" message
      pure false
  | .ok frame => do
      let gate ← newGate .onRelease [frame]
      withSocket lp e gate "BufReader peer close" fun sock hooks clock => do
        let reader ← BaseIO.toIO (LeanIn.Net.BufReader.create Socket.stream sock)
        let stop ← neverSetStop
        let outcome ← runStreamEA lp e
          (gatedReleaseProgram
            (LeanIn.Net.BufReader.read? reader hooks clock stop none 65536)
            gate Release.ready)
        match outcome with
        | .error error => do
            reportFailure "BufReader peer close: the gated read completes" (reprStr error)
            pure false
        | .ok result => do
            let endOk ←
              checkRecvEnd "BufReader peer close: read? returns some none" result
            let reads ← gate.reads.get
            let readsOk ←
              checkEqNat "BufReader peer close: one handshake read and one close read" 2 reads
            pure (endOk && readsOk)

def runReaderStopParked (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match binaryFrameBytes payloadBytes with
  | .error message => do
      reportFailure "BufReader stop while parked: the pending frame encodes" message
      pure false
  | .ok frame => do
      let gate ← newGate .onStop [frame]
      withSocket lp e gate "BufReader stop while parked" fun sock hooks clock => do
        let reader ← BaseIO.toIO (LeanIn.Net.BufReader.create Socket.stream sock)
        let (stopCell, stopToken) ← freshStop
        let stop : LeanIn.Task.Task Unit := { cell := stopCell, token := stopToken }
        let outcome ← runStreamEA lp e
          (parkedStopProgram
            (LeanIn.Net.BufReader.read? reader hooks clock stop none
              payloadBytes.size.toUInt64)
            gate stopCell stopToken)
        match outcome with
        | .error error => do
            reportFailure "BufReader stop while parked: the gated read completes"
              (reprStr error)
            pure false
        | .ok result => do
            let stopOk ←
              checkRecvStop "BufReader stop while parked: read? returns outer none" result
            let fresh ← neverSetStop
            let later ← runStreamEA lp e
              (LeanIn.Net.BufReader.read? reader hooks clock fresh none
                payloadBytes.size.toUInt64)
            let laterOk ←
              checkRecvBytes
                "BufReader stop while parked: the pending frame is delivered to a later read"
                payloadBytes later
            let reads ← gate.reads.get
            let readsOk ←
              checkEqNat
                "BufReader stop while parked: handshake, parked read, and later read"
                3 reads
            pure (stopOk && laterOk && readsOk)

def runReaderDeadlineSpent (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match binaryFrameBytes payloadBytes with
  | .error message => do
      reportFailure "BufReader spent zero deadline: the pending frame encodes" message
      pure false
  | .ok frame => do
      let gate ← newGate .onRelease [frame]
      let _ ← LeanIn.Task.Join.resolveFirst gate.release
        (LeanIn.Runtime.sharedPush e) Release.ready
      withSocket lp e gate "BufReader spent zero deadline" fun sock hooks clock => do
        let reader ← BaseIO.toIO (LeanIn.Net.BufReader.create Socket.stream sock)
        let stop ← neverSetStop
        let deadline := some (Std.Time.Millisecond.Offset.ofNat 0)
        let outcome ← runStreamEA lp e
          (LeanIn.Net.BufReader.read? reader hooks clock stop deadline
            payloadBytes.size.toUInt64)
        let deadlineOk ←
          checkRecvDeadline
            "BufReader spent zero deadline: read? returns the typed .deadline" outcome
        let reads ← gate.reads.get
        let readsOk ←
          checkEqNat
            "BufReader spent zero deadline: no carrier read after the handoff" 1 reads
        pure (deadlineOk && readsOk)

/-! ## Scenario -/

def runScenario (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (recvFn : LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock → Socket →
      LeanIn.Task.Task Unit → Option Std.Time.Millisecond.Offset →
      LeanIn.Task.EAsync StreamError (Option (Option ByteArray))) : IO Bool := do
  let directData ← runDirectData lp e recvFn
  let directPeerClose ← runDirectPeerClose lp e recvFn
  let directStopParked ← runDirectStopParked lp e recvFn
  let directStopPreset ← runDirectStopPreset lp e recvFn
  let directDeadlineSpent ← runDirectDeadlineSpent lp e recvFn
  let directCarrierDeadline ← runDirectCarrierDeadline lp e recvFn
  let directProtocolEof ← runDirectProtocolEof lp e recvFn
  let readerData ← runReaderData lp e
  let readerDataSplit ← runReaderDataSplit lp e
  let readerPeerClose ← runReaderPeerClose lp e
  let readerStopParked ← runReaderStopParked lp e
  let readerDeadlineSpent ← runReaderDeadlineSpent lp e
  pure (directData && directPeerClose && directStopParked && directStopPreset
    && directDeadlineSpent && directCarrierDeadline && directProtocolEof
    && readerData && readerDataSplit && readerPeerClose && readerStopParked
    && readerDeadlineSpent)

end SocketStreamRecvContract

open SocketStreamRecvContract

def main : IO UInt32 := do
  let stream : LeanIn.Net.ConnectedStream StreamError Socket := Socket.stream
  match stream.recv? with
  | none => do
      reportFailure "Socket.stream advertises ConnectedStream.recv?"
        "recv? is none"
      IO.println "SocketStreamRecv contract: at least one assertion failed"
      pure 1
  | some recvFn => do
      IO.println "PASS Socket.stream advertises ConnectedStream.recv?"
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let ok ← LeanIn.Runtime.withCarrierLoop fun lp => runScenario lp executor recvFn
      LeanIn.Runtime.Io.stop
      if ok then do
        IO.println "SocketStreamRecv contract: all assertions passed"
        pure 0
      else do
        IO.println "SocketStreamRecv contract: at least one assertion failed"
        pure 1

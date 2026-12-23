/-
  C4: additive `Config.closeTimeout` bounds the total close-handshake wait on the carrier clock.

  Actor: the `websocket-leanin` check, as a caller of the public `Client.close` using the additive
  `Config.closeTimeout` in `check/CloseTimeoutContract.lean`, over a client built through the
  public test seam `WebSocketLeanin.InternalTesting.clientFromTakeover` with a scripted
  `TransportLeanin.Link` and a `HarnessClock`.

  Boundary: the public `Config.closeTimeout` field and the `Client.close` carrier wait, observed
  through the typed result, the write log, the release count, and the read bounds and stop state
  the link receives.

  Given: one fresh scripted link and harness clock (origin virtual instant 0) per variant. The
  link records every post-handoff read's `controls.readDeadline` and whether
  `controls.stop.token` is unset, advances the harness clock to the variant's exact virtual
  instant through `HarnessClock.schedule` + `HarnessClock.advance`, and returns `.deadline` or a
  data frame built with the production `Http.WebSocket.encodeServer`/`closeFrame`. Peer frames are
  a server close code 1001 reason `"peer-bye"` and a server ping payload `"probe"`. No socket,
  peer process, wall-clock sleep, or watchdog is used.

  When: one `Client.close` per variant, followed by its predicates and a second `Client.close`:
    * A: `closeTimeout := some 100`, withholding peer; read #1 records `some 100`, clock advances
      to origin+100ms and returns `.deadline`.
    * A0: `closeTimeout := some 0`, no prefetched input; no post-handoff read occurs.
    * B: `closeTimeout := some 100`, read #1 records `some 100` and returns the peer close.
    * C1: `closeTimeout := some 100`, read #1 records `some 100`, advances to origin+40ms and
      returns the ping; the client writes a pong; read #2 records exactly `some 60` and returns
      the peer close.
    * C2: `closeTimeout := some 100`, read #1 records `some 100`, advances to origin+100ms and
      returns the ping; the entry budget check sees the spent budget before processing the ping,
      so no pong is written and no second carrier read occurs.
    * D: default `closeTimeout := none`, read #1 records `controls.readDeadline = none` and
      returns the peer close.
    * E: `closeTimeout := some 0` with the peer close prefetched in the takeover bytes; no
      post-handoff read occurs.

  Then:
    * A: close is exactly `.transport (.protocolFailed .deadlineExpired)`, the log is exactly one
      close frame, release is once, `ended?`/`closed?` true, `peerClosed?` false,
      `peerCloseInfo?` none, second close `.ok ()` with no extra write or release.
    * A0: same exact typed deadline, no read, log exactly one close frame, release once, second
      close no-op.
    * B: close `.ok ()`, log exactly one close frame, release once, exact `peerCloseInfo`
      1001/`peer-bye`, `ended?`/`closed?`/`peerClosed?` true, second close no-op.
    * C1: close `.ok ()`, log exactly `[close, pong]` with the final pong carrying `"probe"`,
      recorded read bounds exactly `[some 100, some 60]`, release once, exact `peerCloseInfo`,
      second close no-op.
    * C2: close is the exact typed deadline, log exactly `[close]`, no second read, release
      once, `ended?`/`closed?` true, `peerClosed?` false, `peerCloseInfo?` none, second close
      no-op.
    * D: close `.ok ()`, log exactly one close frame, recorded bound `[none]`, release once,
      exact `peerCloseInfo`, second close no-op.
    * E: close writes the close frame then returns the exact typed deadline, no read, log exactly
      one close frame, release once, `peerClosed?` false, `peerCloseInfo?` none, second close
      no-op.
    * Every logged entry decodes via `Http.WebSocket.decodeClient` as exactly one complete client
      frame with no trailing bytes, and every recorded read observes an unset stop token.

  Why: `closeTimeout` must bound the whole close wait — including pings answered during it — with
  the typed deadline and a single release, while `none` preserves the prior unbounded wait.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/CloseTimeoutContract.lean

  The plain `lake env lean --run` shape fails before the check starts for this package with the
  missing native implementation of `LeanIn.Runtime.AtomicUInt64.new`; the loader flag above
  supplies the already-built LeanIn library the interpreter needs.
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import Std.Sync.Mutex

open WebSocketLeanin

namespace CloseTimeoutContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def runTransportEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : TransportLeanin.EA α) : IO (Except TransportLeanin.Error α) :=
  LeanIn.Runtime.runOn lp e program

def liftIOE {ε α : Type} (action : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def ioEA {α : Type} (action : IO α) : EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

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

def utf8 (text : String) : ByteArray := text.toUTF8

def capture {α : Type} (action : EA α) : EA (Except Error α) := do
  try
    let value ← action
    pure (.ok value)
  catch error => pure (.error error)

def readBoolEA (action : BaseIO Bool) : EA Bool := ioEA (BaseIO.toIO action)

def readNatEA (ref : IO.Ref Nat) : EA Nat := ioEA ref.get

def readLogEA (log : IO.Ref (List ByteArray)) : EA (List ByteArray) := ioEA log.get

def offsetOf (milliseconds : Nat) : Std.Time.Millisecond.Offset :=
  Std.Time.Millisecond.Offset.ofNat milliseconds

/-! ## Frames and log observation -/

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

def closeFrameOf (code : Option Nat) (reason : String) : Except String Http.WebSocket.Frame :=
  match Http.WebSocket.closeFrame code reason with
  | .ok frame => .ok frame
  | .error error => .error (reprStr error)

def peerCloseBytes (code : Nat) (reason : String) : Except String ByteArray := do
  let frame ← closeFrameOf (some code) reason
  serverFrame frame

def pingFrameBytes (payload : ByteArray) : Except String ByteArray :=
  serverFrame { fin := true, opcode := .ping, payload := payload }

def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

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

def describeFrame (frame : Http.WebSocket.Frame) : String :=
  s!"fin={frame.fin} opcode={reprStr frame.opcode} payload={reprStr frame.payload.toList}"

def describeFrameList (frames : List Http.WebSocket.Frame) : String :=
  "[" ++ String.intercalate ", " (frames.map describeFrame) ++ "]"

def checkFrameList (label : String) (expected : List Http.WebSocket.Frame)
    (entries : List ByteArray) : IO Bool := do
  match decodeLoggedFrames entries with
  | .error message => do
      reportFailure s!"{label}: every logged entry decodes as exactly one complete client frame"
        message
      pure false
  | .ok frames =>
      if frames == expected then do
        IO.println s!"PASS {label}: the write log is exactly the expected frames"
        pure true
      else do
        reportFailure s!"{label}: the write log is exactly the expected frames"
          s!"expected {describeFrameList expected}, got {describeFrameList frames}"
        pure false

/-! ## Scripted link with exact virtual clock advancement -/

inductive Variant where
  | withheld100
  | zeroNoPrefetch
  | peerClose100
  | ping40ThenClose
  | ping100ThenExpire
  | nonePeerClose
  | zeroPrefetchedClose

structure Gate where
  variant : Variant
  hc : LeanIn.Runtime.HarnessClock
  origin : Nat
  response : ByteArray
  bounds : IO.Ref (List (Option Std.Time.Millisecond.Offset))
  stopsUnset : IO.Ref (List Bool)
  reads : IO.Ref Nat
  closes : IO.Ref Nat
  log : IO.Ref (List ByteArray)

def newGate (variant : Variant) (prefetch : ByteArray) : IO Gate := do
  let hc ← LeanIn.Runtime.HarnessClock.new
  let origin ← LeanIn.Runtime.HarnessClock.now hc
  let head := utf8 switchingHead
  let response := ByteArray.mk (head.toList ++ prefetch.toList).toArray
  let bounds ← IO.mkRef ([] : List (Option Std.Time.Millisecond.Offset))
  let stopsUnset ← IO.mkRef ([] : List Bool)
  let reads ← IO.mkRef (0 : Nat)
  let closes ← IO.mkRef (0 : Nat)
  let log ← IO.mkRef ([] : List ByteArray)
  pure { variant, hc, origin, response, bounds, stopsUnset, reads, closes, log }

def advanceTo (gate : Gate) (offsetMs : Nat) : TransportLeanin.EA Unit := do
  let instant := gate.origin + offsetMs * 1000000
  liftIOE (ε := TransportLeanin.Error)
    (BaseIO.toIO (LeanIn.Runtime.HarnessClock.schedule gate.hc instant (pure ())))
  let _ ← liftIOE (ε := TransportLeanin.Error) (LeanIn.Runtime.HarnessClock.advance gate.hc)
  pure ()

/-- The scripted carrier: the handshake read answers the fixed head plus prefetch; every
post-handoff read records its bound and stop state, then answers the variant's scripted frame or
deadline after advancing the harness clock to the variant's virtual instant. Writes log every
frame; close counts releases. -/
def gatedLink (gate : Gate) (peerClose pingBytes : ByteArray) : TransportLeanin.Link :=
  { read := fun controls () => do
      let n ← liftIOE (ε := TransportLeanin.Error)
        (gate.reads.modifyGet fun n => (n, n + 1))
      if n == 0 then
        pure (.data gate.response)
      else do
        liftIOE (ε := TransportLeanin.Error)
          (gate.bounds.modify fun entries => entries ++ [controls.readDeadline])
        let unset ← liftIOE (ε := TransportLeanin.Error)
          (BaseIO.toIO (LeanIn.Task.Cancel.isSet controls.stop.token))
        liftIOE (ε := TransportLeanin.Error)
          (gate.stopsUnset.modify fun entries => entries ++ [!unset])
        match gate.variant with
        | .withheld100 =>
            if n == 1 then do
              advanceTo gate 100
              pure (.deadline : TransportLeanin.RawRead)
            else
              pure (.eof : TransportLeanin.RawRead)
        | .zeroNoPrefetch =>
            pure (.eof : TransportLeanin.RawRead)
        | .peerClose100 =>
            if n == 1 then
              pure (.data peerClose : TransportLeanin.RawRead)
            else
              pure (.eof : TransportLeanin.RawRead)
        | .ping40ThenClose =>
            if n == 1 then do
              advanceTo gate 40
              pure (.data pingBytes : TransportLeanin.RawRead)
            else if n == 2 then
              pure (.data peerClose : TransportLeanin.RawRead)
            else
              pure (.eof : TransportLeanin.RawRead)
        | .ping100ThenExpire =>
            if n == 1 then do
              advanceTo gate 100
              pure (.data pingBytes : TransportLeanin.RawRead)
            else
              pure (.data peerClose : TransportLeanin.RawRead)
        | .nonePeerClose =>
            if n == 1 then
              pure (.data peerClose : TransportLeanin.RawRead)
            else
              pure (.eof : TransportLeanin.RawRead)
        | .zeroPrefetchedClose =>
            pure (.eof : TransportLeanin.RawRead)
    write := fun _ bytes => do
      liftIOE (ε := TransportLeanin.Error)
        (gate.log.modify fun entries => entries ++ [bytes])
      pure ()
    close := fun () => do
      let _ ← liftIOE (ε := TransportLeanin.Error)
        (gate.closes.modifyGet fun n => (n + 1, n + 1))
      pure none }

def startGatedTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (gate : Gate) (peerClose pingBytes : ByteArray) :
    IO (Except String TransportLeanin.Takeover) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/close-timeout" }
  match upgradeRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let link := gatedLink gate peerClose pingBytes
      let hooks ← LeanIn.Runtime.Hooks.new
      let clock := LeanIn.Runtime.HarnessClock.clock gate.hc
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

/-! ## Variant program and observation -/

structure VariantResult where
  closeOutcome : Except Error Unit
  logAfterClose : List ByteArray
  closesAfterClose : Nat
  endedAfterClose : Bool
  closedAfterClose : Bool
  peerClosedAfterClose : Bool
  infoAfterClose : Option Http.WebSocket.CloseInfo
  secondClose : Except Error Unit
  logAfterSecond : List ByteArray
  closesAfterSecond : Nat

structure Observed where
  result : VariantResult
  bounds : List (Option Std.Time.Millisecond.Offset)
  stopsUnset : List Bool

def variantProgram (client : Client) (gate : Gate) : EA VariantResult := do
  let closeOutcome ← capture (close client)
  let logAfterClose ← readLogEA gate.log
  let closesAfterClose ← readNatEA gate.closes
  let endedAfterClose ← readBoolEA (ended? client)
  let closedAfterClose ← readBoolEA (closed? client)
  let peerClosedAfterClose ← readBoolEA (peerClosed? client)
  let infoAfterClose ← ioEA (BaseIO.toIO (peerCloseInfo? client))
  let secondClose ← capture (close client)
  let logAfterSecond ← readLogEA gate.log
  let closesAfterSecond ← readNatEA gate.closes
  pure ⟨closeOutcome, logAfterClose, closesAfterClose, endedAfterClose, closedAfterClose,
    peerClosedAfterClose, infoAfterClose, secondClose, logAfterSecond, closesAfterSecond⟩

def runVariant (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (variant : Variant) (config : Config) (prefetch peerClose pingBytes : ByteArray) :
    IO (Except String Observed) := do
  let gate ← newGate variant prefetch
  match ← startGatedTakeover lp e gate peerClose pingBytes with
  | .error message => pure (.error message)
  | .ok takeover =>
      match ← runEA lp e (InternalTesting.clientFromTakeover takeover config) with
      | .error error => pure (.error (reprStr error))
      | .ok client =>
          match ← runEA lp e (variantProgram client gate) with
          | .error error => pure (.error (reprStr error))
          | .ok result => do
              let bounds ← gate.bounds.get
              let stopsUnset ← gate.stopsUnset.get
              pure (.ok { result, bounds, stopsUnset })

def describeUnitOutcome : Except Error Unit → String
  | .ok () => ".ok ()"
  | .error error => s!"error {reprStr error}"

def checkOk (label : String) (outcome : Except Error Unit) : IO Bool :=
  match outcome with
  | .ok () => do
      IO.println s!"PASS {label}"
      pure true
  | .error error => do
      reportFailure label s!"expected .ok (), got error {reprStr error}"
      pure false

def checkDeadline (label : String) (outcome : Except Error Unit) : IO Bool :=
  match outcome with
  | .error (.transport (.protocolFailed .deadlineExpired)) => do
      IO.println s!"PASS {label}"
      pure true
  | other => do
      reportFailure label
        s!"expected exactly the typed transport deadline, got {describeUnitOutcome other}"
      pure false

def checkPred (label : String) (expected : Bool) (action : BaseIO Bool) : IO Bool := do
  let actual ← BaseIO.toIO action
  checkEq label expected actual

def checkCloseInfo (label : String) (expectedCode : Nat) (expectedReason : String)
    (info : Option Http.WebSocket.CloseInfo) : IO Bool :=
  match info with
  | none => do
      reportFailure s!"{label}: the accessor names an observed peer close" "got none"
      pure false
  | some closeInfo => do
      IO.println s!"PASS {label}: the accessor names an observed peer close"
      let codeOk ←
        match closeInfo.code with
        | some code => checkEqNat s!"{label}: the close code is {expectedCode}" expectedCode code
        | none => do
            reportFailure s!"{label}: the close code is {expectedCode}" "got no close code"
            pure false
      let reasonOk ←
        checkEq s!"{label}: the close reason is {reprStr expectedReason}"
          expectedReason closeInfo.reason
      pure (codeOk && reasonOk)

def checkNoCloseInfo (label : String) (info : Option Http.WebSocket.CloseInfo) : IO Bool :=
  match info with
  | none => do
      IO.println s!"PASS {label}: the accessor holds no peer close info"
      pure true
  | some closeInfo => do
      reportFailure s!"{label}: the accessor holds no peer close info"
        s!"got one {reprStr closeInfo}"
      pure false

def boundNat : Option Std.Time.Millisecond.Offset → Option Nat
  | none => none
  | some offset => some offset.toInt.toNat

def checkBounds (label : String) (expected : List (Option Nat))
    (actual : List (Option Std.Time.Millisecond.Offset)) : IO Bool := do
  let actualNat := actual.map boundNat
  checkEq label expected actualNat

def checkStopsUnset (label : String) (bounds : List (Option Std.Time.Millisecond.Offset))
    (stopsUnset : List Bool) : IO Bool := do
  let lengthOk ←
    checkEqNat s!"{label}: every recorded read carries a stop state" bounds.length
      stopsUnset.length
  let allUnset := stopsUnset.all fun unset => unset
  let unsetOk ←
    checkTrue s!"{label}: every recorded read observes an unset stop token" allUnset
  pure (lengthOk && unsetOk)

/-! ## Scenario runners -/

def checkCommon (label : String) (expectedClose : Http.WebSocket.Frame)
    (expectedLog : List Http.WebSocket.Frame) (expectedBounds : List (Option Nat))
    (expectPeerClose : Bool) (observed : Observed) : IO Bool := do
  let result := observed.result
  let logOk ←
    checkFrameList s!"{label}: the write log after close" expectedLog result.logAfterClose
  let closesOk ←
    checkEqNat s!"{label}: the carrier is released exactly once" 1 result.closesAfterClose
  let endedOk ←
    checkTrue s!"{label}: ended? is true after close" result.endedAfterClose
  let closedOk ←
    checkTrue s!"{label}: closed? is true after close" result.closedAfterClose
  let peerOk ←
    checkTrue s!"{label}: peerClosed? is {expectPeerClose}"
      (result.peerClosedAfterClose == expectPeerClose)
  let infoOk ←
    if expectPeerClose then
      checkCloseInfo s!"{label}: peerCloseInfo?" 1001 "peer-bye" result.infoAfterClose
    else
      checkNoCloseInfo s!"{label}: peerCloseInfo?" result.infoAfterClose
  let secondOk ←
    checkOk s!"{label}: a second close succeeds" result.secondClose
  let logSecondOk ←
    checkFrameList s!"{label}: a second close writes no frame" expectedLog
      result.logAfterSecond
  let closesSecondOk ←
    checkEqNat s!"{label}: a second close releases no carrier again" 1
      result.closesAfterSecond
  let boundsOk ←
    checkBounds s!"{label}: the recorded read bounds are exact" expectedBounds observed.bounds
  let stopsOk ←
    checkStopsUnset label observed.bounds observed.stopsUnset
  pure (logOk && closesOk && endedOk && closedOk && peerOk && infoOk && secondOk &&
    logSecondOk && closesSecondOk && boundsOk && stopsOk && expectedClose.fin)

def runCase (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (label : String)
    (variant : Variant) (config : Config) (prefetch peerClose pingBytes : ByteArray)
    (expectDeadline : Bool) (expectedClose : Http.WebSocket.Frame)
    (expectedLog : List Http.WebSocket.Frame) (expectedBounds : List (Option Nat))
    (expectPeerClose : Bool) : IO Bool := do
  match ← runVariant lp e variant config prefetch peerClose pingBytes with
  | .error message => do
      reportFailure s!"{label}: the variant program completes" message
      pure false
  | .ok observed => do
      let outcomeOk ←
        if expectDeadline then
          checkDeadline s!"{label}: close returns the exact typed deadline"
            observed.result.closeOutcome
        else
          checkOk s!"{label}: close returns .ok ()" observed.result.closeOutcome
      let commonOk ←
        checkCommon label expectedClose expectedLog expectedBounds expectPeerClose observed
      pure (outcomeOk && commonOk)

end CloseTimeoutContract

open CloseTimeoutContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let pingPayload := utf8 "probe"
  let emptyPrefetch : ByteArray := ByteArray.empty
  match closeFrameOf (some 1000) "" with
  | .error message => do
      IO.println s!"FAIL close-timeout: the production close frame encodes: {message}"
      pure 1
  | .ok closeFrame =>
      match peerCloseBytes 1001 "peer-bye" with
      | .error message => do
          IO.println s!"FAIL close-timeout: the peer close frame encodes: {message}"
          pure 1
      | .ok peerClose =>
          match pingFrameBytes pingPayload with
          | .error message => do
              IO.println s!"FAIL close-timeout: the ping frame encodes: {message}"
              pure 1
          | .ok pingBytes => do
              let expectedClose := closeFrame
              let expectedPong : Http.WebSocket.Frame :=
                { fin := true, opcode := .pong, payload := pingPayload }
              let resultA ← LeanIn.Runtime.withCarrierLoop fun lp =>
                runCase lp executor "A" .withheld100
                  { closeTimeout := some (offsetOf 100) } emptyPrefetch peerClose pingBytes
                  true expectedClose [expectedClose] [some 100] false
              let resultA0 ← LeanIn.Runtime.withCarrierLoop fun lp =>
                runCase lp executor "A0" .zeroNoPrefetch
                  { closeTimeout := some (offsetOf 0) } emptyPrefetch peerClose pingBytes
                  true expectedClose [expectedClose] [] false
              let resultB ← LeanIn.Runtime.withCarrierLoop fun lp =>
                runCase lp executor "B" .peerClose100
                  { closeTimeout := some (offsetOf 100) } emptyPrefetch peerClose pingBytes
                  false expectedClose [expectedClose] [some 100] true
              let resultC1 ← LeanIn.Runtime.withCarrierLoop fun lp =>
                runCase lp executor "C1" .ping40ThenClose
                  { closeTimeout := some (offsetOf 100) } emptyPrefetch peerClose pingBytes
                  false expectedClose [expectedClose, expectedPong]
                  [some 100, some 60] true
              let resultC2 ← LeanIn.Runtime.withCarrierLoop fun lp =>
                runCase lp executor "C2" .ping100ThenExpire
                  { closeTimeout := some (offsetOf 100) } emptyPrefetch peerClose pingBytes
                  true expectedClose [expectedClose] [some 100] false
              let resultD ← LeanIn.Runtime.withCarrierLoop fun lp =>
                runCase lp executor "D" .nonePeerClose
                  ({} : Config) emptyPrefetch peerClose pingBytes
                  false expectedClose [expectedClose] [none] true
              let resultE ← LeanIn.Runtime.withCarrierLoop fun lp =>
                runCase lp executor "E" .zeroPrefetchedClose
                  { closeTimeout := some (offsetOf 0) } peerClose peerClose pingBytes
                  true expectedClose [expectedClose] [] false
              LeanIn.Runtime.Io.stop
              if resultA && resultA0 && resultB && resultC1 && resultC2 && resultD &&
                  resultE then do
                IO.println "CloseTimeout contract: all assertions passed"
                pure 0
              else do
                IO.println "CloseTimeout contract: at least one assertion failed"
                pure 1

/-
  C1a: the view's post-`none` close classification surface distinguishes an observed peer close
  from a carrier that ended without a close frame.

  Actor: the `websocket-leanin` check, as a caller of the view's `read?` followed by the view's
  close-info accessor (`WebSocketLeanin.Socket.peerCloseInfo?`) over a client built through
  `WebSocketLeanin.InternalTesting.clientFromTakeover`.

  Boundary: the view's read outcome and the close classification the view exposes after it, over
  a scripted carrier whose initial pending bytes differ between the two variants.

  Given: a client over the DR-C6 scripted-takeover harness — scripted `read`/`write`/`close`
  closures in the package's `failingLink` idiom, the write closure appending every written
  `ByteArray` to an `IO.Ref (List ByteArray)` log and returning success, and a harness clock at a
  fixed virtual instant. Variant A prefetches the peer's close frame with code 1008 and reason
  `policy: reconnect classified`, encoded as an unmasked server frame with the production
  `Http.WebSocket.closeFrame` and `Http.WebSocket.encodeServer`. Variant B prefetches nothing: its
  carrier read reports a clean end of input with no close frame.

  When: one view `read? 65536` per variant, both in the same case, each followed by the view's
  `peerCloseInfo?` accessor.

  Then:
    * variant A's view read is `none` and the accessor is `some` of exactly code 1008 and reason
      `policy: reconnect classified`;
    * variant B's view read is the typed `.protocol` refusal carrying exactly the view's own
      message `the carrier ended without the peer's close frame`, and the accessor is `none`.

  Why: a caller that must classify why the stream ended reads the close frame's code and reason
  from the view after a `none` read, and must not be handed a classification when the carrier
  merely dropped.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
      --run check/SocketCloseCodeContract.lean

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

namespace SocketCloseCodeContract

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

def releaseEA {α : Type} (action : IO α) : TransportLeanin.EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEqNat (label : String) (expected actual : Nat) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {expected}, got {actual}"
    pure false

def checkEqString (label : String) (expected actual : String) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, got {reprStr actual}"
    pure false

def utf8 (text : String) : ByteArray := text.toUTF8

def closeCode : Nat := 1008

def closeReason : String := "policy: reconnect classified"

def describeViewRead : Except StreamError (Option ByteArray) → String
  | .error error => s!"error {reprStr error}"
  | .ok none => "end of stream"
  | .ok (some bytes) => s!"bytes {bytes.size} octets"

def describeCloseInfo : Option Http.WebSocket.CloseInfo → String
  | none => "none"
  | some info =>
      match info.code with
      | none => s!"some (code none, reason {reprStr info.reason})"
      | some code => s!"some (code some {code}, reason {reprStr info.reason})"

def checkViewEnd (label : String)
    (outcome : Except StreamError (Option ByteArray)) : IO Bool :=
  match outcome with
  | .ok none => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label s!"expected end of stream, got {describeViewRead outcome}"
      pure false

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

/-- Assert that the accessor is `some` of exactly `expectedCode` and `expectedReason`,
  comparing the option constructor, the code option constructor, and the payloads. -/
def checkCloseInfo (label : String) (expectedCode : Nat) (expectedReason : String)
    (observed : Option Http.WebSocket.CloseInfo) : IO Bool :=
  match observed with
  | none => do
      reportFailure s!"{label}: the accessor names an observed peer close"
        "got none"
      pure false
  | some info => do
      IO.println s!"PASS {label}: the accessor names an observed peer close"
      let codeOk ←
        match info.code with
        | some code => checkEqNat s!"{label}: the close code is {expectedCode}" expectedCode code
        | none => do
            reportFailure s!"{label}: the close code is {expectedCode}" "got no close code"
            pure false
      let reasonOk ←
        checkEqString s!"{label}: the close reason is {reprStr expectedReason}"
          expectedReason info.reason
      pure (codeOk && reasonOk)

def checkNoCloseInfo (label : String)
    (observed : Option Http.WebSocket.CloseInfo) : IO Bool :=
  match observed with
  | none => do
      IO.println s!"PASS {label}: the accessor reports no peer close"
      pure true
  | some _ => do
      reportFailure s!"{label}: the accessor reports no peer close"
        s!"got {describeCloseInfo observed}"
      pure false

/-! ## Scripted carrier -/

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

def peerCloseFrameBytes : Except String ByteArray := do
  let frame ←
    match Http.WebSocket.closeFrame (some closeCode) closeReason with
    | .ok frame => pure frame
    | .error error => throw (reprStr error)
  serverFrame frame

/-- The fixed `HTTP/1.1 101` head the scripted carrier answers with, before any prefetched frame. -/
def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

/-- A scripted carrier `Link`: its first read answers the upgrade with the head plus the
prefetched bytes, later reads report a clean end of input, every write is appended to the write
log and succeeds, and close succeeds. -/
def scriptedLink (response : ByteArray) (log : IO.Ref (List ByteArray)) :
    IO TransportLeanin.Link := do
  let reads ← IO.mkRef (0 : Nat)
  let closes ← IO.mkRef (0 : Nat)
  pure {
    read := fun _ () => do
      let n ← releaseEA (reads.modifyGet fun n => (n, n + 1))
      if n == 0 then
        pure (.data response)
      else
        pure (.eof : TransportLeanin.RawRead)
    write := fun _ bytes => do
      releaseEA (log.modify fun entries => entries ++ [bytes])
      pure ()
    close := fun () => do
      let _ ← releaseEA (closes.modifyGet fun n => (n + 1, n + 1))
      pure none }

/-- Build a `Connection` over the scripted link, start the exchange to its `101`, and take over
the carrier under a harness clock at a fixed virtual instant. The handshake request write is not a
frame, so the log is cleared once the carrier is taken over. -/
def startScriptedTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (frames : ByteArray) :
    IO (Except String (TransportLeanin.Takeover × IO.Ref (List ByteArray))) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/close-code" }
  match upgradeRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let log ← IO.mkRef ([] : List ByteArray)
      let headBytes := utf8 switchingHead
      let response := ByteArray.mk (headBytes.toList ++ frames.toList).toArray
      let link ← scriptedLink response log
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
                  log.set []
                  pure (.ok (takeover, log))

def makeClient (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (frames : ByteArray) : IO (Except String (Client × IO.Ref (List ByteArray))) := do
  match ← startScriptedTakeover lp e frames with
  | .error message => pure (.error message)
  | .ok (takeover, log) =>
      match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
      | .error error => pure (.error (reprStr error))
      | .ok client => pure (.ok (client, log))

/-! ## Scenarios -/

/-- Variant A: the prefetched peer close makes the view read `none` and the view accessor names
exactly the peer close frame's code and reason. -/
def runPeerCloseVariant (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (frames : ByteArray) : IO Bool := do
  match ← makeClient lp e frames with
  | .error message => do
      reportFailure "variant A (peer close): the scripted client is built" message
      pure false
  | .ok (client, _log) => do
      let sock ← BaseIO.toIO (Socket.over client)
      let readOutcome ← runStreamEA lp e (Socket.read? sock 65536)
      let readOk ←
        checkViewEnd "variant A (peer close): the view read is the clean close (none)" readOutcome
      let info ← BaseIO.toIO (Socket.peerCloseInfo? sock)
      let infoOk ← checkCloseInfo "variant A (peer close)" closeCode closeReason info
      pure (readOk && infoOk)

/-- Variant B: with no prefetched close frame, the view read is the typed `.protocol` refusal and
the view accessor reports no peer close. -/
def runDroppedCarrierVariant (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) :
    IO Bool := do
  match ← makeClient lp e ByteArray.empty with
  | .error message => do
      reportFailure "variant B (dropped carrier): the scripted client is built" message
      pure false
  | .ok (client, _log) => do
      let sock ← BaseIO.toIO (Socket.over client)
      let readOutcome ← runStreamEA lp e (Socket.read? sock 65536)
      let readOk ←
        checkProtocolRefusal
          "variant B (dropped carrier): the view read is the typed .protocol refusal naming the missing close handshake"
          "the carrier ended without the peer's close frame" readOutcome
      let info ← BaseIO.toIO (Socket.peerCloseInfo? sock)
      let infoOk ←
        checkNoCloseInfo "variant B (dropped carrier)" info
      pure (readOk && infoOk)

/-- Both variants in one case, each over its own scripted carrier, differing only in the prefetched
bytes. -/
def runScenario (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match peerCloseFrameBytes with
  | .error message => do
      reportFailure "close code: the production close frame encodes" message
      pure false
  | .ok closeBytes => do
      let variantA ← runPeerCloseVariant lp e closeBytes
      let variantB ← runDroppedCarrierVariant lp e
      pure (variantA && variantB)

end SocketCloseCodeContract

open SocketCloseCodeContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let ok ← LeanIn.Runtime.withCarrierLoop fun lp => runScenario lp executor
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "SocketCloseCode contract: all assertions passed"
    pure 0
  else do
    IO.println "SocketCloseCode contract: at least one assertion failed"
    pure 1

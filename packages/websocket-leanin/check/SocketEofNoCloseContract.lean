/-
  C1: a carrier that ends with no peer close frame is the typed protocol failure at the view,
  never a clean end of stream.

  Actor: the `websocket-leanin` check, as a caller of the view's read operations
  (`WebSocketLeanin.Socket.read?`) over a client built through
  `WebSocketLeanin.InternalTesting.clientFromTakeover`.

  Boundary: the view's read outcome over a carrier that ends after a data frame with no close
  frame from the peer.

  Given: a client over the DR-C6 scripted in-memory takeover link — scripted `read`/`write`/
  `close` closures in the package's `failingLink` idiom, the write closure appending every written
  `ByteArray` to an `IO.Ref (List ByteArray)` log and returning success — whose prefetch carries
  one unmasked server text frame `solo` encoded with the production
  `Http.WebSocket.encodeServer`, and no close frame; later reads report a clean end of input. The
  clock is a harness clock at a fixed virtual instant, and the write log is cleared after the
  carrier handoff.

  When: the first view `read? 65536`, then the second view `read? 65536`.

  Then:
    * the first view read returns exactly the text frame's octets, `solo`;
    * the second view read is the typed `.protocol` refusal carrying exactly the view's own
      message `the carrier ended without the peer's close frame`, never a clean `none`.

  Why: a carrier dropped mid-session without the peer's close frame must surface on the error
  channel rather than masquerading as an ordinary close.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
      --run check/SocketEofNoCloseContract.lean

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

namespace SocketEofNoCloseContract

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

def utf8 (text : String) : ByteArray := text.toUTF8

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      s!"<{bytes.size} octets: "
        ++ String.intercalate " " (bytes.toList.map fun byte => toString byte.toNat) ++ ">"

def describeViewRead : Except StreamError (Option ByteArray) → String
  | .error error => s!"error {reprStr error}"
  | .ok none => "end of stream"
  | .ok (some bytes) => s!"bytes {describeBytes bytes}"

def checkViewBytes (label : String) (expected : ByteArray)
    (outcome : Except StreamError (Option ByteArray)) : IO Bool :=
  match outcome with
  | .ok (some bytes) =>
      if bytes == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected {describeBytes expected}, got {describeBytes bytes}"
        pure false
  | _ => do
      reportFailure label
        s!"expected {describeBytes expected}, got {describeViewRead outcome}"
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

/-! ## Scripted carrier -/

def soloText : String := "solo"

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

/-- One unmasked server text frame `solo` and no close frame. -/
def scenarioPrefetch : Except String ByteArray :=
  serverFrame { fin := true, opcode := .text, payload := utf8 soloText }

/-- The fixed `HTTP/1.1 101` head the scripted carrier answers with, before the prefetched frame. -/
def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

/-- A scripted carrier `Link`: its first read answers the upgrade with the head plus the
prefetched frame, later reads report a clean end of input, every write is appended to the write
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
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/eof-no-close" }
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

def makeClient (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) :
    IO (Except String (Client × IO.Ref (List ByteArray))) := do
  match scenarioPrefetch with
  | .error message => pure (.error message)
  | .ok frames =>
      match ← startScriptedTakeover lp e frames with
      | .error message => pure (.error message)
      | .ok (takeover, log) =>
          match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
          | .error error => pure (.error (reprStr error))
          | .ok client => pure (.ok (client, log))

/-! ## Scenario -/

/-- The carrier delivers one text frame and then ends with no close frame: the first view read
returns the frame's octets, and the second view read is the typed `.protocol` refusal naming the
missing close handshake, never a clean `none`. -/
def runScenario (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match ← makeClient lp e with
  | .error message => do
      reportFailure "eof without close: the scripted client is built" message
      pure false
  | .ok (client, _log) => do
      let sock ← BaseIO.toIO (Socket.over client)
      let firstRead ← runStreamEA lp e (Socket.read? sock 65536)
      let firstOk ←
        checkViewBytes "the first view read returns exactly solo" (utf8 soloText) firstRead
      let secondRead ← runStreamEA lp e (Socket.read? sock 65536)
      let secondOk ←
        checkProtocolRefusal
          "the second view read is the typed .protocol refusal naming the missing close handshake"
          "the carrier ended without the peer's close frame" secondRead
      pure (firstOk && secondOk)

end SocketEofNoCloseContract

open SocketEofNoCloseContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let ok ← LeanIn.Runtime.withCarrierLoop fun lp => runScenario lp executor
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "SocketEofNoClose contract: all assertions passed"
    pure 0
  else do
    IO.println "SocketEofNoClose contract: at least one assertion failed"
    pure 1

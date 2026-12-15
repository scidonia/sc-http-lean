/-
  C1: an empty message contributes zero octets and its boundary is invisible at the byte view.

  Actor: the `websocket-leanin` check, as a caller of the view's read operation
  (`WebSocketLeanin.Socket.read?`) over a client built through
  `WebSocketLeanin.InternalTesting.clientFromTakeover`.

  Boundary: the view's read outcome over a carrier whose prefetched frames begin with an empty
  text frame, in three variants that differ only in what follows it.

  Given: a client over the DR-C6 scripted-takeover harness — scripted `read`/`write`/`close`
  closures in the package's `failingLink` idiom, the write closure appending every written
  `ByteArray` to an `IO.Ref (List ByteArray)` log and returning success, and a harness clock at a
  fixed virtual instant, with frames encoded as unmasked server frames via the production
  `Http.WebSocket.encodeServer`. Each prefetch begins with an empty final text frame. Variant (a)
  then has the carrier end with no close frame; variant (b) has the peer's close frame next;
  variant (c) has a final text frame `data` next.

  When: one view `read? 65536` per variant, all three in the same case, each over its own
  scripted carrier.

  Then:
    * variant (a)'s read is the typed `.protocol` refusal carrying exactly the view's message
      `the carrier ended without the peer's close frame`, never a clean `none` and never an empty
      chunk;
    * variant (b)'s read is `none` — the clean peer close survives the skipped empty message;
    * variant (c)'s read returns exactly the octets `data`, the skipped empty message leaving no
      trace and no empty chunk surfacing.

  Why: an empty message carries zero octets, so the byte view must skip it and keep reading; the
  stream-end logic applies to what actually ends the read, and an empty chunk must never be
  handed to a caller such as `BufReader` that reads it as end of stream.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
      --run check/SocketEmptyMessageContract.lean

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

namespace SocketEmptyMessageContract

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
  if bytes.isEmpty then "empty chunk"
  else
    match String.fromUTF8? bytes with
    | some text => s!"bytes {reprStr text}"
    | none => s!"{bytes.size} octets"

def describeViewRead : Except StreamError (Option ByteArray) → String
  | .error error => s!"error {reprStr error}"
  | .ok none => "end of stream"
  | .ok (some bytes) => describeBytes bytes

def checkViewEnd (label : String)
    (outcome : Except StreamError (Option ByteArray)) : IO Bool :=
  match outcome with
  | .ok none => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label s!"expected end of stream, got {describeViewRead outcome}"
      pure false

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

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

def emptyTextFrameBytes : Except String ByteArray :=
  serverFrame { fin := true, opcode := .text, payload := ByteArray.empty }

def dataTextFrameBytes : Except String ByteArray :=
  serverFrame { fin := true, opcode := .text, payload := utf8 "data" }

def peerCloseFrameBytes : Except String ByteArray := do
  let frame ←
    match Http.WebSocket.closeFrame (some 1000) "" with
    | .ok frame => pure frame
    | .error error => throw (reprStr error)
  serverFrame frame

/-- The fixed `HTTP/1.1 101` head the scripted carrier answers with, before any prefetched bytes. -/
def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

/-- A scripted carrier `Link`: its first read answers the upgrade with the head plus the prefetched
bytes, later reads report a clean end of input, every write is appended to the write log and
succeeds, and close succeeds. -/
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
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/empty-message" }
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

/-- Variant (a): an empty text frame followed by the carrier ending with no close frame makes the
view read the typed `.protocol` refusal naming the missing close handshake, never `none` and never
an empty chunk. -/
def runEmptyThenEnd (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (frames : ByteArray) : IO Bool := do
  match ← makeClient lp e frames with
  | .error message => do
      reportFailure "variant (a) (empty then carrier end): the scripted client is built" message
      pure false
  | .ok (client, _log) => do
      let sock ← BaseIO.toIO (Socket.over client)
      let outcome ← runStreamEA lp e (Socket.read? sock 65536)
      checkProtocolRefusal
        "variant (a) (empty then carrier end): the view read is the typed .protocol refusal naming the missing close handshake"
        "the carrier ended without the peer's close frame" outcome

/-- Variant (b): an empty text frame followed by the peer's close frame makes the view read
`none`, the clean close surviving the skipped empty message. -/
def runEmptyThenClose (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (frames : ByteArray) : IO Bool := do
  match ← makeClient lp e frames with
  | .error message => do
      reportFailure "variant (b) (empty then peer close): the scripted client is built" message
      pure false
  | .ok (client, _log) => do
      let sock ← BaseIO.toIO (Socket.over client)
      let outcome ← runStreamEA lp e (Socket.read? sock 65536)
      checkViewEnd
        "variant (b) (empty then peer close): the view read is the clean close (none)" outcome

/-- Variant (c): an empty text frame followed by a text frame `data` makes the view read return
exactly `data`, with the skipped empty message leaving no trace. -/
def runEmptyThenData (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (frames : ByteArray) : IO Bool := do
  match ← makeClient lp e frames with
  | .error message => do
      reportFailure "variant (c) (empty then data): the scripted client is built" message
      pure false
  | .ok (client, _log) => do
      let sock ← BaseIO.toIO (Socket.over client)
      let outcome ← runStreamEA lp e (Socket.read? sock 65536)
      checkViewBytes
        "variant (c) (empty then data): the view read returns exactly data"
        (utf8 "data") outcome

/-- All three variants in one case, each over its own scripted carrier, differing only in the
frames after the leading empty text frame. -/
def runScenario (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match emptyTextFrameBytes, peerCloseFrameBytes, dataTextFrameBytes with
  | .ok emptyBytes, .ok closeBytes, .ok dataBytes => do
      let variantA ← runEmptyThenEnd lp e emptyBytes
      let variantB ← runEmptyThenClose lp e (emptyBytes ++ closeBytes)
      let variantC ← runEmptyThenData lp e (emptyBytes ++ dataBytes)
      pure (variantA && variantB && variantC)
  | .error message, _, _ => do
      reportFailure "empty message: the production empty text frame encodes" message
      pure false
  | _, .error message, _ => do
      reportFailure "empty message: the production close frame encodes" message
      pure false
  | _, _, .error message => do
      reportFailure "empty message: the production data text frame encodes" message
      pure false

end SocketEmptyMessageContract

open SocketEmptyMessageContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let ok ← LeanIn.Runtime.withCarrierLoop fun lp => runScenario lp executor
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "SocketEmptyMessage contract: all assertions passed"
    pure 0
  else do
    IO.println "SocketEmptyMessage contract: at least one assertion failed"
    pure 1

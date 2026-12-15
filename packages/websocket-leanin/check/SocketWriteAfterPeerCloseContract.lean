/-
  C1b: the view's write and flush refuse with the typed `.closed` after an observed peer close,
  while the same harness with a non-close message keeps both open.

  Actor: the `websocket-leanin` check, as a caller mixing a message-level receive with the view's
  write and flush on one client built through `WebSocketLeanin.InternalTesting.clientFromTakeover`.

  Boundary: the view's write/flush admission after an observed peer close, observed through the
  typed view outcomes and the scripted carrier's write log.

  Given: a client over the DR-C6 scripted-takeover harness — scripted `read`/`write`/`close`
  closures in the package's `failingLink` idiom, the write closure appending every written
  `ByteArray` to an `IO.Ref (List ByteArray)` log and returning success, and a harness clock at a
  fixed virtual instant. Variant A prefetches the peer's close frame with code 1008 and reason
  `policy: reconnect classified`, encoded as an unmasked server frame with the production
  `Http.WebSocket.closeFrame` and `Http.WebSocket.encodeServer`. Variant B prefetches one unmasked
  server text frame instead, with no close frame.

  When: variant A observes the prefetched frame through the message-level `receive?` (mixed use),
  then calls the view's `write` and `flush`; variant B calls the view's `write` and `flush` over
  the open client.

  Then:
    * variant A's `receive?` delivers the peer close with exactly code 1008 and reason
      `policy: reconnect classified`; the view's `write` is the typed `.closed` and the view's
      `flush` is the typed `.closed`, both completing without a carrier write (the write log still
      holds only the receive path's close echo), and the view's `peerCloseInfo?` accessor names the
      1008 close as the cause;
    * variant B's view `write` returns the buffer's exact size, the view's `flush` succeeds, and
      the write log holds exactly one final binary frame carrying that buffer.

  Why: a consumer whose flush races a peer-initiated disconnect observes the typed `.closed`
  refusal rather than a carrier write against the ended connection, while an open view keeps
  writing and flushing normally.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
      --run check/SocketWriteAfterPeerCloseContract.lean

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

namespace SocketWriteAfterPeerCloseContract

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

def writeText : String := "view-written-after-open"

def describeStreamOutcome {α : Type} : Except StreamError α → String
  | .error error => s!"error {reprStr error}"
  | .ok _ => "success"

def describeMessage : Option Message → String
  | none => "end of stream"
  | some (.text value) => s!"text {reprStr value}"
  | some (.binary value) => s!"binary {value.size} octets"
  | some (.close code reason) =>
      match code with
      | none => s!"close none {reprStr reason}"
      | some value => s!"close {value} {reprStr reason}"

def describeCloseInfo : Option Http.WebSocket.CloseInfo → String
  | none => "none"
  | some info =>
      match info.code with
      | none => s!"some (code none, reason {reprStr info.reason})"
      | some code => s!"some (code some {code}, reason {reprStr info.reason})"

def checkReceiveClose (label : String) (expectedCode : Nat) (expectedReason : String)
    (outcome : Except Error (Option Message)) : IO Bool :=
  match outcome with
  | .ok (some (.close (some code) reason)) => do
      let codeOk ← checkEqNat s!"{label}: the peer close code is {expectedCode}" expectedCode code
      let reasonOk ←
        checkEqString s!"{label}: the peer close reason is {reprStr expectedReason}"
          expectedReason reason
      pure (codeOk && reasonOk)
  | .error error => do
      reportFailure label s!"expected the peer close message, got error {reprStr error}"
      pure false
  | .ok other => do
      reportFailure label s!"expected the peer close message, got {describeMessage other}"
      pure false

def checkStreamClosed {α : Type} (label : String)
    (outcome : Except StreamError α) : IO Bool :=
  match outcome with
  | .error .closed => do
      IO.println s!"PASS {label}"
      pure true
  | other => do
      reportFailure label s!"expected the typed .closed refusal, got {describeStreamOutcome other}"
      pure false

def checkWriteCount (label : String) (expected : Nat)
    (outcome : Except StreamError Nat) : IO Bool :=
  match outcome with
  | .ok count => checkEqNat label expected count
  | .error error => do
      reportFailure label s!"expected a write of {expected}, got error {reprStr error}"
      pure false

def checkFlushCompleted (label : String)
    (outcome : Except StreamError Unit) : IO Bool :=
  match outcome with
  | .ok () => do
      IO.println s!"PASS {label}"
      pure true
  | .error error => do
      reportFailure label s!"expected the flush to succeed, got error {reprStr error}"
      pure false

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

/-! ## Scripted carrier and write-log observation -/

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

def prefetchedText : Except String ByteArray :=
  serverFrame { fin := true, opcode := .text, payload := utf8 "queued" }

def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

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

def startScriptedTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (frames : ByteArray) :
    IO (Except String (TransportLeanin.Takeover × IO.Ref (List ByteArray))) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/write-after-close" }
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
  s!"fin={frame.fin} opcode={reprStr frame.opcode} payload={frame.payload.size} octets"

def checkLogFrames (label : String) (log : IO.Ref (List ByteArray))
    (expected : List Http.WebSocket.Frame) : IO Bool := do
  let entries ← log.get
  match decodeLoggedFrames entries with
  | .error message => do
      reportFailure s!"{label}: the write log decodes as client frames" message
      pure false
  | .ok frames =>
      if frames == expected then do
        IO.println s!"PASS {label}: the write log holds exactly the expected frames"
        pure true
      else do
        reportFailure s!"{label}: the write log holds exactly the expected frames"
          s!"expected {expected.length} frame(s), got {frames.length} frame(s)"
        pure false

/-! ## Scenarios -/

/-- Variant A: the message-level receive observes the peer close, after which the view write and
flush are the typed `.closed` refusal with no carrier write, and the accessor names the 1008
close. -/
def runPeerCloseVariant (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (closeBytes : ByteArray) : IO Bool := do
  match ← makeClient lp e closeBytes with
  | .error message => do
      reportFailure "variant A (peer close): the scripted client is built" message
      pure false
  | .ok (client, log) => do
      let received ← runEA lp e (receive? client)
      let receiveOk ←
        checkReceiveClose "variant A (peer close)" closeCode closeReason received
      let closeEcho : Http.WebSocket.Frame :=
        { fin := true, opcode := .close, payload := ByteArray.empty }
      let echoLogOk ←
        checkLogFrames "variant A (peer close) after the receive" log [closeEcho]
      let sock ← BaseIO.toIO (Socket.over client)
      let writeOutcome ← runStreamEA lp e (Socket.write sock (utf8 writeText))
      let writeOk ←
        checkStreamClosed
          "variant A (peer close): the view write is the typed .closed refusal" writeOutcome
      let flushOutcome ← runStreamEA lp e (Socket.flush sock)
      let flushOk ←
        checkStreamClosed
          "variant A (peer close): the view flush is the typed .closed refusal" flushOutcome
      let logUnchangedOk ←
        checkLogFrames "variant A (peer close) after write and flush" log [closeEcho]
      let info ← BaseIO.toIO (Socket.peerCloseInfo? sock)
      let infoOk ← checkCloseInfo "variant A (peer close)" closeCode closeReason info
      pure (receiveOk && echoLogOk && writeOk && flushOk && logUnchangedOk && infoOk)

/-- Variant B: a prefetched text frame keeps the view open, so the view write returns the
buffer's exact size, the flush succeeds, and the write log holds the one binary frame carrying the
buffer. -/
def runOpenVariant (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (frames : ByteArray) : IO Bool := do
  match ← makeClient lp e frames with
  | .error message => do
      reportFailure "variant B (open): the scripted client is built" message
      pure false
  | .ok (client, log) => do
      let sock ← BaseIO.toIO (Socket.over client)
      let sent := utf8 writeText
      let writeOutcome ← runStreamEA lp e (Socket.write sock sent)
      let writeOk ←
        checkWriteCount "variant B (open): the view write returns the buffer's size"
          sent.size writeOutcome
      let flushOutcome ← runStreamEA lp e (Socket.flush sock)
      let flushOk ← checkFlushCompleted "variant B (open): the view flush succeeds" flushOutcome
      let expected : Http.WebSocket.Frame :=
        { fin := true, opcode := .binary, payload := sent }
      let logOk ← checkLogFrames "variant B (open)" log [expected]
      pure (writeOk && flushOk && logOk)

/-- Both variants in one case, each over its own scripted carrier, differing only in the prefetched
bytes. -/
def runScenario (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match peerCloseFrameBytes, prefetchedText with
  | .ok closeBytes, .ok textBytes => do
      let variantA ← runPeerCloseVariant lp e closeBytes
      let variantB ← runOpenVariant lp e textBytes
      pure (variantA && variantB)
  | .error message, _ => do
      reportFailure "write after peer close: the production close frame encodes" message
      pure false
  | _, .error message => do
      reportFailure "write after peer close: the production text frame encodes" message
      pure false

end SocketWriteAfterPeerCloseContract

open SocketWriteAfterPeerCloseContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let ok ← LeanIn.Runtime.withCarrierLoop fun lp => runScenario lp executor
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "SocketWriteAfterPeerClose contract: all assertions passed"
    pure 0
  else do
    IO.println "SocketWriteAfterPeerClose contract: at least one assertion failed"
    pure 1

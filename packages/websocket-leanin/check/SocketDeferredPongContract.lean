/-
  C6: a pong that could not be written before a spent receive budget or a set stop stays
  recorded and the next receive resumes that send before delivering new bytes.

  Actor: the `websocket-leanin` check, as a caller of the public receive route (`receiveWith?`,
  then `receive?`) over a client built through `WebSocketLeanin.InternalTesting.clientFromTakeover`.

  Boundary: the public receive route of `WebSocketLeanin.Client`, observed through the scripted
  carrier's write log (every frame the client writes over the taken-over carrier, in order).

  Given: a client over a scripted in-memory takeover link — scripted `read`/`write`/`close`
  closures in the package's `failingLink` idiom, the write closure appending every written
  `ByteArray` to an `IO.Ref (List ByteArray)` log and returning success — whose initial pending
  bytes carry a server ping frame with payload `probe` followed by a text frame `after`. The clock
  is a harness clock at a fixed virtual instant, and the spent budget is a zero-length relative
  deadline (`some 0`), so `remaining?` floors the remainder to `none` at every measurement. The
  stop-side scenario uses the same harness and prefetch with the receive's stop token set in
  advance and no relative deadline.

  When: `receiveWith?` with a zero-length `readDeadline`, then a retry: an unbounded `receive?`
  in the resumption scenario, and a second zero-length `receiveWith?` in the spent-retry scenario;
  and, in the stop-side scenario, `receiveWith?` with a pre-set stop and an unset deadline, then a
  later `receive?` with fresh unset controls.

  Then:
    * the first receive throws the typed transport deadline
      `.transport (.protocolFailed .deadlineExpired)`;
    * the unbounded retry delivers `.text "after"`, and at that moment the write log contains
      exactly one pong frame with the ping's payload `probe` — the ping is not answered twice;
    * a retry whose budget is also spent rethrows the typed transport deadline with the write log
      unchanged, and the pong stays recorded: a later unbounded receive delivers `.text "after"`
      and writes exactly one pong with payload `probe`;
    * a receive with a pre-set stop throws exactly the typed cancellation
      `.transport (.protocolFailed .cancelled)` and its write log is pong-free at that moment,
      and a later `receive?` with fresh unset controls resumes the pong before delivering
      `.text "after"`: exactly one pong frame with payload `probe` in the log, no double answer.

  Why: an incoming ping whose pong cannot be written before the receive's budget expires or its
  stop is set must not be forgotten when the caller retries the receive.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
      --run check/SocketDeferredPongContract.lean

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

namespace SocketDeferredPongContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

def runTransportEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : TransportLeanin.EA α) : IO (Except TransportLeanin.Error α) :=
  LeanIn.Runtime.runOn lp e program

def releaseEA {α : Type} (action : IO α) : TransportLeanin.EA α :=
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

def describeOutcome : Except Error (Option Message) → String
  | .error error => s!"error {reprStr error}"
  | .ok none => "end of stream"
  | .ok (some (.text value)) => s!"text {reprStr value}"
  | .ok (some (.binary value)) => s!"binary {value.size} octets"
  | .ok (some (.close code reason)) => s!"close {reprStr code} {reprStr reason}"

def checkDeadline (label : String) (outcome : Except Error (Option Message)) : IO Bool :=
  match outcome with
  | .error (.transport (.protocolFailed .deadlineExpired)) => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label
        s!"expected the typed transport deadline, got {describeOutcome outcome}"
      pure false

def checkText (label : String) (expected : String) (outcome : Except Error (Option Message)) :
    IO Bool :=
  match outcome with
  | .ok (some (.text value)) =>
      if value == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label s!"expected text {reprStr expected}, got text {reprStr value}"
        pure false
  | _ => do
      reportFailure label s!"expected text {reprStr expected}, got {describeOutcome outcome}"
      pure false

def checkCancellation (label : String) (outcome : Except Error (Option Message)) : IO Bool :=
  match outcome with
  | .error (.transport (.protocolFailed .cancelled)) => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label
        s!"expected the typed transport cancellation, got {describeOutcome outcome}"
      pure false

/-! ## Scripted carrier -/

def utf8 (text : String) : ByteArray := text.toUTF8

def pingPayload : ByteArray := utf8 "probe"

def afterPayload : ByteArray := utf8 "after"

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

def scenarioPrefetch : Except String ByteArray := do
  let ping ← serverFrame { fin := true, opcode := .ping, payload := pingPayload }
  let text ← serverFrame { fin := true, opcode := .text, payload := afterPayload }
  pure (ping ++ text)

/-- The fixed `HTTP/1.1 101` head the scripted carrier answers with, before the prefetched frames. -/
def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

/-- A scripted carrier `Link`: its first read answers the upgrade with the head plus the prefetched
frames, later reads report a clean end of input, every write is appended to the write log and
succeeds, and close counts its calls and succeeds. -/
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
the carrier. The handshake request write is not a frame, so the log is cleared once the carrier is
taken over and every remaining entry is a frame the client writes over that carrier. -/
def startScriptedTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (frames : ByteArray) :
    IO (Except String (TransportLeanin.Takeover × IO.Ref (List ByteArray))) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/deferred-pong" }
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

def neverSetStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell, token }

def spentControls : IO ReceiveControls := do
  let stop ← neverSetStop
  pure { stop := stop, readDeadline := some (Std.Time.Millisecond.Offset.ofNat 0) }

/-- A receive stop token that is already set. -/
def preSetStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  BaseIO.toIO (LeanIn.Task.Cancel.set token)
  pure { cell, token }

/-- A receive whose stop token is already set and whose relative deadline is absent. -/
def stoppedControls : IO ReceiveControls := do
  let stop ← preSetStop
  pure { stop := stop, readDeadline := none }

/-! ## Write-log observation -/

def decodeLoggedFrames (entries : List ByteArray) : Except String (List Http.WebSocket.Frame) := do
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

/-- Assert that the write log holds exactly `expectedPongs` frames, each a final pong carrying the
ping's payload `probe`. Decoding uses the package's client-frame decoder, so the assertion binds
the frame's opcode and unmasked payload rather than the bytes' shape. -/
def checkLog (label : String) (log : IO.Ref (List ByteArray))
    (expectedPongs : Nat) : IO Bool := do
  let entries ← log.get
  match decodeLoggedFrames entries with
  | .error message => do
      reportFailure s!"{label}: the write log decodes as client frames" message
      pure false
  | .ok frames =>
      let pongs := frames.filter fun frame => frame.opcode == .pong
      let expected : Http.WebSocket.Frame :=
        { fin := true, opcode := .pong, payload := pingPayload }
      let countOk ←
        if pongs.length == expectedPongs then do
          IO.println s!"PASS {label}: the write log holds exactly {expectedPongs} pong frame(s)"
          pure true
        else do
          reportFailure s!"{label}: the write log holds exactly {expectedPongs} pong frame(s)"
            s!"found {pongs.length} of {frames.length} written frame(s)"
          pure false
      let payloadOk ←
        if expectedPongs == 0 then
          pure true
        else
          match pongs with
          | [pong] =>
              if pong == expected then do
                IO.println s!"PASS {label}: the recorded pong is final with the ping's payload"
                pure true
              else do
                reportFailure s!"{label}: the recorded pong is final with the ping's payload"
                  s!"got fin={pong.fin} opcode={reprStr pong.opcode} payload={pong.payload.size} octets"
                pure false
          | _ => pure false
      pure (countOk && payloadOk)

/-! ## Scenarios -/

/-- The resumption scenario: a zero-length receive budget throws the typed deadline, and the
unbounded retry delivers the following text with exactly one pong carrying the ping's payload. -/
def runResumption (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match ← makeClient lp e with
  | .error message => do
      reportFailure "deferred pong: the scripted client is built" message
      pure false
  | .ok (client, log) => do
      let controls ← spentControls
      let first ← runEA lp e (receiveWith? client controls)
      let firstOk ← checkDeadline "the spent initial receive is the typed transport deadline" first
      let retried ← runEA lp e (receive? client)
      let retriedOk ←
        checkText "the unbounded retry delivers the text after the ping" "after" retried
      let logOk ← checkLog "resumption" log 1
      pure (firstOk && retriedOk && logOk)

/-- The spent-retry branch: a second zero-length receive budget also throws the typed deadline
with the log unchanged, and a later unbounded receive still delivers the text and writes the one
recorded pong. -/
def runSpentRetry (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match ← makeClient lp e with
  | .error message => do
      reportFailure "spent retry: the scripted client is built" message
      pure false
  | .ok (client, log) => do
      let controls1 ← spentControls
      let first ← runEA lp e (receiveWith? client controls1)
      let firstOk ←
        checkDeadline "spent retry: the spent initial receive is the typed transport deadline" first
      let logBefore ← log.get
      let controls2 ← spentControls
      let retry ← runEA lp e (receiveWith? client controls2)
      let retryOk ←
        checkDeadline "spent retry: a retry whose budget is also spent rethrows the typed deadline"
          retry
      let logAfter ← log.get
      let unchangedOk ←
        checkTrue "spent retry: the write log is unchanged by the spent retry"
          (logAfter == logBefore)
      let after ← runEA lp e (receive? client)
      let afterOk ←
        checkText "spent retry: the pong stays recorded for a later unbounded receive" "after"
          after
      let logOk ← checkLog "spent retry: after the later receive" log 1
      pure (firstOk && retryOk && unchangedOk && afterOk && logOk)

/-- The stop-side scenario: a pre-set stop throws the typed cancellation with a pong-free write
log, and a later unbounded receive with fresh unset controls resumes the pong before delivering
the following text with exactly one pong carrying the ping's payload. -/
def runStoppedPong (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match ← makeClient lp e with
  | .error message => do
      reportFailure "stopped pong: the scripted client is built" message
      pure false
  | .ok (client, log) => do
      let controls ← stoppedControls
      let first ← runEA lp e (receiveWith? client controls)
      let cancelOk ←
        checkCancellation "stopped pong: a set stop throws the typed transport cancellation" first
      let logOk ← checkLog "stopped pong" log 0
      let after ← runEA lp e (receive? client)
      let afterOk ←
        checkText "stopped pong: a later receive with fresh controls delivers the text" "after"
          after
      let resumedLogOk ← checkLog "stopped pong: after the later receive" log 1
      pure (cancelOk && logOk && afterOk && resumedLogOk)

end SocketDeferredPongContract

open SocketDeferredPongContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let resumption ← LeanIn.Runtime.withCarrierLoop fun lp => runResumption lp executor
  let spentRetry ← LeanIn.Runtime.withCarrierLoop fun lp => runSpentRetry lp executor
  let stoppedPong ← LeanIn.Runtime.withCarrierLoop fun lp => runStoppedPong lp executor
  LeanIn.Runtime.Io.stop
  if resumption && spentRetry && stoppedPong then do
    IO.println "SocketDeferredPong contract: all assertions passed"
    pure 0
  else do
    IO.println "SocketDeferredPong contract: at least one assertion failed"
    pure 1

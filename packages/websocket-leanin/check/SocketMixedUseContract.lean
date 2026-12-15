/-
  C2: the message-level API and the byte-stream view drain one frame cursor, so interleaved
  reads deliver contiguous, non-duplicated, non-lossy octets and the carrier is touched only for
  the prefetch.

  Actor: the `websocket-leanin` check, as a caller mixing the message-level API (`Client.receive?`)
  and the byte view (`Socket.over`, `Socket.read?`) on one client.

  Boundary: the two public read surfaces draining one frame cursor, observed through the values
  the surfaces return and the scripted carrier's read counter.

  Given: a client over a scripted in-memory takeover link in the package's `failingLink` idiom —
  scripted `read`/`write`/`close` closures, the write closure appending every written `ByteArray`
  to an `IO.Ref (List ByteArray)` log and returning success, the read closure counting its calls —
  whose prefetch carries, as unmasked server frames encoded with the production
  `Http.WebSocket.encodeServer`, a text frame `alpha beta`, a binary frame `gamma delta` (UTF-8),
  a text frame `epsilon`, and a close frame (code 1000, empty reason). The clock is a harness
  clock at a fixed virtual instant, and the write log is cleared after the carrier handoff.

  When: `receive?` → `Socket.over` → `read? 4` → `read? 65536` → `receive?` → `read? 65536`, on
  the one client, in that order.

  Then:
    * the first `receive?` returns exactly `.text "alpha beta"`;
    * the view's `read? 4` returns exactly `gamm` — the split lands at the requested size;
    * the next `read? 65536` returns exactly `a delta`, and the concatenation of the two view reads
      equals the binary message's octets exactly (contiguous, non-duplicated, non-lossy);
    * the second `receive?` returns exactly `.text "epsilon"` — the message surface gets its own
      message intact;
    * the final `read? 65536` returns `none` (the peer's close frame, echoed by the receive path,
      surfaces as ordinary end of stream);
    * the carrier's read counter is unchanged after the prefetch — no second consumption path
      touched the carrier, the retained suffix was served from the view's buffer.

  Why: one shared frame-consumption path keeps mixed message-level and byte-view reads
  contiguous instead of running a second read loop over the carrier.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
      --run check/SocketMixedUseContract.lean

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

namespace SocketMixedUseContract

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

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

def utf8 (text : String) : ByteArray := text.toUTF8

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      s!"<{bytes.size} octets: "
        ++ String.intercalate " " (bytes.toList.map fun byte => toString byte.toNat) ++ ">"

def describeMessage : Except Error (Option Message) → String
  | .error error => s!"error {reprStr error}"
  | .ok none => "end of stream"
  | .ok (some (.text value)) => s!"text {reprStr value}"
  | .ok (some (.binary value)) => s!"binary {describeBytes value}"
  | .ok (some (.close code reason)) => s!"close {reprStr code} {reprStr reason}"

def describeViewRead : Except StreamError (Option ByteArray) → String
  | .error error => s!"error {reprStr error}"
  | .ok none => "end of stream"
  | .ok (some bytes) => s!"bytes {describeBytes bytes}"

def checkMessage (label : String) (expected : Message)
    (outcome : Except Error (Option Message)) : IO Bool :=
  match outcome with
  | .ok (some message) =>
      if message == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected {describeMessage (.ok (some expected))}, got {describeMessage (.ok (some message))}"
        pure false
  | _ => do
      reportFailure label
        s!"expected {describeMessage (.ok (some expected))}, got {describeMessage outcome}"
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

def checkViewEnd (label : String)
    (outcome : Except StreamError (Option ByteArray)) : IO Bool :=
  match outcome with
  | .ok none => do
      IO.println s!"PASS {label}"
      pure true
  | _ => do
      reportFailure label s!"expected end of stream, got {describeViewRead outcome}"
      pure false

def bytesOf : Except StreamError (Option ByteArray) → Option ByteArray
  | .ok (some bytes) => some bytes
  | _ => none

/-! ## Scripted carrier -/

def textAlpha : String := "alpha beta"

def binaryOctets : ByteArray := utf8 "gamma delta"

def textEpsilon : String := "epsilon"

def serverFrame (frame : Http.WebSocket.Frame) : Except String ByteArray :=
  match Http.WebSocket.encodeServer frame with
  | .ok bytes => .ok bytes
  | .error error => .error (reprStr error)

def closeFrameBytes : Except String ByteArray := do
  let frame ←
    match Http.WebSocket.closeFrame (some 1000) "" with
    | .ok frame => pure frame
    | .error error => throw (reprStr error)
  serverFrame frame

def scenarioPrefetch : Except String ByteArray := do
  let alpha ← serverFrame { fin := true, opcode := .text, payload := utf8 textAlpha }
  let gamma ← serverFrame { fin := true, opcode := .binary, payload := binaryOctets }
  let epsilon ← serverFrame { fin := true, opcode := .text, payload := utf8 textEpsilon }
  let closeFrame ← closeFrameBytes
  pure (alpha ++ gamma ++ epsilon ++ closeFrame)

/-- The fixed `HTTP/1.1 101` head the scripted carrier answers with, before the prefetched frames. -/
def switchingHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

def upgradeRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

/-- A scripted carrier `Link`: its first read answers the upgrade with the head plus the
prefetched frames, later reads report a clean end of input, every read increments the carrier
read counter, every write is appended to the write log and succeeds, and close succeeds. -/
def scriptedLink (reads : IO.Ref Nat) (response : ByteArray) (log : IO.Ref (List ByteArray)) :
    IO TransportLeanin.Link := do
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
the carrier. The handshake request write is not a frame, so the log is cleared once the carrier
is taken over; the read counter is returned so the scenario can observe whether any later
operation reads the carrier. -/
def startScriptedTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (frames : ByteArray) :
    IO (Except String
      (TransportLeanin.Takeover × IO.Ref (List ByteArray) × IO.Ref Nat)) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/mixed-use" }
  match upgradeRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let log ← IO.mkRef ([] : List ByteArray)
      let reads ← IO.mkRef (0 : Nat)
      let headBytes := utf8 switchingHead
      let response := ByteArray.mk (headBytes.toList ++ frames.toList).toArray
      let link ← scriptedLink reads response log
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
                  pure (.ok (takeover, log, reads))

def makeClient (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) :
    IO (Except String (Client × IO.Ref (List ByteArray) × IO.Ref Nat × Nat)) := do
  match scenarioPrefetch with
  | .error message => pure (.error message)
  | .ok frames =>
      match ← startScriptedTakeover lp e frames with
      | .error message => pure (.error message)
      | .ok (takeover, log, reads) =>
          match ← runEA lp e (InternalTesting.clientFromTakeover takeover ({} : Config)) with
          | .error error => pure (.error (reprStr error))
          | .ok client => do
              let readsAfterPrefetch ← reads.get
              pure (.ok (client, log, reads, readsAfterPrefetch))

/-! ## Scenario -/

/-- Mixed message-level and view reads on one client drain the same cursor: the message surface
gets its own message intact, the view splits the binary message at the requested size and serves
the retained suffix from its buffer, the next message is intact, the peer close is ordinary end
of stream, and no operation after the prefetch reads the carrier again. -/
def runScenario (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match ← makeClient lp e with
  | .error message => do
      reportFailure "mixed use: the scripted client is built" message
      pure false
  | .ok (client, _log, reads, readsAfterPrefetch) => do
      let firstMessage ← runEA lp e (receive? client)
      let firstOk ←
        checkMessage "the first receive? returns the text alpha beta"
          (.text textAlpha) firstMessage
      let sock ← BaseIO.toIO (Socket.over client)
      let firstRead ← runStreamEA lp e (Socket.read? sock 4)
      let firstReadOk ←
        checkViewBytes "the view read? 4 returns exactly gamm" (utf8 "gamm") firstRead
      let secondRead ← runStreamEA lp e (Socket.read? sock 65536)
      let secondReadOk ←
        checkViewBytes "the next view read? 65536 returns exactly a delta" (utf8 "a delta")
          secondRead
      let concatMatches :=
        match bytesOf firstRead, bytesOf secondRead with
        | some a, some b => (a ++ b) == binaryOctets
        | _, _ => false
      let concatOk ←
        checkTrue
          "the two view reads concatenate to the binary message octets exactly"
          concatMatches
      let secondMessage ← runEA lp e (receive? client)
      let secondMessageOk ←
        checkMessage "the second receive? returns the text epsilon"
          (.text textEpsilon) secondMessage
      let finalRead ← runStreamEA lp e (Socket.read? sock 65536)
      let finalOk ←
        checkViewEnd "the final view read? 65536 returns none at the peer close" finalRead
      let readsAfter ← reads.get
      let carrierOk ←
        checkTrue
          "the carrier read counter is unchanged after the prefetch"
          (readsAfter == readsAfterPrefetch)
      pure (firstOk && firstReadOk && secondReadOk && concatOk && secondMessageOk
        && finalOk && carrierOk)

end SocketMixedUseContract

open SocketMixedUseContract

def main : IO UInt32 := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let ok ← LeanIn.Runtime.withCarrierLoop fun lp => runScenario lp executor
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "SocketMixedUse contract: all assertions passed"
    pure 0
  else do
    IO.println "SocketMixedUse contract: at least one assertion failed"
    pure 1

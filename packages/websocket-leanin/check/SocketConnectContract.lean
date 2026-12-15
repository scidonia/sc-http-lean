/-
  C5: the upgrade stays hidden in `Socket.connect`, which performs the HTTP upgrade internally
  and returns the connected byte-stream view.

  Actor: the `websocket-leanin` check, as a caller of `WebSocketLeanin.Socket.connect` alone — the
  scenario calls no message-level entry point anywhere.

  Boundary: `Socket.connect` over a real loopback peer — the whole upgrade-to-view path — observed
  through the view's operations and the peer's own report rows.

  Given: the package's loopback peer binary, existing `valid` mode, driven through the package's
  `withPeer` idiom with unscripted controls over an unadvanced harness clock, and the message-level
  `Config` the battery uses.

  When: `Socket.connect` to the peer's `/chat`; then through the view only: `read? 65536`, `write`
  (UTF-8 `view-written`), `Socket.close`.

  Then:
    * `connect` returns the view on the `StreamError` channel with no upgrade step, head, or
      takeover surface touched;
    * the read returns exactly the peer's prefetched message octets (`prefetched`) — one read,
      message boundary invisible;
    * the write returns the buffer's size (all-or-error);
    * the view's `close` completes the close handshake;
    * the peer reports the released carrier (`CLOSED` row) — both ends of the exchange bound to
      their own observation.

  Why: callers of the socket view must not have to drive or observe the WebSocket upgrade
  themselves; `connect` hides it and hands back an ordinary connected stream.

  Run from the package directory after building the library and compiling the peer:
    cc -O2 -std=c11 -Wall -Wextra -o /tmp/websocket-leanin-peer peer/peer.c -lssl -lcrypto
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
      --run check/SocketConnectContract.lean /tmp/websocket-leanin-peer

  The plain `lake env lean --run` shape fails before the check starts for this package with the
  missing native implementation of `LeanIn.Runtime.AtomicUInt64.new`; the loader flags above
  supply the already-built LeanIn libraries the interpreter needs.
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io

open WebSocketLeanin

namespace SocketConnectContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runStreamEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync StreamError α) : IO (Except StreamError α) :=
  LeanIn.Runtime.runOn lp e program

def utf8 (text : String) : ByteArray := text.toUTF8

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

def describeStreamError : StreamError → String
  | .connect message => s!"connect {reprStr message}"
  | .dns message => s!"dns {reprStr message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io {reprStr message}"
  | .protocol message => s!"protocol {reprStr message}"
  | .messageLimit bound => s!"messageLimit {bound}"
  | .fragmentLimit bound => s!"fragmentLimit {bound}"
  | .transport cause => s!"transport {reprStr cause}"

def checkReadBytes (label : String) (expected : ByteArray)
    (outcome : Except StreamError (Option ByteArray)) : IO Bool :=
  match outcome with
  | .ok (some bytes) =>
      if bytes == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected {expected.size} octets, got {bytes.size} octets"
        pure false
  | .error error => do
      reportFailure label s!"the read ended as {describeStreamError error}"
      pure false
  | .ok none => do
      reportFailure label "the read reported end of stream instead of bytes"
      pure false

def checkWriteCount (label : String) (expected : Nat)
    (outcome : Except StreamError Nat) : IO Bool :=
  match outcome with
  | .ok count =>
      if count == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label s!"expected {expected}, got {count}"
        pure false
  | .error error => do
      reportFailure label s!"the write ended as {describeStreamError error}"
      pure false

def checkCompleted (label : String) (outcome : Except StreamError Unit) : IO Bool :=
  match outcome with
  | .ok () => do
      IO.println s!"PASS {label}"
      pure true
  | .error error => do
      reportFailure label s!"the operation ended as {describeStreamError error}"
      pure false

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  /-- Read the next trimmed line the peer printed. -/
  nextLine : IO String
  /-- Kill and reap the peer; idempotent. -/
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

def startPeer (executable mode : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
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

def withPeer (executable mode : String) (body : Peer → IO Bool) : IO Bool := do
  try
    let peer ← startPeer executable mode
    let result ←
      try body peer
      catch error => do
        reportFailure s!"peer {mode}" (toString error)
        pure false
    peer.stop
    pure result
  catch error => do
    reportFailure s!"peer {mode}" (toString error)
    pure false

/-! ## Scenario -/

def wsConfig : Config := { maxMessageBytes := 1048576, maxMessageFragments := 65536 }

def wsUrl (port : Nat) (path : String) : String :=
  s!"ws://127.0.0.1:{port}{path}"

def runScenario (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable "valid" fun peer => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let controls ← TransportLeanin.Controls.withoutStop hooks (LeanIn.Runtime.HarnessClock.clock hc)
    match ← runStreamEA lp e
        (Socket.connect wsConfig (wsUrl peer.port "/chat") controls) with
    | .error error => do
        reportFailure "connect returns the view on the StreamError channel"
          (describeStreamError error)
        pure false
    | .ok sock => do
        IO.println "PASS connect returns the view on the StreamError channel"
        -- The peer prints its HEAD report row before the 101; drain it so the next row is the
        -- peer's own post-close report.
        let _headRow ← peer.nextLine
        let readOutcome ← runStreamEA lp e (Socket.read? sock 65536)
        let readOk ←
          checkReadBytes "the view read? 65536 returns exactly prefetched" (utf8 "prefetched")
            readOutcome
        let sent := utf8 "view-written"
        let writeOutcome ← runStreamEA lp e (Socket.write sock sent)
        let writeOk ←
          checkWriteCount "the view write returns the buffer's size" sent.size writeOutcome
        let closeOutcome ← runStreamEA lp e (Socket.close sock)
        let closeOk ←
          checkCompleted "the view close completes the close handshake" closeOutcome
        let line ← peer.nextLine
        let lineOk ←
          checkEq "the peer reports the released carrier" "CLOSED" line
        pure (readOk && writeOk && closeOk && lineOk)

end SocketConnectContract

open SocketConnectContract

def main (args : List String) : IO UInt32 := do
  match args with
  | executable :: _ => do
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let ok ← LeanIn.Runtime.withCarrierLoop fun lp => runScenario lp executor executable
      LeanIn.Runtime.Io.stop
      if ok then do
        IO.println "SocketConnect contract: all assertions passed"
        pure 0
      else do
        IO.println "SocketConnect contract: at least one assertion failed"
        pure 1
  | [] => do
      IO.println
        "FAIL artifacts: pass the loopback peer executable as the first argument"
      IO.println
        "     build it with: cc -O2 -std=c11 -Wall -Wextra -o /tmp/websocket-leanin-peer peer/peer.c -lssl -lcrypto"
      pure 1

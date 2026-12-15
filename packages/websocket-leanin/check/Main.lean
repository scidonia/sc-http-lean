/-
  Behavior checks for the `WebSocketLeanin` public API.

  Actor: a caller of the package holding the package's `Config` and the carrier's
  `TransportLeanin.Controls`. Boundary: the public `connect` / `sendText` / `sendBinary` /
  `receive?` / `close` surface, exercised against the package-local loopback peer over `127.0.0.1`
  and, for `wss`, the same peer behind the shared `Tls.Session` with the trusted test certificate.

  The peer binds only loopback, prints the exact request head it received, computes the accept
  value from the client's key, and refuses a head whose `Upgrade` or `Connection` field is not the
  upgrade the request promises. Every request-head assertion is therefore bound to the bytes the
  peer actually received, not to a retyped expectation in the check.

  The cases:
  * the valid handshake consumes the prefetched first text frame without another peer write, and
    the peer observes exactly one `Connection: Upgrade`;
  * text and binary messages echo through fragmented replies, including a UTF-8 code point split
    across two fragments;
  * a fragmented message past `maxMessageFragments`, counted including empty continuations, is a
    typed `.fragmentLimit` and closes the carrier, while a message at exactly the fragment and
    byte bounds reassembles into the peer's deterministic byte sequence;
  * a final continuation whose header alone exceeds the fragment count is refused with the exact
    `.fragmentLimit` before its announced payload is read, with the peer half-closing after the
    header so a client that waits for the payload sees end of input inside the message instead;
  * an initial empty text frame followed by three empty continuations is judged by that same
    count: against a three-fragment bound the four data frames are exactly `.fragmentLimit 3`,
    and against a four-fragment bound the same frames complete as the empty text message; both
    release the peer's carrier;
  * data frames during the close handshake are still bounded: five data frames against a
    four-fragment bound is `.fragmentLimit 4`, and five cumulative payload octets in two frames
    that individually fit a four-octet bound is `.messageLimit 4`;
  * a fragmented text message whose joined octets are invalid UTF-8, sent while the client waits
    for the peer's answering close, is a typed protocol failure and releases the carrier;
  * one 4096-octet binary frame read over TLS with `recvChunkSize := 1` arrives exactly and
    releases the peer, exercising many small reads without a timing bound;
  * 48 complete frames leave the peer in one write with the 101 response and arrive through
    consecutive receives with their exact text and binary values, in order;
  * an incoming ping is answered with a matching pong before the peer's later text arrives;
  * a peer close is echoed once and releases the carrier;
  * a peer close whose reply cannot be written is a typed transport write failure, not a close
    message;
  * a taken-over carrier whose read fails, and a peer close whose answering write fails with the
    close already prefetched, are each the exact typed transport failure and release the carrier
    exactly once;
  * a bad accept, invalid assembled UTF-8, and an oversized announced message are typed and close
    the carrier;
  * an HTTP/1.0 `101` carrying otherwise valid handshake fields is a typed protocol refusal that
    releases the carrier, while the valid HTTP/1.1 handshake case is its acceptance control;
  * a deadline on a parked read is the engine's typed deadline and closes the carrier;
  * a stop signalled before the receive is the engine's typed cancellation and closes the carrier;
  * a second concurrent receive refuses with `.busy` while the first completes and the carrier
    stays open for a later exchange;
  * a truncated carrier is a typed transport failure and closes the carrier;
  * a `wss` exchange over the trusted local certificate sends and receives text;
  * the socket view reads a peer's 16384-octet stream as four 4096-octet chunks through a
    `BufReader`, across a split frame and a message boundary, and releases the carrier;
  * socket-view writes through threshold-0 and buffered `BufferedWriter`s reach the peer as
    binary data messages it reassembles and validates against the global deterministic pattern,
    flush draining them, with the four expected message lengths in order;
  * an incoming ping is answered inside the socket view, the peer observes the pong, and the
    ping's payload never surfaces as read bytes;
  * a peer close is the ordinary end of stream at the socket view, a carrier that ends inside a
    message is the typed transport failure, and invalid UTF-8 is the typed protocol refusal;
  * a socket-view close performs the close handshake, a repeated close is an idempotent success,
    and a read after this side's close is the typed `.closed` refusal;
  * the socket view's four-read 16384-octet assembly and a buffered write/read echo pass over
    the `wss` route.

  Only the deadline case uses real time; its bound is 100 ms, and the whole check is run under a
  10-second process ceiling so a regression that parks the read fails that run rather than
  hanging it. The stop case is deterministic: the stop token is set after the handshake and
  before the receive, so the carrier read observes it after it parks. The socket-view cases are
  deterministic and add no sleep or wall-time assertion; `socket-write` moves about 3 MiB over
  loopback as throughput, not a time-based bound.

  Run from the package directory, with the peer executable built first:
    cc -O2 -std=c11 -Wall -Wextra -o /tmp/websocket-leanin-peer peer/peer.c -lssl -lcrypto
    nix develop "path:<repository-root>" -c bash -c \
      'timeout --kill-after=1s 10s lake exe websocket-leanin-check /tmp/websocket-leanin-peer'

  `WEBSOCKET_LEANIN_CASE`, when set, names exactly one case to run; an unset variable runs every
  case, and any other value is refused with the supported names rather than passing with nothing
  run.

  The TLS certificate directory is found from `WEBSOCKET_LEANIN_CERTIFICATES`, the second
  argument, or the tracked `transport-leanin/peer/fixtures` tree; when it is not found the `wss`
  case fails rather than silently disappearing.
-/
import WebSocketLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Net.BufReader
import LeanIn.Net.BufWriter
import Std.Sync.Mutex

open WebSocketLeanin

namespace WebSocketLeaninCheck

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : EA α) : IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

/-- Run one carrier computation, keeping its own `TransportLeanin.Error` channel rather than the
WebSocket layer's. -/
def runTransportEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : TransportLeanin.EA α) :
    IO (Except TransportLeanin.Error α) :=
  LeanIn.Runtime.runOn lp e program

def utf8 (text : String) : ByteArray := text.toUTF8

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      s!"<{bytes.size} octets: "
        ++ String.intercalate " " (bytes.toList.map fun byte => toString byte.toNat) ++ ">"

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

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

def checkCompleted (label : String) (outcome : Except Error Unit) : IO Bool :=
  match outcome with
  | .ok () => do
      IO.println s!"PASS {label}"
      pure true
  | .error error => do
      reportFailure label s!"the operation ended as {reprStr error}"
      pure false

def describeMessage : Option Message → String
  | none => "end of stream"
  | some (.text value) => s!"text {reprStr value}"
  | some (.binary value) => s!"binary {describeBytes value}"
  | some (.close code reason) => s!"close {reprStr code} {reprStr reason}"

def checkMessage (label : String) (expected : Option Message)
    (actual : Except Error (Option Message)) : IO Bool :=
  match actual with
  | .ok message =>
      if message == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label s!"expected {describeMessage expected}, got {describeMessage message}"
        pure false
  | .error error => do
      reportFailure label s!"the receive ended as {reprStr error}"
      pure false

/-! ## Socket-view observations -/

def runStreamEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync StreamError α) : IO (Except StreamError α) :=
  LeanIn.Runtime.runOn lp e program

def runWriterEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync (LeanIn.Net.WriterError StreamError) α) :
    IO (Except (LeanIn.Net.WriterError StreamError) α) :=
  LeanIn.Runtime.runOn lp e program

def describeStreamError (error : StreamError) : String :=
  StreamError.toString error

def describeViewRead (outcome : Except StreamError (Option ByteArray)) : String :=
  match outcome with
  | .ok none => "end of stream"
  | .ok (some bytes) => s!"bytes {describeBytes bytes}"
  | .error error => describeStreamError error

def describeWriterError : LeanIn.Net.WriterError StreamError → String
  | .stream error => s!"stream ({describeStreamError error})"
  | .noProgress => "noProgress"
  | .closed => "closed"
  | .busy => "busy"

def checkViewReadBytes (label : String) (expected : ByteArray)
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
  | .ok none => do
      reportFailure label "the read reported end of stream instead of bytes"
      pure false
  | .error error => do
      reportFailure label s!"the read ended as {describeStreamError error}"
      pure false

def checkViewCompleted (label : String) (outcome : Except StreamError Unit) : IO Bool :=
  match outcome with
  | .ok () => do
      IO.println s!"PASS {label}"
      pure true
  | .error error => do
      reportFailure label s!"the operation ended as {describeStreamError error}"
      pure false

def checkWriterWriteCount (label : String) (expected : Nat)
    (outcome : Except (LeanIn.Net.WriterError StreamError) Nat) : IO Bool :=
  match outcome with
  | .ok count =>
      if count == expected then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label s!"expected {expected}, got {count}"
        pure false
  | .error error => do
      reportFailure label s!"the buffered write ended as {describeWriterError error}"
      pure false

def checkWriterFlush (label : String)
    (outcome : Except (LeanIn.Net.WriterError StreamError) Unit) : IO Bool :=
  match outcome with
  | .ok () => do
      IO.println s!"PASS {label}"
      pure true
  | .error error => do
      reportFailure label s!"the buffered flush ended as {describeWriterError error}"
      pure false

/-! ## Controls -/

def neverSetStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell, token }

def controls (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) : IO TransportLeanin.Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  pure {
    hooks := hooks
    clock := LeanIn.Runtime.Clock.live hooks
    stop := stop
    readDeadline := deadline }

def unscriptedControls : IO TransportLeanin.Controls := do
  controls (← neverSetStop) none

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  /-- Read the next trimmed line the peer printed. -/
  nextLine : IO String
  /-- Release a mode's standard-input barrier. -/
  release : IO Unit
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

def startPeer (executable mode : String) (tls : Option (String × String)) : IO Peer := do
  let extra : Array String :=
    match tls with
    | none => #[]
    | some (cert, key) => #["--cert", cert, "--key", key]
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode] ++ extra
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
      let release : IO Unit := do
        try
          child.stdin.putStr "release\n"
          child.stdin.flush
        catch _ => pure ()
      let stop : IO Unit := do
        let first ← stopped.modifyGet fun already => (already, true)
        unless first do
          try child.kill catch _ => pure ()
          try
            let _ ← child.wait
            pure ()
          catch _ => pure ()
      pure { port, nextLine, release, stop }
  | none => do
      try child.kill catch _ => pure ()
      throw (IO.userError s!"the peer printed {reprStr text} instead of a port line")

def withPeer (executable mode : String) (tls : Option (String × String))
    (body : Peer → IO Bool) : IO Bool := do
  try
    let peer ← startPeer executable mode tls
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

/-! ## Request-head observation -/

def hexValue? (character : Char) : Option UInt8 :=
  let value := character.toNat
  if 48 ≤ value && value ≤ 57 then
    some (UInt8.ofNat (value - 48))
  else if 97 ≤ value && value ≤ 102 then
    some (UInt8.ofNat (value - 87))
  else if 65 ≤ value && value ≤ 70 then
    some (UInt8.ofNat (value - 55))
  else
    none

def decodeHex (text : String) : Option ByteArray :=
  let rec go (characters : List Char) (bytes : ByteArray) : Option ByteArray :=
    match characters with
    | [] => some bytes
    | high :: low :: rest => do
        let high ← hexValue? high
        let low ← hexValue? low
        go rest (bytes.push (high * 16 + low))
    | _ => none
  go text.toList ByteArray.empty

def headFieldValues (head : ByteArray) (name : String) : List String :=
  let text := String.fromUTF8? head |>.getD ""
  (text.splitOn "\r\n").filterMap fun line =>
    match line.splitOn ":" with
    | field :: value :: rest =>
        if field.trimAscii.toString.toLower == name.toLower then
          some (String.intercalate ":" (value :: rest)).trimAscii.toString
        else
          none
    | _ => none

/-- Read the peer's `HEAD <hex>` row and bind the actual request head to the upgrade rendering. -/
def checkPeerHead (peer : Peer) (path : String) : IO Bool := do
  let line ← peer.nextLine
  if !line.startsWith "HEAD " then do
    reportFailure "peer request head"
      s!"the peer printed {reprStr line} instead of a HEAD row"
    pure false
  else
    match decodeHex (line.drop 5).toString with
    | none => do
        reportFailure "peer request head" "the HEAD row is not hexadecimal"
        pure false
    | some head => do
        let firstLine := (String.fromUTF8? head |>.getD "").splitOn "\r\n" |>.head?.getD ""
        let a ← checkTrue "peer request head: the request line is the websocket GET"
          (firstLine == s!"GET {path} HTTP/1.1")
        let b ← checkEq "peer request head: exactly one Connection field" 1
          (headFieldValues head "connection").length
        let c ← checkEq "peer request head: the Connection field is Upgrade"
          ["Upgrade"] (headFieldValues head "connection")
        let d ← checkEq "peer request head: the Upgrade field names websocket"
          ["websocket"] (headFieldValues head "upgrade")
        pure (a && b && c && d)

/-! ## Cases -/

def wsUrl (port : Nat) (path : String) : String :=
  s!"ws://127.0.0.1:{port}{path}"

def wssUrl (port : Nat) (path : String) : String :=
  s!"wss://localhost:{port}{path}"

def wsConfig (maxMessageBytes : Nat := 1048576)
    (maxMessageFragments : Nat := 65536) : Config :=
  { maxMessageBytes, maxMessageFragments }

def checkValid (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "valid" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/chat") controls) with
    | .error error => do
        reportFailure "valid upgrade: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/chat"
        let message ← runEA lp e (receive? client)
        let messageOk ← checkMessage
          "the prefetched first frame is consumed without another peer write"
          (some (.text "prefetched")) message
        let closed ← runEA lp e (close client)
        let closeOk ← checkCompleted
          "close waits for the peer's close and releases the carrier" closed
        let line ← peer.nextLine
        let lineOk ← checkEq "the peer observes the released carrier" "CLOSED" line
        pure (head && messageOk && closeOk && lineOk)

def checkEcho (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "echo" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/echo") controls) with
    | .error error => do
        reportFailure "echo exchange: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/echo"
        let textSent ← runEA lp e (sendText client "hello")
        let textSentOk ← checkCompleted "a text message is written" textSent
        let text ← runEA lp e (receive? client)
        let textOk ← checkMessage "the masked text echo arrives" (some (.text "hello")) text
        let binary := ByteArray.mk #[0x00, 0xFF, 0x7F]
        let binarySent ← runEA lp e (sendBinary client binary)
        let binarySentOk ← checkCompleted "a binary message is written" binarySent
        let binaryReceived ← runEA lp e (receive? client)
        let binaryOk ← checkMessage "the masked binary echo arrives"
          (some (.binary binary)) binaryReceived
        let closed ← runEA lp e (close client)
        let closeOk ← checkCompleted "the echo carrier closes" closed
        let line ← peer.nextLine
        let lineOk ← checkEq "the echo peer observes the release" "CLOSED" line
        pure (head && textSentOk && textOk && binarySentOk && binaryOk && closeOk && lineOk)

def checkFragmentedUtf8 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "echo" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/fragments") controls) with
    | .error error => do
        reportFailure "fragmented UTF-8: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/fragments"
        let sent ← runEA lp e (sendText client "é")
        let sentOk ← checkCompleted "a text message is written" sent
        let received ← runEA lp e (receive? client)
        let receivedOk ← checkMessage
          "a UTF-8 code point split across fragments is reassembled before validation"
          (some (.text "é")) received
        let closed ← runEA lp e (close client)
        let closeOk ← checkCompleted "the fragmented carrier closes" closed
        let line ← peer.nextLine
        let lineOk ← checkEq "the fragmented peer observes the release" "CLOSED" line
        pure (head && sentOk && receivedOk && closeOk && lineOk)

/-- The deterministic sequence the `many-fragments` peer sends, one octet per fragment. -/
def manyFragmentsPayload : ByteArray :=
  ByteArray.mk ((List.range 16384).toArray.map fun index =>
    UInt8.ofNat (index % 256))

/-- A message split into one initial frame and eight empty continuations exceeds a four-fragment
bound even though the collected payload is two bytes. The failure must be the exact typed
`.fragmentLimit 4` rather than a bound on the payload, and the carrier must be released. -/
def checkFragmentLimit (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "fragment-limit" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e
      (connect (wsConfig 1048576 4) (wsUrl peer.port "/fragment-limit") controls) with
    | .error error => do
        reportFailure "fragment limit: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/fragment-limit"
        let received ← runEA lp e (receive? client)
        let typed ←
          match received with
          | .error error =>
              match error with
              | .fragmentLimit 4 => do
                  checkTrue
                    "a fragmented message past the fragment bound is typed .fragmentLimit 4"
                    error.isFragmentLimit
              | other => do
                  reportFailure
                    "a fragmented message past the fragment bound is typed .fragmentLimit 4"
                    s!"got {reprStr other}"
                  pure false
          | .ok message => do
              reportFailure
                "a fragmented message past the fragment bound is typed .fragmentLimit 4"
                s!"a message arrived: {describeMessage message}"
              pure false
        -- A refused receive has already released the carrier; a message wrongly accepted above
        -- still needs a close so the peer's script can finish.
        let _ ← runEA lp e (close client)
        let line ← peer.nextLine
        let lineOk ← checkEq "the fragment-limit carrier is released" "CLOSED" line
        pure (head && typed && lineOk)

/-- A binary message at exactly the configured frame count and byte bound is not refused: all
16384 one-byte fragments reassemble into the peer's deterministic sequence. -/
def checkManyFragments (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "many-fragments" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e
      (connect (wsConfig 16384 16384) (wsUrl peer.port "/many-fragments") controls) with
    | .error error => do
        reportFailure "many fragments: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/many-fragments"
        let received ← runEA lp e (receive? client)
        let receivedOk ← checkMessage
          "a message at the fragment and byte bounds reassembles byte for byte"
          (some (.binary manyFragmentsPayload)) received
        let closed ← runEA lp e (close client)
        let closeOk ← checkCompleted "the many-fragments carrier closes" closed
        let line ← peer.nextLine
        let lineOk ← checkEq "the many-fragments peer observes the release" "CLOSED" line
        pure (head && receivedOk && closeOk && lineOk)

/-- A final continuation whose header announces one payload byte arrives after one accepted
non-final fragment, against a one-fragment bound. The peer sends the header and half-closes its
write side without the payload, so only a count judged from the header can refuse it; waiting for
the payload instead ends the carrier inside the message with a transport failure. The receive must
report exactly `.fragmentLimit 1` and the peer must observe the carrier's release. -/
def checkFragmentHeaderLimit (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "fragment-header-limit" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e
      (connect (wsConfig 1048576 1) (wsUrl peer.port "/fragment-header-limit") controls) with
    | .error error => do
        reportFailure "fragment header limit: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/fragment-header-limit"
        let received ← runEA lp e (receive? client)
        let typed ←
          match received with
          | .error (.fragmentLimit 1) => do
              IO.println
                "PASS a continuation header past the fragment bound is typed .fragmentLimit 1"
              pure true
          | .error error => do
              reportFailure
                "a continuation header past the fragment bound is typed .fragmentLimit 1"
                s!"got {reprStr error}"
              pure false
          | .ok message => do
              reportFailure
                "a continuation header past the fragment bound is typed .fragmentLimit 1"
                s!"a message arrived: {describeMessage message}"
              pure false
        -- A refused receive has already released the carrier; a receive that wrongly completed
        -- still needs a close so the peer's half-closed script can finish.
        let _ ← runEA lp e (close client)
        let line ← peer.nextLine
        let lineOk ← checkEq "the fragment-header carrier is released" "CLOSED" line
        pure (head && typed && lineOk)

/-- The `empty-fragments` peer sends an initial non-final empty text frame and three empty
continuations, the last final. Against a three-fragment bound the fourth data frame is past the
bound, so the receive must be exactly `.fragmentLimit 3` even though no payload octet arrived,
and the refusal must release the carrier. -/
def checkEmptyFragmentOver (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "empty-fragments" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e
      (connect (wsConfig 1048576 3) (wsUrl peer.port "/empty-fragment-over") controls) with
    | .error error => do
        reportFailure "empty fragment over: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/empty-fragment-over"
        let received ← runEA lp e (receive? client)
        let typed ←
          match received with
          | .error (.fragmentLimit 3) => do
              IO.println
                "PASS empty fragments past the fragment bound are typed .fragmentLimit 3"
              pure true
          | .error error => do
              reportFailure
                "empty fragments past the fragment bound are typed .fragmentLimit 3"
                s!"got {reprStr error}"
              pure false
          | .ok message => do
              reportFailure
                "empty fragments past the fragment bound are typed .fragmentLimit 3"
                s!"a message arrived: {describeMessage message}"
              pure false
        -- A refused receive has already released the carrier; a message wrongly accepted above
        -- still needs a close so the peer's script can finish.
        let _ ← runEA lp e (close client)
        let line ← peer.nextLine
        let lineOk ← checkEq "the empty-fragment-over carrier is released" "CLOSED" line
        pure (head && typed && lineOk)

/-- The same four frames against a four-fragment bound sit exactly at the count, so they are not
refused: the empty message they encode must complete as `.text ""`, and the carrier must still
close cleanly and release the peer. -/
def checkEmptyFragmentAtBound (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "empty-fragments" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e
      (connect (wsConfig 1048576 4) (wsUrl peer.port "/empty-fragment-at-bound") controls) with
    | .error error => do
        reportFailure "empty fragment at bound: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/empty-fragment-at-bound"
        let received ← runEA lp e (receive? client)
        let messageOk ← checkMessage
          "empty fragments at the fragment bound complete as the empty text message"
          (some (.text "")) received
        let closed ← runEA lp e (close client)
        let closeOk ← checkCompleted "the empty-fragment-at-bound carrier closes" closed
        let line ← peer.nextLine
        let lineOk ← checkEq "the empty-fragment-at-bound peer observes the release" "CLOSED" line
        pure (head && messageOk && closeOk && lineOk)

/-- The peer answers the client's close with one non-final text frame and four empty
continuations, five data frames against a four-fragment bound, then its close response. The
close wait must count the frames it consumes and fail exactly `.fragmentLimit 4`, releasing the
carrier; ignoring them and completing the close is the defect this pins. -/
def checkCloseFragmentLimit (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "close-fragment-limit" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e
      (connect (wsConfig 1048576 4) (wsUrl peer.port "/close-fragment-limit") controls) with
    | .error error => do
        reportFailure "close fragment limit: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/close-fragment-limit"
        let closed ← runEA lp e (close client)
        let typed ←
          match closed with
          | .error (.fragmentLimit 4) => do
              IO.println
                "PASS data frames during close are counted against the fragment bound with .fragmentLimit 4"
              pure true
          | .error error => do
              reportFailure
                "data frames during close are counted against the fragment bound with .fragmentLimit 4"
                s!"got {reprStr error}"
              pure false
          | .ok () => do
              reportFailure
                "data frames during close are counted against the fragment bound with .fragmentLimit 4"
                "the close completed successfully"
              pure false
        let line ← peer.nextLine
        let lineOk ← checkEq "the close-fragment-limit peer observes the release" "CLOSED" line
        pure (head && typed && lineOk)

/-- The peer answers the client's close with a valid fragmented text message of five cumulative
payload octets in two frames of two and three octets, then its close response, against a
four-octet message bound. Each frame individually fits, so only cumulative byte accounting during
the close wait can refuse it with exactly `.messageLimit 4`, exhausting the carrier's release. -/
def checkCloseByteLimit (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "close-byte-limit" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e
      (connect (wsConfig 4 65536) (wsUrl peer.port "/close-byte-limit") controls) with
    | .error error => do
        reportFailure "close byte limit: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/close-byte-limit"
        let closed ← runEA lp e (close client)
        let typed ←
          match closed with
          | .error (.messageLimit 4) => do
              IO.println
                "PASS cumulative payload during close is bounded with .messageLimit 4"
              pure true
          | .error error => do
              reportFailure
                "cumulative payload during close is bounded with .messageLimit 4"
                s!"got {reprStr error}"
              pure false
          | .ok () => do
              reportFailure
                "cumulative payload during close is bounded with .messageLimit 4"
                "the close completed successfully"
              pure false
        let line ← peer.nextLine
        let lineOk ← checkEq "the close-byte-limit peer observes the release" "CLOSED" line
        pure (head && typed && lineOk)

/-- The peer answers the client's close with a fragmented text message whose joined octets are
invalid UTF-8, then its close response in the same write. The close wait must validate the
reassembled text and refuse it as a typed protocol failure, releasing the carrier; accepting the
message and completing the close is the defect this pins. -/
def checkCloseInvalidUtf8 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "close-invalid-utf8" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e
      (connect (wsConfig) (wsUrl peer.port "/close-invalid-utf8") controls) with
    | .error error => do
        reportFailure "close invalid UTF-8: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/close-invalid-utf8"
        let closed ← runEA lp e (close client)
        let typed ←
          match closed with
          | .error error => do
              checkTrue
                "invalid UTF-8 in a fragmented text message during close is a typed protocol failure"
                error.isProtocol
          | .ok () => do
              reportFailure
                "invalid UTF-8 in a fragmented text message during close is a typed protocol failure"
                "the close completed successfully"
              pure false
        let line ← peer.nextLine
        let lineOk ← checkEq "the close-invalid-utf8 peer observes the release" "CLOSED" line
        pure (head && typed && lineOk)

/-- The deterministic sequence the `many-small-reads` peer sends, one octet each. -/
def manySmallReadsPayload : ByteArray :=
  ByteArray.mk ((List.range 4096).toArray.map fun index =>
    UInt8.ofNat (index % 256))

/-- One 4096-octet binary frame arrives over the loopback TLS carrier while the transport asks
the session for one plaintext octet per read. The message must reassemble exactly and the peer
must observe the release. This pins the linear accumulation path without a timing threshold; the
whole check still runs under the command's process ceiling. -/
def checkManySmallReads (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  let cert := certsDir ++ "/server.crt"
  let key := certsDir ++ "/server.key"
  let ca := certsDir ++ "/ca.crt"
  withPeer executable "many-small-reads" (some (cert, key)) fun peer => do
    let controls ← unscriptedControls
    let config : Config :=
      { transport :=
          { caFile := some ca
            connectTimeout := Std.Time.Millisecond.Offset.ofNat 10000
            recvChunkSize := 1 }
        maxMessageBytes := 1048576 }
    match ← runEA lp e (connect config (wssUrl peer.port "/many-small-reads") controls) with
    | .error error => do
        reportFailure "many small reads: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/many-small-reads"
        let received ← runEA lp e (receive? client)
        let payloadOk ← checkMessage
          "a 4096-octet message read one TLS octet at a time reassembles exactly"
          (some (.binary manySmallReadsPayload)) received
        let closed ← runEA lp e (close client)
        let closeOk ← checkCompleted "the many-small-reads carrier closes" closed
        let line ← peer.nextLine
        let lineOk ← checkEq "the many-small-reads peer observes the release" "CLOSED" line
        pure (head && payloadOk && closeOk && lineOk)

/-- The 48 frames the `coalesced-frames` peer writes in one combined write: text `text-<i>` for
even indices and a three-octet binary frame {i mod 256, (i + 1) mod 256, 0x5A} for odd ones. -/
def coalescedFrameMessages : List Message :=
  (List.range 48).map fun index =>
    if index % 2 == 0 then
      .text s!"text-{index}"
    else
      .binary (ByteArray.mk #[UInt8.ofNat (index % 256),
                             UInt8.ofNat ((index + 1) % 256), 0x5A])

/-- The peer writes the 101 and 48 complete frames in one call, so the client's first read after
the head may carry many frames. Each receive must return the next frame's exact value in the
peer's order, with no frame dropped or repeated, and the close must still release the carrier. -/
def checkCoalescedFrames (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "coalesced-frames" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/coalesced") controls) with
    | .error error => do
        reportFailure "coalesced frames: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/coalesced"
        let mut messagesOk := true
        let mut index := 0
        for expected in coalescedFrameMessages do
          let received ← runEA lp e (receive? client)
          let ok ← checkMessage
            s!"coalesced frames: message {index} arrives with its exact value in order"
            (some expected) received
          messagesOk := ok && messagesOk
          index := index + 1
        let closed ← runEA lp e (close client)
        let closeOk ← checkCompleted "the coalesced-frames carrier closes" closed
        let line ← peer.nextLine
        let lineOk ← checkEq "the coalesced-frames peer observes the release" "CLOSED" line
        pure (head && messagesOk && closeOk && lineOk)

def checkPing (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "ping-pong" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/ping") controls) with
    | .error error => do
        reportFailure "ping/pong: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/ping"
        let received ← runEA lp e (receive? client)
        let receivedOk ← checkMessage
          "the ping is answered with a matching pong before the next message"
          (some (.text "pong-ok")) received
        let pongLine ← peer.nextLine
        let pongOk ← checkEq "the peer observes the pong" "PONG" pongLine
        let closed ← runEA lp e (close client)
        let closeOk ← checkCompleted "the ping carrier closes" closed
        let line ← peer.nextLine
        let lineOk ← checkEq "the ping peer observes the release" "CLOSED" line
        pure (head && receivedOk && pongOk && closeOk && lineOk)

def checkPeerClose (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "close" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/close") controls) with
    | .error error => do
        reportFailure "peer close: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/close"
        let received ← runEA lp e (receive? client)
        let closeOk ←
          match received with
          | .ok (some (.close (some 1000) "bye")) => do
              IO.println "PASS the peer's close frame is the client's close message"
              pure true
          | other => do
              reportFailure "the peer's close frame is the client's close message"
                s!"got {describeMessage (match other with | .ok m => m | .error _ => none)}"
              pure false
        let line ← peer.nextLine
        let lineOk ← checkEq "the peer observes the close echo and released carrier" "CLOSED" line
        let after ← runEA lp e (receive? client)
        let afterOk ← checkMessage "a receive after close reports end of stream" none after
        pure (head && closeOk && lineOk && afterOk)

/-- A caller receives a valid peer close, and the carrier resets before the client's answering
close can be written. The peer sends the 101 and the close in one write, then resets the carrier
once the check releases its barrier, so the close frame is already readable while the write side
is failed. The receive must report the write's typed transport failure rather than the close
message. -/
def checkPeerCloseReplyFailure (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "close-reply-reset" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/close-reply") controls) with
    | .error error => do
        reportFailure "close reply failure: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/close-reply"
        let upgraded ← peer.nextLine
        let upgradedOk ← checkEq
          "close reply failure: the peer upgrades before it resets"
          "UPGRADED" upgraded
        peer.release
        let reset ← peer.nextLine
        let resetOk ← checkEq
          "close reply failure: the peer resets the carrier before the answering close is written"
          "RESET" reset
        let received ← runEA lp e (receive? client)
        let typed ←
          match received with
          | .error (.transport (.sendFailed _)) => do
              IO.println "PASS a failed answering close is a typed transport write failure"
              pure true
          | .error error => do
              reportFailure "a failed answering close is a typed transport write failure"
                s!"got {reprStr error}"
              pure false
          | .ok message => do
              reportFailure "a failed answering close is a typed transport write failure"
                s!"the receive completed as {describeMessage message}"
              pure false
        pure (head && upgradedOk && resetOk && typed)

def checkBadAccept (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "bad-accept" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/bad") controls) with
    | .ok _ => do
        reportFailure "a bad accept is a typed handshake refusal"
          "the handshake completed"
        pure false
    | .error error => do
        let head ← checkPeerHead peer "/bad"
        let typed ← checkTrue "a bad accept is a typed protocol failure"
          error.isProtocol
        let line ← peer.nextLine
        let lineOk ← checkEq "the refused carrier is released" "CLOSED" line
        pure (head && typed && lineOk)

/-- A caller connects to a peer that answers with an HTTP/1.0 `101` whose `Upgrade`,
`Connection`, and `Sec-WebSocket-Accept` fields are otherwise valid, including an accept value
derived from the caller's actual request key. The upgrade is only defined for HTTP/1.1, so the
handshake must be refused as a typed protocol failure before anything is taken over, and the peer
must observe the response carrier released. The `valid` case is the HTTP/1.1 acceptance control. -/
def checkHttpVersion10 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "http-version-10" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/version") controls) with
    | .ok _ => do
        reportFailure "an HTTP/1.0 101 is a typed protocol refusal"
          "the handshake completed"
        pure false
    | .error error => do
        let head ← checkPeerHead peer "/version"
        let typed ← checkTrue
          "an HTTP/1.0 101 is a typed protocol refusal" error.isProtocol
        let line ← peer.nextLine
        let lineOk ← checkEq "the refused HTTP/1.0 carrier is released" "CLOSED" line
        pure (head && typed && lineOk)

def checkOversized (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "oversized" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig 32) (wsUrl peer.port "/bound") controls) with
    | .error error => do
        reportFailure "bound: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/bound"
        let received ← runEA lp e (receive? client)
        let typed ←
          match received with
          | .error (.messageLimit 32) => do
              IO.println "PASS an announced message over the bound is a typed bound failure"
              pure true
          | other => do
              reportFailure "an announced message over the bound is a typed bound failure"
                (match other with | .error error => reprStr error | .ok _ => "a message arrived")
              pure false
        let line ← peer.nextLine
        let lineOk ← checkEq "the over-bound carrier is released" "CLOSED" line
        pure (head && typed && lineOk)

def checkBadUtf8 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "bad-utf8" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/utf8") controls) with
    | .error error => do
        reportFailure "invalid UTF-8: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/utf8"
        let received ← runEA lp e (receive? client)
        let typed ←
          match received with
          | .error error => do
              checkTrue
                "invalid UTF-8 after reassembly is a typed protocol failure"
                error.isProtocol
          | .ok _ => do
              reportFailure "invalid UTF-8 after reassembly is a typed protocol failure"
                "a message arrived"
              pure false
        let line ← peer.nextLine
        let lineOk ← checkEq "the invalid-text carrier is released" "CLOSED" line
        pure (head && typed && lineOk)

def checkDeadline (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "deadline" none fun peer => do
    let controls ← controls (← neverSetStop) (some (Std.Time.Millisecond.Offset.ofNat 100))
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/deadline") controls) with
    | .error error => do
        reportFailure "deadline: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/deadline"
        let ready ← peer.nextLine
        let readyOk ← checkEq "deadline: the peer parks after the upgrade" "READY" ready
        let received ← runEA lp e (receive? client)
        let typed ←
          match received with
          | .error error => do
              checkTrue
                "a parked read's expired bound is a typed deadline"
                (error.isDeadlineExpired && error.isTransport)
          | .ok _ => do
              reportFailure "a parked read's expired bound is a typed deadline"
                "a message arrived"
              pure false
        let line ← peer.nextLine
        let lineOk ← checkEq "the deadline carrier is released" "CLOSED" line
        pure (head && readyOk && typed && lineOk)

/-- Keep one computation's failure as a value so a later assertion can inspect it. -/
def capture {α : Type} (action : EA α) : EA (Except Error α) := do
  try
    let value ← action
    pure (.ok value)
  catch error => pure (.error error)

/-- Park the receive first, then signal its stop from the next queued task, so the cancellation
is observed by a parked carrier read rather than before it starts. -/
def stopProgram (client : Client) (stopCell : LeanIn.Task.Join Unit)
    (stopToken : LeanIn.Task.Cancel) (push : LeanIn.Task.Item → BaseIO Unit) :
    EA (Except Error (Option Message)) := do
  let receiveTask ← LeanIn.Task.MonadAsync.spawn (capture (receive? client))
  let signalTask ← LeanIn.Task.MonadAsync.spawn (do
    let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO stopToken.set)
    let _ ← LeanIn.Task.EAsync.ofAsync
      (LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst stopCell push ()))
    pure ())
  let result ← LeanIn.Task.Async.await receiveTask
  let _ ← LeanIn.Task.Async.await signalTask
  pure result

def checkStop (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "stop" none fun peer => do
    let stopCell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
    let stopToken ← LeanIn.Task.Cancel.new
    let stop : LeanIn.Task.Task Unit := { cell := stopCell, token := stopToken }
    let controls ← controls stop none
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/stop") controls) with
    | .error error => do
        reportFailure "stop: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/stop"
        let ready ← peer.nextLine
        let readyOk ← checkEq "stop: the peer parks after the upgrade" "READY" ready
        let received ← runEA lp e
          (stopProgram client stopCell stopToken (LeanIn.Runtime.sharedPush e))
        let typed ←
          match received with
          | .error error => do
              reportFailure "a stop on the parked read case completes"
                (reprStr error)
              pure false
          | .ok (.error error) => do
              checkTrue
                "a stop on the parked read is a typed cancellation"
                (error.isCancelled && error.isTransport)
          | .ok (.ok message) => do
              reportFailure "a stop on the parked read is a typed cancellation"
                s!"got {describeMessage message}"
              pure false
        let line ← peer.nextLine
        let lineOk ← checkEq "the stopped carrier is released" "CLOSED" line
        pure (head && readyOk && typed && lineOk)

def checkDisconnect (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "disconnect" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/disconnect") controls) with
    | .error error => do
        reportFailure "transport failure: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/disconnect"
        let received ← runEA lp e (receive? client)
        let typed ←
          match received with
          | .error error => do
              checkTrue
                "a carrier that ends inside a message is a typed transport failure"
                (error.isTransport && !error.isProtocol && !error.isMessageLimit)
          | .ok _ => do
              reportFailure "a carrier that ends inside a message is a typed transport failure"
                "a message arrived"
              pure false
        pure (head && typed)

structure BusyResult where
  first : Except Error (Option Message)
  second : Except Error (Option Message)
  third : Except Error (Option Message)

/-- Two receives in one computation. The second receive is spawned first, then a sender is
spawned; the current computation calls the first receive, which acquires the admission and parks
on the carrier read. The executor runs the second receive there (admission held, so `.busy`),
then the sender writes the text the peer echoes back to the first receive. A later send/receive
pair proves the carrier stayed open after the refusal. -/
def busyProgram (client : Client) : EA BusyResult := do
  let secondTask ← LeanIn.Task.MonadAsync.spawn (receive? client)
  let senderTask ← LeanIn.Task.MonadAsync.spawn (sendText client "first")
  let first ← capture (receive? client)
  let _ ← LeanIn.Task.Async.await senderTask
  let second ← capture (LeanIn.Task.Async.await secondTask)
  sendText client "third"
  let third ← capture (receive? client)
  pure { first, second, third }

def checkBusy (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "echo" none fun peer => do
    let controls ← unscriptedControls
    match ← runEA lp e (connect (wsConfig) (wsUrl peer.port "/busy") controls) with
    | .error error => do
        reportFailure "busy: the handshake completes" (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/busy"
        match ← runEA lp e (busyProgram client) with
        | .error error => do
            reportFailure "the concurrent receive case completes" (reprStr error)
            pure false
        | .ok result => do
            let firstOk ← checkMessage
              "the first receive completes while the second is refused"
              (some (.text "first")) result.first
            let secondOk ←
              match result.second with
              | .error .busy => do
                  IO.println "PASS the second concurrent receive is typed .busy"
                  pure true
              | .error error => do
                  reportFailure "the second concurrent receive is typed .busy"
                    s!"got {reprStr error}"
                  pure false
              | .ok _ => do
                  reportFailure "the second concurrent receive is typed .busy"
                    "a message arrived"
                  pure false
            let thirdOk ← checkMessage
              "the carrier stays open after the .busy refusal"
              (some (.text "third")) result.third
            let closed ← runEA lp e (close client)
            let closeOk ← checkCompleted "the busy carrier closes" closed
            let line ← peer.nextLine
            let lineOk ← checkEq "the busy peer observes the release" "CLOSED" line
            pure (head && firstOk && secondOk && thirdOk && closeOk && lineOk)

/-! ## Release failures over an injected carrier -/

/-- Lift one `IO` action into the carrier channel, so an injected `Link` can count its reads and
closes without any external system. -/
def releaseEA {α : Type} (action : IO α) : TransportLeanin.EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- The fixed `HTTP/1.1 101` head the injected carrier answers with, before the prefetched bytes. -/
def releaseHead : String :=
  "HTTP/1.1 101 Switching Protocols\r\n"
    ++ "Upgrade: websocket\r\n"
    ++ "Connection: Upgrade\r\n\r\n"

/-- The head followed by the exact prefetched octets, as the engine receives them in one read. -/
def releaseResponse (frame : List UInt8) : ByteArray :=
  ByteArray.mk ((utf8 releaseHead).toList ++ frame).toArray

/-- A carrier `Link` in place of a peer: it answers the exchange with `response`, serves each
later read from `followUps`, and counts its closes — the first release throws the injected cleanup
failure, the second succeeds. The counter is what a case reads to see whether the public API
attempted the retry. -/
def releaseLink (response : ByteArray) (followUps : Array ByteArray)
    (failure : String) : IO (IO.Ref Nat × TransportLeanin.Link) := do
  let closes ← IO.mkRef (0 : Nat)
  let reads ← IO.mkRef (0 : Nat)
  let link : TransportLeanin.Link :=
    { read := fun _ () => do
        let n ← releaseEA (reads.modifyGet fun n => (n, n + 1))
        if n == 0 then
          pure (.data response)
        else
          match followUps[n - 1]? with
          | some bytes => pure (.data bytes)
          | none => pure (.eof : TransportLeanin.RawRead)
      write := fun _ _ => pure ()
      close := fun () => do
        let n ← releaseEA (closes.modifyGet fun n => (n + 1, n + 1))
        if n == 1 then
          throw (.cleanupFailed failure)
        else
          pure none }
  pure (closes, link)

/-- A request whose `Upgrade` field makes the transport render the upgrade head; the response is
still decoded by the ordinary engine, which hands the carrier over on the clean `101`. -/
def releaseRequest (url : Http.Url) : Except String Http.Request :=
  match Http.Header.of? "Upgrade" "websocket" with
  | .ok header => .ok { method := .get, url, headers := #[header] }
  | .error error => .error (reprStr error)

/-- Build a `Connection` over the injected link, start the exchange until the `101` head, and take
over the carrier, so the returned `Takeover` holds exactly the response's prefetched bytes. -/
def startReleaseTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (response : ByteArray)
    (followUps : Array ByteArray) (failure : String) :
    IO (Except String (TransportLeanin.Takeover × IO.Ref Nat)) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/release" }
  match releaseRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let controls ← unscriptedControls
      let (closes, link) ← releaseLink response followUps failure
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
              | .ok (some takeover) => pure (.ok (takeover, closes))

/-- Build a live `Stream` over the injected link whose first close fails: the exchange `connect`
starts before a handoff, with the carrier supplied instead of opened. -/
def startReleaseStream (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (response : ByteArray)
    (followUps : Array ByteArray) (failure : String) :
    IO (Except String (TransportLeanin.Stream × IO.Ref Nat)) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/release" }
  match releaseRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let controls ← unscriptedControls
      let (closes, link) ← releaseLink response followUps failure
      match ← runTransportEA lp e
          (TransportLeanin.InternalTesting.connectionWithLink
            ({} : TransportLeanin.Config) request link) with
      | .error error => pure (.error (toString error))
      | .ok connection =>
          match ← runTransportEA lp e
              (TransportLeanin.Connection.start connection request controls .closing) with
          | .error error => pure (.error (toString error))
          | .ok (.error error) => pure (.error (reprStr error))
          | .ok (.ok stream) => pure (.ok (stream, closes))

/-- A carrier `Link` that injects a transport failure on the read after the response head, on
writes after the handoff, or on both, and counts its closes. `readFailure` is raised by every read
after the response head, so the handshake completes before the payload read fails. `writeFailure`
is raised by every write once `failWrites` is set, so the exchange's own request write completes
before the answering close write fails. The close counts its calls and succeeds, which is the
observation the release contract reads. -/
def failingLink (response : ByteArray) (readFailure : Option TransportLeanin.Error)
    (writeFailure : Option TransportLeanin.Error) :
    IO (IO.Ref Nat × IO.Ref Bool × TransportLeanin.Link) := do
  let closes ← IO.mkRef (0 : Nat)
  let reads ← IO.mkRef (0 : Nat)
  let failWrites ← IO.mkRef false
  let link : TransportLeanin.Link :=
    { read := fun _ () => do
        let n ← releaseEA (reads.modifyGet fun n => (n, n + 1))
        if n == 0 then
          pure (.data response)
        else
          match readFailure with
          | some error => throw error
          | none => pure (.eof : TransportLeanin.RawRead)
      write := fun _ _ => do
        let armed ← releaseEA (failWrites.get)
        if armed then
          match writeFailure with
          | some error => throw error
          | none => pure ()
        else
          pure ()
      close := fun () => do
        let _ ← releaseEA (closes.modifyGet fun n => (n + 1, n + 1))
        pure none }
  pure (closes, failWrites, link)

/-- Build a `Connection` over `failingLink`, start the exchange until the `101` head, and take over
the carrier. The write-failure switch comes back unarmed, so a caller fails only the writes after
the handoff. -/
def startFailingTakeover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (response : ByteArray)
    (readFailure : Option TransportLeanin.Error) (writeFailure : Option TransportLeanin.Error) :
    IO (Except String (TransportLeanin.Takeover × IO.Ref Nat × IO.Ref Bool)) := do
  let url : Http.Url :=
    { scheme := "http", host := "127.0.0.1", port := some 9, path := "/release" }
  match releaseRequest url with
  | .error message => pure (.error message)
  | .ok request => do
      let controls ← unscriptedControls
      let (closes, failWrites, link) ← failingLink response readFailure writeFailure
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
              | .ok (some takeover) => pure (.ok (takeover, closes, failWrites))

/-- A masked-ignoring server Close frame with status 1000, and nothing after it. -/
def releaseCloseFrame : List UInt8 := [0x88, 0x02, 0x03, 0xE8]

/-- The close handshake can complete and the local release still fail. The public `close` must
report that cleanup as a typed transport failure, leave the handed-over client retryable, and the
second `close` must perform the retried release. -/
def checkCloseReleaseRetry (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match ← startReleaseTakeover lp e (releaseResponse releaseCloseFrame)
      #[ByteArray.mk releaseCloseFrame.toArray]
      "injected carrier release failure" with
  | .error message => do
      reportFailure "close release retry: the injected carrier is taken over" message
      pure false
  | .ok (takeover, closes) =>
      match ← runEA lp e (InternalTesting.clientFromTakeover takeover wsConfig) with
      | .error error => do
          reportFailure "close release retry: the client is built over the injected carrier"
            (reprStr error)
          pure false
      | .ok client => do
          let first := ← runEA lp e (close client)
          let firstOk ←
            match first with
            | .error (.transport cause) =>
                checkEq
                  "close release retry: the first close reports the typed cleanup failure"
                  (.cleanupFailed "injected carrier release failure") cause
            | .error error => do
                reportFailure
                  "close release retry: the first close reports the typed cleanup failure"
                  s!"the close ended as {reprStr error}"
                pure false
            | .ok () => do
                reportFailure
                  "close release retry: the first close reports the typed cleanup failure"
                  "the close completed successfully"
                pure false
          let second := ← runEA lp e (close client)
          let secondOk ← checkCompleted
            "close release retry: a second close on the failed handle succeeds" second
          let attempts ← closes.get
          let attemptsOk ← checkEq
            "close release retry: the failed release is retried exactly once" 2 attempts
          pure (firstOk && secondOk && attemptsOk)

/-- Closing can fail on both the protocol and the carrier release. The returned error must keep
both causes: the protocol class for the primary failure, the transport class and cleanup detail for
the release, and a description naming both. The failed handle must remain retryable. -/
def checkClosePrimaryAndReleaseFailure (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let invalidText : List UInt8 := [0x81, 0x01, 0xFF]
  match ← startReleaseTakeover lp e (releaseResponse invalidText)
      #[ByteArray.mk releaseCloseFrame.toArray]
      "injected carrier release failure" with
  | .error message => do
      reportFailure "close primary and release failure: the injected carrier is taken over" message
      pure false
  | .ok (takeover, closes) =>
      match ← runEA lp e (InternalTesting.clientFromTakeover takeover wsConfig) with
      | .error error => do
          reportFailure
            "close primary and release failure: the client is built over the injected carrier"
            (reprStr error)
          pure false
      | .ok client => do
          let first := ← runEA lp e (close client)
          let firstOk ←
            match first with
            | .error (.cleanupFailed operation cleanup) => do
                let operationOk ← checkEq
                  "close primary and release failure: the compound keeps the exact protocol operation"
                  (.protocol "a text message is not valid UTF-8") operation
                let cleanupOk ← checkEq
                  "close primary and release failure: the compound keeps the exact typed cleanup cause"
                  (TransportLeanin.Error.cleanupFailed "injected carrier release failure") cleanup
                pure (operationOk && cleanupOk)
            | .error (.transport cause) => do
                reportFailure
                  "close primary and release failure: a plain .transport does not carry both causes"
                  s!"the compound was replaced by the transport cause {repr cause}"
                pure false
            | .error error => do
                reportFailure
                  "close primary and release failure: the close reports both causes structurally"
                  s!"the close ended as {reprStr error}"
                pure false
            | .ok () => do
                reportFailure
                  "close primary and release failure: the close reports both causes structurally"
                  "the close completed successfully"
                pure false
          let second := ← runEA lp e (close client)
          let secondOk ← checkCompleted
            "close primary and release failure: a second close on the failed handle succeeds" second
          let attempts ← closes.get
          let attemptsOk ← checkEq
            "close primary and release failure: the failed release is retried exactly once"
            2 attempts
          pure (firstOk && secondOk && attemptsOk)

/-- A refused upgrade that never hands over the carrier is finalized through one release of its
stream. The returned failure must keep both causes structurally — the exact primary refusal and the
exact typed release failure — rather than a plain `.transport`, and the finalizer returns no value
so no client escapes a refused handshake. The failed release is attempted exactly once here, before
any handoff. -/
def checkConnectStreamReleaseFailure (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  match ← startReleaseStream lp e (releaseResponse []) #[]
      "injected pre-handoff release failure" with
  | .error message => do
      reportFailure "connect stream release failure: the injected stream is started" message
      pure false
  | .ok (stream, closes) => do
      let refusal : EA Unit :=
        InternalTesting.finalizeUpgradeFailure stream
          (.protocol "injected pre-handoff protocol refusal")
      let outcome ← runEA lp e refusal
      let outcomeOk ←
        match outcome with
        | .error (.cleanupFailed operation cleanup) => do
            let operationOk ← checkEq
              "connect stream release failure: the compound keeps the exact primary protocol refusal"
              (.protocol "injected pre-handoff protocol refusal") operation
            let cleanupOk ← checkEq
              "connect stream release failure: the compound keeps the exact typed release cause"
              (TransportLeanin.Error.cleanupFailed "injected pre-handoff release failure") cleanup
            pure (operationOk && cleanupOk)
        | .error (.transport cause) => do
            reportFailure
              "connect stream release failure: a plain .transport does not carry both causes"
              s!"the compound was replaced by the transport cause {repr cause}"
            pure false
        | .error error => do
            reportFailure
              "connect stream release failure: the refusal reports both causes structurally"
              s!"the finalizer ended as {reprStr error}"
            pure false
        | .ok () => do
            reportFailure "connect stream release failure: the finalizer returns no value"
              "the finalizer completed successfully"
            pure false
      let attempts ← closes.get
      let attemptsOk ← checkEq
        "connect stream release failure: the stream release is attempted exactly once"
        1 attempts
      pure (outcomeOk && attemptsOk)

/-- A transport failure inside a receive releases the taken-over carrier exactly once, reported
through the public `receive?` as the exact typed cause. The two subcases drive the two carrier
operations the receive can fail on: a read that fails while the client waits for a frame, and the
answering close write for a peer close that is already in the prefetched input. -/
def checkTransportFailureRelease (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let readFailure := TransportLeanin.Error.receiveFailed "injected carrier read failure"
  let readCase ←
    match ← startFailingTakeover lp e (releaseResponse []) (some readFailure) none with
    | .error message => do
        reportFailure
          "transport failure release: the read-failure carrier is taken over" message
        pure false
    | .ok (takeover, closes, _) =>
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover wsConfig) with
        | .error error => do
            reportFailure
              "transport failure release: the read-failure client is built" (reprStr error)
            pure false
        | .ok client => do
            let received ← runEA lp e (receive? client)
            let typed ←
              match received with
              | .error error =>
                  checkEq
                    "transport failure release: a failed read is the exact typed transport failure"
                    (.transport readFailure) error
              | .ok message => do
                  reportFailure
                    "transport failure release: a failed read is the exact typed transport failure"
                    s!"the receive completed as {describeMessage message}"
                  pure false
            let attempts ← closes.get
            let released ← checkEq
              "transport failure release: a failed read releases the carrier exactly once"
              1 attempts
            pure (typed && released)
  let writeFailure :=
    TransportLeanin.Error.sendFailed "injected answering close write failure"
  let writeCase ←
    match ← startFailingTakeover lp e (releaseResponse releaseCloseFrame) none
        (some writeFailure) with
    | .error message => do
        reportFailure
          "transport failure release: the write-failure carrier is taken over" message
        pure false
    | .ok (takeover, closes, failWrites) => do
        failWrites.set true
        match ← runEA lp e (InternalTesting.clientFromTakeover takeover wsConfig) with
        | .error error => do
            reportFailure
              "transport failure release: the write-failure client is built" (reprStr error)
            pure false
        | .ok client => do
            let received ← runEA lp e (receive? client)
            let typed ←
              match received with
              | .error error =>
                  checkEq
                    "transport failure release: a failed answering close is the exact typed send failure"
                    (.transport writeFailure) error
              | .ok message => do
                  reportFailure
                    "transport failure release: a failed answering close is the exact typed send failure"
                    s!"the receive completed as {describeMessage message}"
                  pure false
            let attempts ← closes.get
            let released ← checkEq
              "transport failure release: a failed answering close releases the carrier exactly once"
              1 attempts
            pure (typed && released)
  pure (readCase && writeCase)

def checkWss (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) (executable certsDir : String) : IO Bool :=
  let cert := certsDir ++ "/server.crt"
  let key := certsDir ++ "/server.key"
  let ca := certsDir ++ "/ca.crt"
  withPeer executable "wss-echo" (some (cert, key)) fun peer => do
    let controls ← unscriptedControls
    let config : Config :=
      { transport := { caFile := some ca, connectTimeout := Std.Time.Millisecond.Offset.ofNat 10000 }
        maxMessageBytes := 1048576 }
    match ← runEA lp e (connect config (wssUrl peer.port "/secure") controls) with
    | .error error => do
        reportFailure "the wss handshake completes over the trusted local carrier"
          (reprStr error)
        pure false
    | .ok client => do
        let head ← checkPeerHead peer "/secure"
        let sent ← runEA lp e (sendText client "tls")
        let sentOk ← checkCompleted "a wss text message is written" sent
        let received ← runEA lp e (receive? client)
        let receivedOk ← checkMessage "a wss text echo arrives"
          (some (.text "tls")) received
        let closed ← runEA lp e (close client)
        let closeOk ← checkCompleted "the wss carrier closes" closed
        let line ← peer.nextLine
        let lineOk ← checkEq "the wss peer observes the release" "CLOSED" line
        pure (head && sentOk && receivedOk && closeOk && lineOk)

/-! ## Socket-view cases -/

/-- The deterministic stream octets: the octet at stream offset `start + index` is
`(start + index) mod 256`. -/
def deterministicBytes (start length : Nat) : ByteArray :=
  ByteArray.mk (Array.ofFn (fun (index : Fin length) =>
    UInt8.ofNat ((start + index.val) % 256)))

/-- Read four 4096-octet chunks through one `BufReader` over the view, asserting each chunk's
exact bytes and that their concatenation is the 16384-octet deterministic pattern. -/
def socketReadFourChunks (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (sock : Socket) (label : String) : IO Bool := do
  let reader ← BaseIO.toIO (LeanIn.Net.BufReader.create Socket.stream sock)
  let mut assembled := ByteArray.empty
  let mut readsOk := true
  for start in [0, 4096, 8192, 12288] do
    let outcome ← runStreamEA lp e (LeanIn.Net.BufReader.read reader 4096)
    let expected := deterministicBytes start 4096
    let chunkOk ←
      match outcome with
      | .ok (some bytes) =>
          if bytes == expected then do
            IO.println s!"PASS {label}: the chunk at offset {start} is the exact 4096-octet sequence"
            pure true
          else do
            reportFailure
              s!"{label}: the chunk at offset {start} is the exact 4096-octet sequence"
              s!"expected {describeBytes expected}, got {describeBytes bytes}"
            pure false
      | .ok none => do
          reportFailure
            s!"{label}: the chunk at offset {start} is the exact 4096-octet sequence"
            "the read reported end of stream"
          pure false
      | .error error => do
          reportFailure
            s!"{label}: the chunk at offset {start} is the exact 4096-octet sequence"
            s!"the read ended as {describeStreamError error}"
          pure false
    readsOk := readsOk && chunkOk
    match outcome with
    | .ok (some bytes) => assembled := assembled ++ bytes
    | _ => pure ()
  let joinedOk ← checkEqBytes
    s!"{label}: the four chunks concatenate to the 16384-octet pattern"
    (deterministicBytes 0 16384) assembled
  pure (readsOk && joinedOk)

/-- The `socket-read` peer sends the 16384-octet deterministic stream as two binary messages:
the first 10000 octets split across a non-final binary frame and a final continuation, the
remaining 6384 in one final binary frame. Four 4096-octet reads through a `BufReader` over the
view must see the octets in order across both the frame and message boundaries. -/
def checkSocketRead (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable "socket-read" none fun peer => do
    let controls ← unscriptedControls
    match ← runStreamEA lp e
        (Socket.connect (wsConfig) (wsUrl peer.port "/socket-read") controls) with
    | .error error => do
        reportFailure "socket-read: the handshake completes" (describeStreamError error)
        pure false
    | .ok sock => do
        let head ← checkPeerHead peer "/socket-read"
        let readsOk ← socketReadFourChunks lp e sock "socket-read"
        let closed ← runStreamEA lp e (Socket.close sock)
        let closeOk ← checkViewCompleted
          "socket-read: the view close completes the close handshake" closed
        let line ← peer.nextLine
        let lineOk ← checkEq
          "socket-read: the peer observes the released carrier" "CLOSED" line
        pure (head && readsOk && closeOk && lineOk)

/-- The declared writes of the `socket-write` case: two writeFrameBytes writes through a
threshold-0 writer (each one complete message), then a buffered 1048577-octet write submitted by
flush and split by the view into 1048576 and 1 octets — four messages in total. -/
def socketWriteMessages : List Nat := [1048576, 1048576, 1048576, 1]

/-- Writes through threshold-0 and buffered `BufferedWriter`s over the view: the peer reassembles
binary data messages and prints `MSG <length>` per completed message; the rows must be the four
declared lengths in order, the pattern validated across message boundaries by the peer, and the
close released. -/
def checkSocketWrite (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable "socket-write" none fun peer => do
    let controls ← unscriptedControls
    match ← runStreamEA lp e
        (Socket.connect (wsConfig) (wsUrl peer.port "/socket-write") controls) with
    | .error error => do
        reportFailure "socket-write: the handshake completes" (describeStreamError error)
        pure false
    | .ok sock => do
        let head ← checkPeerHead peer "/socket-write"
        let frameBytes := Socket.writeFrameBytes
        let firstPattern := deterministicBytes 0 frameBytes
        let secondPattern := deterministicBytes frameBytes frameBytes
        let thirdPattern := deterministicBytes (2 * frameBytes) (frameBytes + 1)
        let writer1 ← LeanIn.Net.BufferedWriter.new Socket.stream sock 0
        let first ← runWriterEA lp e
          (LeanIn.Net.BufferedWriter.write writer1 firstPattern)
        let firstOk ← checkWriterWriteCount
          "socket-write: writer 1's first write returns writeFrameBytes" frameBytes first
        let second ← runWriterEA lp e
          (LeanIn.Net.BufferedWriter.write writer1 secondPattern)
        let secondOk ← checkWriterWriteCount
          "socket-write: writer 1's second write returns writeFrameBytes" frameBytes second
        let flush1 ← runWriterEA lp e (LeanIn.Net.BufferedWriter.flush writer1)
        let flush1Ok ← checkWriterFlush
          "socket-write: writer 1's flush drains its writes" flush1
        let mut rowsOk := true
        let mut index := 0
        for expected in socketWriteMessages.take 2 do
          let line ← peer.nextLine
          let ok ← checkEq
            s!"socket-write: message {index} completes with length {expected}"
            s!"MSG {expected}" line
          rowsOk := ok && rowsOk
          index := index + 1
        let writer2 ← LeanIn.Net.BufferedWriter.new Socket.stream sock (frameBytes + 1 + 16)
        let third ← runWriterEA lp e
          (LeanIn.Net.BufferedWriter.write writer2 thirdPattern)
        let thirdOk ← checkWriterWriteCount
          "socket-write: writer 2's buffered write returns its whole length" (frameBytes + 1) third
        let flush2 ← runWriterEA lp e (LeanIn.Net.BufferedWriter.flush writer2)
        let flush2Ok ← checkWriterFlush
          "socket-write: writer 2's flush submits the buffered write" flush2
        for expected in socketWriteMessages.drop 2 do
          let line ← peer.nextLine
          let ok ← checkEq
            s!"socket-write: message {index} completes with length {expected}"
            s!"MSG {expected}" line
          rowsOk := ok && rowsOk
          index := index + 1
        let closed ← runStreamEA lp e (Socket.close sock)
        let closeOk ← checkViewCompleted
          "socket-write: the view close completes the close handshake" closed
        let line ← peer.nextLine
        let lineOk ← checkEq
          "socket-write: the peer observes the released carrier" "CLOSED" line
        pure (head && firstOk && secondOk && flush1Ok && thirdOk && flush2Ok && rowsOk
          && closeOk && lineOk)

/-- The `ping-pong` peer sends a ping, waits for the client's pong, then sends text `pong-ok`.
One view read must return exactly `pong-ok`; the ping's `probe` payload is answered inside the
connection and never surfaces as read bytes. -/
def checkSocketPing (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable "ping-pong" none fun peer => do
    let controls ← unscriptedControls
    match ← runStreamEA lp e
        (Socket.connect (wsConfig) (wsUrl peer.port "/socket-ping") controls) with
    | .error error => do
        reportFailure "socket-ping: the handshake completes" (describeStreamError error)
        pure false
    | .ok sock => do
        let head ← checkPeerHead peer "/socket-ping"
        let received ← runStreamEA lp e (Socket.read? sock 65536)
        let readOk ← checkViewReadBytes
          "socket-ping: the view read returns exactly pong-ok" (utf8 "pong-ok") received
        let probeAbsent ←
          match received with
          | .ok (some bytes) => do
              if bytes != utf8 "probe" then do
                IO.println "PASS socket-ping: the ping's probe payload never surfaces as read bytes"
                pure true
              else do
                reportFailure
                  "socket-ping: the ping's probe payload never surfaces as read bytes"
                  "the ping payload was returned as read bytes"
                pure false
          | other => do
              reportFailure
                "socket-ping: the ping's probe payload never surfaces as read bytes"
                s!"got {describeViewRead other}"
              pure false
        let pongLine ← peer.nextLine
        let pongOk ← checkEq
          "socket-ping: the peer observes the answering pong" "PONG" pongLine
        let closed ← runStreamEA lp e (Socket.close sock)
        let closeOk ← checkViewCompleted
          "socket-ping: the view close completes the close handshake" closed
        let line ← peer.nextLine
        let lineOk ← checkEq
          "socket-ping: the peer observes the released carrier" "CLOSED" line
        pure (head && readOk && probeAbsent && pongOk && closeOk && lineOk)

/-- The `close` peer sends close(1000, `bye`) and waits for the carrier's release. The view
read is the ordinary end of stream (`none`, no error); the view's close then completes as the
idempotent no-op it is after a peer-initiated close. -/
def checkSocketPeerClose (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable "close" none fun peer => do
    let controls ← unscriptedControls
    match ← runStreamEA lp e
        (Socket.connect (wsConfig) (wsUrl peer.port "/socket-peer-close") controls) with
    | .error error => do
        reportFailure "socket-peer-close: the handshake completes" (describeStreamError error)
        pure false
    | .ok sock => do
        let head ← checkPeerHead peer "/socket-peer-close"
        let received ← runStreamEA lp e (Socket.read? sock 65536)
        let noneOk ←
          match received with
          | .ok none => do
              IO.println "PASS socket-peer-close: the peer's close is the ordinary end of stream"
              pure true
          | other => do
              reportFailure
                "socket-peer-close: the peer's close is the ordinary end of stream"
                s!"got {describeViewRead other}"
              pure false
        let closed ← runStreamEA lp e (Socket.close sock)
        let closeOk ← checkViewCompleted
          "socket-peer-close: close after the peer's close is an idempotent success" closed
        let line ← peer.nextLine
        let lineOk ← checkEq
          "socket-peer-close: the peer observes the released carrier" "CLOSED" line
        pure (head && noneOk && closeOk && lineOk)

/-- The `disconnect` peer sends the 101 and a truncated data frame, then ends the carrier. The
view read must be the typed transport-class failure the view maps carrier failures to, never a
clean end of stream. -/
def checkSocketEof (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable "disconnect" none fun peer => do
    let controls ← unscriptedControls
    match ← runStreamEA lp e
        (Socket.connect (wsConfig) (wsUrl peer.port "/socket-eof") controls) with
    | .error error => do
        reportFailure "socket-eof: the handshake completes" (describeStreamError error)
        pure false
    | .ok sock => do
        let head ← checkPeerHead peer "/socket-eof"
        let received ← runStreamEA lp e (Socket.read? sock 65536)
        let typed ←
          match received with
          | .error (.transport cause) => do
              IO.println s!"PASS socket-eof: the ended carrier is the typed .transport failure ({reprStr cause})"
              pure true
          | other => do
              reportFailure
                "socket-eof: the ended carrier is the typed .transport failure"
                s!"got {describeViewRead other}"
              pure false
        pure (head && typed)

/-- The `bad-utf8` peer sends a fragmented text message whose joined octets are invalid UTF-8.
The view read must end in the typed `.protocol` refusal, never garbage octets delivered as a
successful read. -/
def checkSocketBadUtf8 (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable "bad-utf8" none fun peer => do
    let controls ← unscriptedControls
    match ← runStreamEA lp e
        (Socket.connect (wsConfig) (wsUrl peer.port "/socket-bad-utf8") controls) with
    | .error error => do
        reportFailure "socket-bad-utf8: the handshake completes" (describeStreamError error)
        pure false
    | .ok sock => do
        let head ← checkPeerHead peer "/socket-bad-utf8"
        let received ← runStreamEA lp e (Socket.read? sock 65536)
        let typed ←
          match received with
          | .error (.protocol _) => do
              IO.println
                "PASS socket-bad-utf8: invalid UTF-8 is the typed .protocol refusal"
              pure true
          | other => do
              reportFailure
                "socket-bad-utf8: invalid UTF-8 is the typed .protocol refusal"
                s!"got {describeViewRead other}"
              pure false
        let line ← peer.nextLine
        let lineOk ← checkEq
          "socket-bad-utf8: the peer observes the released carrier" "CLOSED" line
        pure (head && typed && lineOk)

/-- The `valid` peer sends the 101 and the prefetched text in one write, then waits for the
client's close. The view read returns exactly `prefetched`; the view's close performs the close
handshake and releases the carrier; a second close is an idempotent success; and a view read
after this side's own close is the typed `.closed` refusal. -/
def checkSocketCloseHandshake (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable "valid" none fun peer => do
    let controls ← unscriptedControls
    match ← runStreamEA lp e
        (Socket.connect (wsConfig) (wsUrl peer.port "/socket-close-handshake") controls) with
    | .error error => do
        reportFailure "socket-close-handshake: the handshake completes"
          (describeStreamError error)
        pure false
    | .ok sock => do
        let head ← checkPeerHead peer "/socket-close-handshake"
        let received ← runStreamEA lp e (Socket.read? sock 65536)
        let readOk ← checkViewReadBytes
          "socket-close-handshake: the view read returns exactly prefetched"
          (utf8 "prefetched") received
        let closed ← runStreamEA lp e (Socket.close sock)
        let closeOk ← checkViewCompleted
          "socket-close-handshake: the view close completes the close handshake" closed
        let line ← peer.nextLine
        let lineOk ← checkEq
          "socket-close-handshake: the peer observes the released carrier" "CLOSED" line
        let again ← runStreamEA lp e (Socket.close sock)
        let againOk ← checkViewCompleted
          "socket-close-handshake: a second close is an idempotent success" again
        let after ← runStreamEA lp e (Socket.read? sock 65536)
        let afterOk ←
          match after with
          | .error .closed => do
              IO.println
                "PASS socket-close-handshake: a view read after this side's close is the typed .closed refusal"
              pure true
          | other => do
              reportFailure
                "socket-close-handshake: a view read after this side's close is the typed .closed refusal"
                s!"got {describeViewRead other}"
              pure false
        pure (head && readOk && closeOk && lineOk && againOk && afterOk)

/-- The socket view over the `wss` route: the same four-read assembled record against the
`socket-read` mode behind the trusted test certificate, and a buffered write/read echo against
`wss-echo`. -/
def checkSocketWss (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable certsDir : String) : IO Bool := do
  let cert := certsDir ++ "/server.crt"
  let key := certsDir ++ "/server.key"
  let ca := certsDir ++ "/ca.crt"
  let config : Config :=
    { transport := { caFile := some ca, connectTimeout := Std.Time.Millisecond.Offset.ofNat 10000 }
      maxMessageBytes := 1048576 }
  let readCase ← withPeer executable "socket-read" (some (cert, key)) fun peer => do
    let controls ← unscriptedControls
    match ← runStreamEA lp e
        (Socket.connect config (wssUrl peer.port "/socket-wss-read") controls) with
    | .error error => do
        reportFailure "socket-wss read: the handshake completes" (describeStreamError error)
        pure false
    | .ok sock => do
        let head ← checkPeerHead peer "/socket-wss-read"
        let readsOk ← socketReadFourChunks lp e sock "socket-wss read"
        let closed ← runStreamEA lp e (Socket.close sock)
        let closeOk ← checkViewCompleted
          "socket-wss read: the view close completes the close handshake" closed
        let line ← peer.nextLine
        let lineOk ← checkEq
          "socket-wss read: the peer observes the released carrier" "CLOSED" line
        pure (head && readsOk && closeOk && lineOk)
  let echoCase ← withPeer executable "wss-echo" (some (cert, key)) fun peer => do
    let controls ← unscriptedControls
    match ← runStreamEA lp e
        (Socket.connect config (wssUrl peer.port "/socket-wss-echo") controls) with
    | .error error => do
        reportFailure "socket-wss echo: the handshake completes" (describeStreamError error)
        pure false
    | .ok sock => do
        let head ← checkPeerHead peer "/socket-wss-echo"
        let payload := ByteArray.mk #[0x00, 0x7F, 0x80, 0xFE, 0xFF, 0x5A, 0xA5]
        let writer ← LeanIn.Net.BufferedWriter.new Socket.stream sock 0
        let written ← runWriterEA lp e (LeanIn.Net.BufferedWriter.write writer payload)
        let writeOk ← checkWriterWriteCount
          "socket-wss echo: the buffered write returns the whole payload" payload.size written
        let flushed ← runWriterEA lp e (LeanIn.Net.BufferedWriter.flush writer)
        let flushOk ← checkWriterFlush
          "socket-wss echo: the buffered flush drains the write to the view" flushed
        let reader ← BaseIO.toIO (LeanIn.Net.BufReader.create Socket.stream sock)
        let echoed ← runStreamEA lp e
          (LeanIn.Net.BufReader.read reader payload.size.toUInt64)
        let echoOk ← checkViewReadBytes
          "socket-wss echo: the buffered read reassembles the two echoed frames"
          payload echoed
        let closed ← runStreamEA lp e (Socket.close sock)
        let closeOk ← checkViewCompleted
          "socket-wss echo: the view close completes the close handshake" closed
        let line ← peer.nextLine
        let lineOk ← checkEq
          "socket-wss echo: the peer observes the released carrier" "CLOSED" line
        pure (head && writeOk && flushOk && echoOk && closeOk && lineOk)
  pure (readCase && echoCase)

/-! ## Entry point -/

def locateCertificates (argument : Option String) : IO (Option String) := do
  let candidates : Array String :=
    (match argument with
     | some path => #[path]
     | none => #[]) ++
    (match ← IO.getEnv "WEBSOCKET_LEANIN_CERTIFICATES" with
     | some path => #[path]
     | none => #[]) ++
    #["peer/fixtures", "../transport-leanin/peer/fixtures",
      "packages/transport-leanin/peer/fixtures"]
  let mut found : Option String := none
  for candidate in candidates do
    if found.isNone then
      if ← System.FilePath.pathExists (System.FilePath.mk candidate / "ca.crt") then
        found := some candidate
  pure found

def runCases (executable : String) (certs : Option String) : IO UInt32 := do
  if !(← System.FilePath.pathExists executable) then do
    IO.println s!"FAIL peer: the loopback peer executable is missing at {executable}"
    IO.println
      s!"     build it with: cc -O2 -std=c11 -Wall -Wextra -o {executable} peer/peer.c -lssl -lcrypto"
    pure 1
  else do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let only? ← IO.getEnv "WEBSOCKET_LEANIN_CASE"
    let reportMissingCertificates (label : String) : IO Bool := do
      reportFailure label "no trusted certificate directory was found"
      pure false
    let tlsCases : List (String × IO Bool) :=
      match certs with
      | some directory =>
          [("wss", LeanIn.Runtime.withCarrierLoop fun lp => checkWss lp e executable directory),
           ("many-small-reads", LeanIn.Runtime.withCarrierLoop fun lp =>
             checkManySmallReads lp e executable directory),
           ("socket-wss", LeanIn.Runtime.withCarrierLoop fun lp =>
             checkSocketWss lp e executable directory)]
      | none =>
          [("wss", reportMissingCertificates "the wss case"),
           ("many-small-reads", reportMissingCertificates "the many-small-reads case"),
           ("socket-wss", reportMissingCertificates "the socket-wss case")]
    -- The cases in run order; this table is also the accepted `WEBSOCKET_LEANIN_CASE` vocabulary,
    -- so a selector that names no entry is refused before any case runs.
    let cases : List (String × IO Bool) := [
      ("valid", LeanIn.Runtime.withCarrierLoop fun lp => checkValid lp e executable),
      ("echo", LeanIn.Runtime.withCarrierLoop fun lp => checkEcho lp e executable),
      ("fragmented", LeanIn.Runtime.withCarrierLoop fun lp => checkFragmentedUtf8 lp e executable),
      ("fragment-limit", LeanIn.Runtime.withCarrierLoop fun lp => checkFragmentLimit lp e executable),
      ("fragment-header-limit", LeanIn.Runtime.withCarrierLoop fun lp => checkFragmentHeaderLimit lp e executable),
      ("empty-fragment-over", LeanIn.Runtime.withCarrierLoop fun lp => checkEmptyFragmentOver lp e executable),
      ("empty-fragment-at-bound", LeanIn.Runtime.withCarrierLoop fun lp => checkEmptyFragmentAtBound lp e executable),
      ("close-fragment-limit", LeanIn.Runtime.withCarrierLoop fun lp => checkCloseFragmentLimit lp e executable),
      ("close-byte-limit", LeanIn.Runtime.withCarrierLoop fun lp => checkCloseByteLimit lp e executable),
      ("close-invalid-utf8", LeanIn.Runtime.withCarrierLoop fun lp => checkCloseInvalidUtf8 lp e executable),
      ("many-fragments", LeanIn.Runtime.withCarrierLoop fun lp => checkManyFragments lp e executable),
      ("coalesced-frames", LeanIn.Runtime.withCarrierLoop fun lp => checkCoalescedFrames lp e executable),
      ("ping", LeanIn.Runtime.withCarrierLoop fun lp => checkPing lp e executable),
      ("close", LeanIn.Runtime.withCarrierLoop fun lp => checkPeerClose lp e executable),
      ("close-reply-failure", LeanIn.Runtime.withCarrierLoop fun lp => checkPeerCloseReplyFailure lp e executable),
      ("bad-accept", LeanIn.Runtime.withCarrierLoop fun lp => checkBadAccept lp e executable),
      ("http-version-10", LeanIn.Runtime.withCarrierLoop fun lp => checkHttpVersion10 lp e executable),
      ("oversized", LeanIn.Runtime.withCarrierLoop fun lp => checkOversized lp e executable),
      ("bad-utf8", LeanIn.Runtime.withCarrierLoop fun lp => checkBadUtf8 lp e executable),
      ("deadline", LeanIn.Runtime.withCarrierLoop fun lp => checkDeadline lp e executable),
      ("stop", LeanIn.Runtime.withCarrierLoop fun lp => checkStop lp e executable),
      ("disconnect", LeanIn.Runtime.withCarrierLoop fun lp => checkDisconnect lp e executable),
      ("busy", LeanIn.Runtime.withCarrierLoop fun lp => checkBusy lp e executable),
      ("socket-read", LeanIn.Runtime.withCarrierLoop fun lp => checkSocketRead lp e executable),
      ("socket-write", LeanIn.Runtime.withCarrierLoop fun lp => checkSocketWrite lp e executable),
      ("socket-ping", LeanIn.Runtime.withCarrierLoop fun lp => checkSocketPing lp e executable),
      ("socket-peer-close", LeanIn.Runtime.withCarrierLoop fun lp =>
         checkSocketPeerClose lp e executable),
      ("socket-eof", LeanIn.Runtime.withCarrierLoop fun lp => checkSocketEof lp e executable),
      ("socket-bad-utf8", LeanIn.Runtime.withCarrierLoop fun lp =>
         checkSocketBadUtf8 lp e executable),
      ("socket-close-handshake", LeanIn.Runtime.withCarrierLoop fun lp =>
         checkSocketCloseHandshake lp e executable),
      ("close-release-retry", LeanIn.Runtime.withCarrierLoop fun lp =>
         checkCloseReleaseRetry lp e),
      ("close-primary-and-release-failure", LeanIn.Runtime.withCarrierLoop fun lp =>
         checkClosePrimaryAndReleaseFailure lp e),
      ("connect-stream-release-failure", LeanIn.Runtime.withCarrierLoop fun lp =>
         checkConnectStreamReleaseFailure lp e),
      ("transport-failure-release", LeanIn.Runtime.withCarrierLoop fun lp =>
         checkTransportFailureRelease lp e)] ++ tlsCases
    let wants (name : String) : Bool :=
      match only? with
      | some requested => requested == name
      | none => true
    let runSelected : IO UInt32 := do
      let mut ok := true
      for (name, action) in cases do
        if wants name then
          ok := (← action) && ok
      LeanIn.Runtime.Io.stop
      IO.println (if ok then
        "PASS websocket-leanin: all cases passed"
      else
        "FAIL websocket-leanin: one or more cases failed")
      pure (if ok then 0 else 1)
    match only? with
    | some requested =>
        if cases.any (fun entry => entry.1 == requested) then
          runSelected
        else do
          let supported := String.intercalate ", " (cases.map (fun entry => entry.1))
          reportFailure "WEBSOCKET_LEANIN_CASE"
            s!"{reprStr requested} is not a supported case name; supported names are: {supported}"
          pure 1
    | none => runSelected

def run (args : List String) : IO UInt32 := do
  match args with
  | executable :: rest => do
      let certs ← locateCertificates (rest.head?)
      runCases executable certs
  | [] => do
      IO.println
        "FAIL artifacts: pass the loopback peer executable as the first argument"
      IO.println
        "     build it with: cc -O2 -std=c11 -Wall -Wextra -o /tmp/websocket-leanin-peer peer/peer.c -lssl -lcrypto"
      pure 1

end WebSocketLeaninCheck

def main (args : List String) : IO UInt32 := WebSocketLeaninCheck.run args

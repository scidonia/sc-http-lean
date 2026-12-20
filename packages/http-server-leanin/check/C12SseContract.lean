/-
  C12: the pinned `serveH1CarrierGroupPinnedStreaming` route serves an event stream while another connection is served.

  Actor: a consumer of `http-server-leanin` that supplies its own handler context and a
  `PinnedStreamingHandler`, and a repository-local loopback client with a carrier loop and executor of its
  own.

  Boundary: the public group-carrier `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` route, bound on `127.0.0.1` and
  running its own carriers. Every exchange is a real loopback TCP exchange; the only doubles are
  the handler's in-memory bodies and the producer's gate. The client's loop and executor are its
  own, so the server's single carrier is the only carrier the scenario constrains. No external
  network, model, or file is used, and the only real-time use is the watchdog's bounded release,
  which asserts no elapsed-time value.

  Given: one server executor running the route on a single carrier, so a route that parks that
  carrier inside a body-source pull has no second carrier to serve the other connection from; the
  route's blocking pool is where the producer's pull may wait instead. The handler answers
  `/events` with an unknown-length `Sse.bodySource` that yields the first event immediately, then
  blocks on a gate until it is released, then yields the second event and ends. It answers
  `/rest` with a finite body whose status and bytes the assertions name. The client has its own
  one-worker executor and carrier loop, so a request it sends reaches the listener while the
  event producer is still gated.

  When: the client thread opens connection A and sends the event-stream request; it reads with the
  shared incremental response decoder until the head and the first chunk's body have arrived. It
  confirms the gate is still closed, then opens connection B on the same listener, sends the REST
  request while the producer is still gated, and reads its response to its framed end.

  Then:
    Head — the parsed head carries exactly `Content-Type: text/event-stream`,
           `Cache-Control: no-cache`, and `Transfer-Encoding: chunked`, and no `Content-Length`.
    First chunk — the decoded body at that point is exactly the bytes of the first event the
           source was built to emit, not a textual match on the raw wire, and it parses to that
           event's fields (`notice`, `first`, `s2-first`); the bytes received after the head's
           terminating CRLFCRLF are exactly one complete chunk frame holding those event bytes
           and nothing else.
    Opened — the route opened the response body source before pulling the stream, recorded by a
           non-blocking marker the wrapped `openReader` sets.
    Independence — the REST request is sent while the producer is still gated: the gate is read
           immediately before the send and must be closed, so a run whose gate had already been
           released cannot claim independence. The REST response then completes with the
           handler's status and body bytes while the event producer is still gated: the ordering
           assertion is that the gate had not been released when the REST exchange completed, so
           a route that only serves the REST request after the event stream finishes fails it.
    Completion — after the gate is released, the same decoder reports the stream's terminal
           chunk and the decoded body is the two events in order, while the received bytes are
           the two events' complete chunk frames followed by the terminal zero chunk.

  Why: the route is the supported way to serve an HTTP handler over LeanIn, and an event stream
  is the shape that keeps a response body open indefinitely. A route that runs a blocking body
  callback on its only carrier cannot serve a second connection until the first body ends, which
  no amount of framing correctness reveals.

  The event bytes are this check's interim literal serialisation of an event, and the wire framing
  is asserted against the chunk framing the route writes: a lowercase hexadecimal size line, CRLF,
  the event bytes, CRLF, with the terminal zero chunk closing the body. The first chunk is parsed
  by the check's own interim `parseEvent`, the local stand-in for `Http.Sse.Parser.feed`, so the
  first event's fields are asserted from the received bytes rather than only from their literal
  bytes. Once the `Http.Sse` codec module lands in this tree, that local parse is replaced by
  `Http.Sse.Parser.feed` and the first-event assertion is re-bound to `Http.Sse.serialize`, with
  the event-field assertion then binding the fields of S1's own `Http.Sse.Event` instead of this
  check's interim triple; it imports no such module today. The head-before-source ordering — that
  the response head is written before the body source is opened — is not re-proved here. `C6b`'s
  `openReader` returns immediately and its failure is in `BodyReader.next`, so what `C6b` pins is
  the order of the head and a piece
  against that later failure. The clause therefore rests on that limited reading together with
  the route's own sequential order: `writeResponsePinned` (`Server.lean:1055`) sends the encoded
  head before it opens the body source and pulls it.

  Run from the package directory:
    lake build http-server-leanin-c12-check && timeout --kill-after=1s 40s lake exe http-server-leanin-c12-check
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import Std.Sync.Mutex

open Http
open Http.Server

namespace C12SseContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def reportPass (label : String) : IO Unit :=
  IO.println s!"PASS {label}"

def checkEq (label : String) (expected actual : Nat) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {expected}, got {actual}"
    pure false

def checkEqString (label : String) (expected actual : String) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, got {reprStr actual}"
    pure false

/-- A readable rendering of body bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-- The parsed event's fields, compared as the triple the interim parser reports. -/
def checkEqEvent (label : String) (expected actual : String × String × String) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, got {reprStr actual}"
    pure false

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- One field section carries exactly one field of this name, with this value. The count is part
of the assertion: a duplicated field is not the same response as a single one. -/
def checkSingleHeader (label name expected : String) (headers : Array Header) : IO Bool := do
  let values := Http.Wire.headerValues headers name
  if values.size == 1 && values[0]! == expected then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"expected exactly one {name} field {reprStr expected}, got {values.toList}"
    pure false

/-! ## The wire framing the route writes

  A nonempty body piece is written as one chunk: its byte count in lowercase hexadecimal, CRLF,
  the piece, CRLF. The body ends with the terminal zero chunk. The route's own size-line writer is
  private, so this check spells the same encoding out and compares the received bytes with it. -/

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

/-- A byte count as lowercase hexadecimal digits, most significant first. -/
def hexDigits (n : Nat) : String :=
  let rec go (n : Nat) (acc : List Char) : List Char :=
    if n < 16 then hexDigit n :: acc
    else go (n / 16) (hexDigit (n % 16) :: acc)
  String.ofList (go n [])

/-- One nonempty piece as the route frames it on a chunked connection. -/
def chunkFrame (piece : ByteArray) : ByteArray :=
  (hexDigits piece.size ++ "\r\n").toUTF8 ++ piece ++ "\r\n".toUTF8

/-- The terminal zero chunk that closes a chunked body. -/
def terminalChunk : ByteArray := "0\r\n\r\n".toUTF8

/-- The bytes a received response carries after its head's terminating CRLFCRLF, or `none` while
the head is still incomplete. -/
def afterHead (wire : ByteArray) : Option ByteArray :=
  Id.run do
    let mut index := 0
    while index + 4 <= wire.size do
      if wire[index]! == 13 && wire[index + 1]! == 10
          && wire[index + 2]! == 13 && wire[index + 3]! == 10 then
        return some (wire.extract (index + 4) wire.size)
      index := index + 1
    return none

/-! ## The event gate

  A producer that blocks until the check releases it. A `Std.Mutex`-and-`Std.Condvar` pair is the
  gate itself: the release runs under the lock and wakes every waiter, and the wait re-checks the
  flag under that same lock, so a release that lands before a wait is not lost. -/

structure EventGate where
  state : Std.Mutex Bool
  cv : Std.Condvar

def EventGate.new : IO EventGate := do
  pure { state := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

def EventGate.release (gate : EventGate) : IO Unit :=
  gate.state.atomically do
    set true
    gate.cv.notifyAll

def EventGate.isReleased (gate : EventGate) : IO Bool :=
  gate.state.atomically do
    get

def EventGate.wait (gate : EventGate) : IO Unit :=
  gate.state.atomicallyOnce gate.cv (pred := do pure (← get)) (k := pure ())

/-- The real-time ceiling after which the watchdog releases the gate. It exists only so a route
that parks its carrier inside the producer fails its ordering assertion instead of leaving the
check to be killed by the outer timeout; the only real-time use in this check is that bounded
release, which asserts no elapsed-time value. -/
def watchdogCeilingMs : UInt32 := 10000

/-- Release the gate once the ceiling has passed, unless the check already released it. -/
def startWatchdog (gate : EventGate) : IO (Task (Except IO.Error Unit)) :=
  IO.asTask do
    IO.sleep watchdogCeilingMs
    gate.release

/-! ## The interim event parser

  The local stand-in for `Http.Sse.Parser.feed` until the `Http.Sse` codec module lands in this
  tree. It parses exactly one event out of the bytes a reader received: the `event:`, `data:` and
  `id:` fields, each with one optional leading space after the colon, and the blank line that
  terminates the event's field section. The defaults are the event-stream defaults: `message` for
  the type, and empty data and id. -/

/-- The value of one `name:` field, with one optional leading space after the colon. -/
def fieldValue (line name : String) : Option String :=
  match line.dropPrefix? (name ++ ":") with
  | none => none
  | some value =>
      let value := value.toString
      some (if value.startsWith " " then (value.drop 1).toString else value)

/-- Parse exactly one event from the bytes received for it. The field section must be terminated
by a blank line; a chunk that ends inside the event is not an event. This is the interim stand-in
for `Http.Sse.Parser.feed`. -/
def parseEvent (bytes : ByteArray) : Except String (String × String × String) := do
  let text ← match String.fromUTF8? bytes with
    | some text => pure text
    | none => throw "the event bytes are not UTF-8"
  unless text.endsWith "\r\n\r\n" || text.endsWith "\n\n" do
    throw "the event's field section is not terminated by a blank line"
  -- Splitting on LF and stripping a trailing CR accepts both the CRLF this stream uses and a
  -- lone LF. With the final newline, the split leaves one empty element after it and one for the
  -- terminating blank line; the fields are what precedes those two.
  let lines := (text.splitOn "\n").map fun line =>
    if line.endsWith "\r" then (line.dropEnd 1).toString else line
  let fields := lines.dropLast.dropLast
  let parseField (fields : String × String × String) (line : String) :
      String × String × String :=
    let (eventType, data, lastEventId) := fields
    match fieldValue line "event" with
    | some value => (value, data, lastEventId)
    | none =>
      match fieldValue line "data" with
      | some value => (eventType, value, lastEventId)
      | none =>
        match fieldValue line "id" with
        | some value => (eventType, data, value)
        | none => fields
  pure (fields.foldl parseField ("message", "", ""))

/-! ## The event source and the served handler -/

/-- Run one plain `IO` action from a pinned step and resume the pinned computation on the
connection's carrier with its result. The handler builds its producer with ordinary `IO`, so it
crosses to the shared side and back through the public crossings. -/
def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

/-- The first event, serialised by the check. The source yields these exact bytes as its first
piece, so the first-chunk assertion binds to the value the producer was built with, and the
parsed-event assertion reads the three fields back out of them. -/
def firstEvent : ByteArray :=
  "event: notice\r\ndata: first\r\nid: s2-first\r\n\r\n".toUTF8

/-- The second event, serialised by the check; it is only produced after the gate is released. -/
def secondEvent : ByteArray := "data: second\r\n\r\n".toUTF8

/-- The finite body the `/rest` target answers with. -/
def restBody : ByteArray := "C12-rest-body".toUTF8

/-- The `/rest` response whose status and body the REST assertions read. -/
def restResponse : Http.Server.Response :=
  { status := { code := 200 },
    body := some { length := some restBody.size, openReader := do
      let consumed ← IO.mkRef false
      pure { next := do
        let already ← consumed.modifyGet fun done => (done, true)
        if already || restBody.isEmpty then pure .end
        else pure (.piece restBody) } } }

/-- A producer for one event stream: the first event immediately, then the second only after the
gate is released, then the end. The gate is shared by the handler and the check; the step counter
belongs to this producer, so a second stream would get its own. -/
def eventProducer (gate : EventGate) : IO (IO (Option ByteArray)) := do
  let step ← IO.mkRef (0 : Nat)
  pure do
    let current ← step.modifyGet fun n => (n, n + 1)
    match current with
    | 0 => pure (some firstEvent)
    | 1 => do
        gate.wait
        pure (some secondEvent)
    | _ => pure none

/-- The handler records that the route opened the event response's body source, then hands over the
source's own reader. The marker is a plain reference written once before the first pull, so it
neither waits for nor blocks the route. -/
def handler (gate : EventGate) (opened : IO.Ref Bool) :
    HttpServerLeanin.PinnedStreamingHandler Unit :=
  fun _context request => do
    if request.head.target == "/events" then do
      let producer ← pinnedIO (eventProducer gate)
      let source := HttpServerLeanin.Sse.bodySource producer
      pure { status := { code := 200 },
             headers := HttpServerLeanin.Sse.headers,
             body := some { length := source.length,
                            openReader := do
                              opened.set true
                              source.openReader } }
    else if request.head.target == "/rest" then
      pure restResponse
    else
      pure { status := { code := 404 } }

def eventsRequest : ByteArray :=
  "GET /events HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

def restRequest : ByteArray :=
  "GET /rest HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

/-! ## The loopback client -/

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Put a transport-channel client operation on this check's `IO.Error` channel. -/
def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-- Run one of this check's `IO` helpers inside the carrier program. -/
def liftCheck {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  monadLift action

/-! ## Incremental response reads

  The decoder is fed one received run at a time and its decoded body bytes are accumulated, so a
  checkpoint can be asserted on parsed state — the head, the bytes actually decoded so far, and
  the raw bytes received — rather than on a prefix of the raw wire. -/

/-- One incremental read in progress: the decoder's continuation, the body bytes decoded so far,
the raw bytes received so far, and whether the decoder reported the terminal chunk or the peer
closed. -/
structure WireRead where
  state : Http.Wire.DecoderState
  body : ByteArray
  /-- Every byte received on the connection so far, head and framing included. -/
  raw : ByteArray := .empty
  ended : Bool := false
  closed : Bool := false

def WireRead.initial : WireRead :=
  { state := Http.Wire.DecoderState.initialFor .get, body := .empty }

/-- Feed received runs to the shared response decoder until `enough` holds or the response ends.
A framing error is a route failure with its detail, not a partial observation. -/
partial def readResponse (client : LeanIn.Net.Tcp.Client) (read : WireRead)
    (enough : WireRead → Bool) : LeanIn.Task.EAsync IO.Error WireRead := do
  if read.ended || read.closed || enough read then pure read
  else
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => pure { read with closed := true }
    | some bytes =>
        let raw := read.raw ++ bytes
        match Http.Wire.Decoder.step {} read.state bytes with
        | .needMore next => readResponse client { read with state := next, raw } enough
        | .data data next =>
            -- `.complete` is where the decoder is once the body's last framing unit has been
            -- consumed: for a chunked body that is the terminal zero chunk. One further step
            -- with no input reports it as terminal, which the next turn of this loop observes
            -- through `ended` without waiting for the peer to close.
            let done := read.ended || next.phase == .complete
            readResponse client
              { read with state := next, body := read.body ++ data, raw, ended := done } enough
        | .terminal _ => readResponse client { read with raw, ended := true } enough
        | .error error =>
            throw (.userError s!"the served response does not parse: {reprStr error}")

/-! ## The pinned route and the client -/

/-- The route's published address, or the outcome of the task that was starting it. The state is
written once under this lock, so a waiter sees either the address or the terminal outcome. -/
structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

/-- Record the route task's terminal outcome when it ends before publishing an address, so a
waiter cannot block on a route that has already stopped. A published address wins; later outcomes
leave it untouched. -/
def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

/-- The message the startup handshake reports when the route task completes successfully without
publishing an address. -/
def Announce.earlyCompletionMessage : String :=
  "the route terminated before publishing its bound address"

def Announce.earlyCompletionError : IO.Error := .userError Announce.earlyCompletionMessage

/-- Observe the route task's own completion and settle the announcement when it stops before
publishing an address, so the startup wait wakes instead of blocking on a route that has already
stopped. A published address wins, so a late completion changes nothing. -/
def Announce.watch (announce : Announce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () =>
          Announce.fail announce
            Announce.earlyCompletionError
      | .error error => Announce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

/-- Wait for the route's bound address or the exact failure of a route that stopped first. -/
def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))


/-- Serve `handler` through the public group-carrier `serveH1CarrierGroupPinnedStreaming` route on a fresh single-carrier
executor, run the client program on a carrier loop and executor of its own against the published
address, release the event gate on every outcome, and return the client's result once the route
and the client have both finished. `connections` bounds the route's accepts: the event stream and
the REST request are its two connections.

The route's carrier is the only server-side carrier, so a route that parks it inside the
producer cannot serve the REST request. The gate release before waiting for the route is what
lets a failed client run still drain the parked producer on the failure path. -/
def withPinnedRoute {α : Type} (gate : EventGate) (connections : Nat)
    (handler : HttpServerLeanin.PinnedStreamingHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor () 1 (LeanIn.Runtime.loopback 0) handler
          (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => pure (Except.error error)
  | .ok address => do
    let port :=
      match address with
      | .v4 bound => bound.port.toNat
      | .v6 bound => bound.port.toNat
    let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error α ← try
          LeanIn.Runtime.runOn loop clientExecutor (client port)
        catch error =>
          pure (.error error)
      clientExecutor.stop
      pure result
    gate.release
    match outcome with
    | .error error =>
        -- A client-side failure ends the run: the pinned route's own executor is the only thing
        -- that retires its listener, so stop it and await the route task before returning. The
        -- route's shutdown outcome is expected here and must not replace the client's error.
        executor.stop
        let _ ← IO.wait server
        let finished ← IO.hasFinished server
        if finished then do
          LeanIn.Runtime.Io.stop
          pure (.error error)
        else
          pure (.error
            (.userError "the pinned route task had not finished after the client error"))
    | .ok value =>
        let served : Except IO.Error Unit ← match ← IO.wait server with
          | .ok () => pure (.ok ())
          | .error error => pure (.error error)
        LeanIn.Runtime.Io.stop
        match served with
        | .ok () => pure (.ok value)
        | .error error => pure (.error error)

/-! ## A client error retires the published route -/

/-- The exact message the sentinel client's error carries. -/
def clientErrorSentinelMessage : String :=
  "the client failed before sending a request"

/-- The sentinel is a `userError`; this binds the constructor and its exact message, so a route
shutdown error or any other client failure is not mistaken for it. -/
def isClientErrorSentinel (error : IO.Error) : Bool :=
  match error with
  | .userError message => message == clientErrorSentinelMessage
  | _ => false

/-- The response the sentinel check's handler would serve if a request reached it. -/
def sentinelHandler : HttpServerLeanin.PinnedStreamingHandler Unit :=
  fun _ _ => pure { status := { code := 200 } }

/-- A valid request used only to complete a probe connection the route unexpectedly accepted. -/
def sentinelDrainRequest : ByteArray :=
  "GET /cleanup-drain HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

/-- Read a probe connection to its end. -/
def sentinelReadToEnd (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- Complete one valid exchange on a connection that should not have been accepted, so a bounded
route can finish its remaining accept before the check reports the refusal failure. -/
def drainSentinelProbe (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.send client sentinelDrainRequest
  let _ ← sentinelReadToEnd client
  LeanIn.Net.Tcp.close client

/-- Whether a fresh connection to the announced port is refused with the transport's
`ECONNREFUSED` cause after the helper returned. A connection that is unexpectedly accepted is
drained with one valid exchange before the refusal is reported false. -/
def probeRetired (port : Nat) : IO Bool := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let refused ← LeanIn.Runtime.withCarrierLoop fun loop => do
    let connected ← LeanIn.Runtime.runOn loop executor
      (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
    match connected with
    | .error (.connect message) => pure (message.contains "ECONNREFUSED")
    | .error _ => pure false
    | .ok client => do
        let _ ← LeanIn.Runtime.runOn loop executor (drainSentinelProbe client)
        pure false
  executor.stop
  pure refused

/-- A client error must retire the published route before it reaches the caller: the helper
releases the event gate first, stops the route's exact executor, awaits its task and asserts the
task is finished, then returns the sentinel unchanged, and no fresh connection to the announced
port succeeds afterwards. -/
def runClientErrorCleanup : IO Bool := do
  let sentinelLabel :=
    "cleanup: a client error is returned unchanged after the published route is retired"
  let refusalLabel :=
    "cleanup: the published route refuses a new connection after the client error"
  let gate ← EventGate.new
  let portRef ← IO.mkRef (none : Option Nat)
  let client : Nat → LeanIn.Task.EAsync IO.Error Unit := fun port => do
    monadLift (portRef.set (some port) : IO Unit)
    -- The announced route accepts this control connection before the client's error, so the
    -- refusal probe cannot pass merely because the route never became reachable.
    let control ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
    LeanIn.Net.Tcp.close control
    throw (.userError clientErrorSentinelMessage)
  let outcome ← withPinnedRoute gate 2 sentinelHandler client
  let sentinelOk :=
    match outcome with
    | .error error => isClientErrorSentinel error
    | .ok _ => false
  if sentinelOk then
    IO.println s!"PASS {sentinelLabel}"
  else do
    reportFailure sentinelLabel
      (match outcome with
       | .error error => s!"the helper returned {error}"
       | .ok _ => "the helper returned a value instead of the client's error")
  let port? ← portRef.get
  let refusedOk ← match port? with
    | some port => probeRetired port
    | none => pure false
  if refusedOk then
    IO.println s!"PASS {refusalLabel}"
  else do
    reportFailure refusalLabel
      (match port? with
       | some _ => "the announced port still accepted a connection after the helper returned"
       | none => "the client never observed a published address")
  pure (sentinelOk && refusedOk)

/-! ## The check's assertions -/

/-- The parsed head and the first chunk's body agree with the event-stream response the handler
built. -/
def checkEventStreamHead (read : WireRead) : IO Bool := do
  match read.state.head? with
  | none => do
      reportFailure "C12: the event stream response head is parsed" "no response head was decoded"
      pure false
  | some head => do
      let statusOk ←
        checkEq "C12: the event stream response status is 200" 200 head.status.code
      let contentTypeOk ← checkSingleHeader
        "C12: the event stream declares Content-Type: text/event-stream"
        "content-type" "text/event-stream" head.headers
      let cacheOk ← checkSingleHeader
        "C12: the event stream declares Cache-Control: no-cache"
        "cache-control" "no-cache" head.headers
      let encodingOk ← checkSingleHeader
        "C12: the event stream is chunked" "transfer-encoding" "chunked" head.headers
      pure (statusOk && contentTypeOk && cacheOk && encodingOk)

/-- The bytes the route sent for the first event: exactly one complete chunk frame after the
head, so the piece left the route as a single chunk and nothing had been written after it. -/
def checkFirstChunkWire (read : WireRead) : IO Bool := do
  match afterHead read.raw with
  | none => do
      reportFailure "C12: the first chunk is exactly one complete chunk on the wire"
        s!"the received bytes carry no head terminator: {describeBytes read.raw}"
      pure false
  | some wireBody =>
      checkEqBytes "C12: the first chunk is exactly one complete chunk on the wire"
        (chunkFrame firstEvent) wireBody

/-- The bytes the route sent over the whole stream: each gated piece as its own complete chunk in
order, then the terminal zero chunk, with nothing between them. -/
def checkStreamWire (read : WireRead) : IO Bool := do
  match afterHead read.raw with
  | none => do
      reportFailure "C12: the event stream's chunks are each complete and in order on the wire"
        s!"the received bytes carry no head terminator: {describeBytes read.raw}"
      pure false
  | some wireBody =>
      checkEqBytes "C12: the event stream's chunks are each complete and in order on the wire"
        (chunkFrame firstEvent ++ chunkFrame secondEvent ++ terminalChunk) wireBody

def checkRestResponse (parsed : Http.Wire.ResponseHead × ByteArray) : IO Bool := do
  let (head, body) := parsed
  let statusOk ← checkEq
    "C12: the REST response status is the handler's" restResponse.status.code head.status.code
  let bodyOk ← checkEqBytes
    "C12: the REST response body is the handler's" restBody body
  pure (statusOk && bodyOk)

/-! ## The client program -/

/-- The first checkpoint's stopping condition: the head has parsed and the first chunk's whole
frame — its size line, its data, and its data terminator — has been consumed. The route writes
nothing after that frame until the producer is released, so the raw bytes are then exactly one
chunk frame. -/
def firstChunkComplete (read : WireRead) : Bool :=
  read.state.head?.isSome && read.body.size >= firstEvent.size
    && read.state.phase == .chunkSize

def client (gate : EventGate) (opened : IO.Ref Bool) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Bool := do
  -- Connection A: the event stream, read up to the first complete chunk.
  let sse ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send sse eventsRequest
  let first ← readResponse sse WireRead.initial firstChunkComplete
  let headOk ← liftCheck (checkEventStreamHead first)
  let firstChunkOk ← liftCheck
    (checkEqBytes "C12: the first chunk body is exactly the first event's bytes"
      firstEvent first.body)
  -- The interim parse reads the fields back out of the received bytes, so the parsed-event
  -- evidence does not rest on the literal alone.
  let eventFieldsOk ← liftCheck do
    match parseEvent first.body with
    | .error detail => do
        reportFailure "C12: the first chunk parses to the event's fields"
          s!"the received first chunk does not parse: {detail}"
        pure false
    | .ok fields =>
        checkEqEvent "C12: the first chunk parses to the event's fields"
          ("notice", "first", "s2-first") fields
  let firstWireOk ← liftCheck (checkFirstChunkWire first)
  let openedNow ← liftCheck opened.get
  let openedOk ←
    if openedNow then do
      liftCheck (reportPass "C12: the route opened the response body source")
      pure true
    else do
      liftCheck (reportFailure "C12: the route opened the response body source"
        "the body source's openReader had not run when the first chunk was observed")
      pure false
  let stillOpenOk ←
    if first.ended || first.closed then do
      liftCheck (reportFailure "C12: the event stream is still open when the REST request is sent"
        "the event stream ended before the REST exchange started")
      pure false
    else do
      liftCheck (reportPass "C12: the event stream is still open when the REST request is sent")
      pure true
  -- The gate must still be closed at the moment the REST request goes out: a run whose gate had
  -- already been released would no longer show a serving route independent of the event stream.
  let releasedBeforeSend ← liftCheck gate.isReleased
  let preSendOk ←
    if releasedBeforeSend then do
      liftCheck (reportFailure
        "C12: the event producer is still blocked when the REST request is sent"
        "the event gate had already been released before the REST request was sent")
      pure false
    else do
      liftCheck (reportPass
        "C12: the event producer is still blocked when the REST request is sent")
      pure true
  -- Connection B: a REST request on the same listener while the producer is still gated. The
  -- response is read to its framed end: the pinned route may defer a connection's close behind a
  -- suspended body pull, so completion is the decoded response, not end-of-stream.
  let rest ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send rest restRequest
  let restRead ← readResponse rest WireRead.initial
    (fun read => read.ended || read.state.phase == .complete)
  let restOk ← liftCheck do
    match restRead.state.head? with
    | none => do
        reportFailure "C12: the REST response completes while the event producer is blocked"
          "the REST response head was not delivered"
        pure false
    | some head => checkRestResponse (head, restRead.body)
  -- The REST response's Content-Length is the affirmative control for the same field detector
  -- the event-stream absence assertion uses. It runs first, and the absence is judged only when
  -- the positive detector found the field it was built to find.
  let restLengthOk ← liftCheck do
    match restRead.state.head? with
    | none => do
        reportFailure
          "C12: the REST response Content-Length binds to the byte count of the body the handler yields"
          "the REST response head was not delivered"
        pure false
    | some head =>
        checkSingleHeader
          "C12: the REST response Content-Length binds to the byte count of the body the handler yields"
          "content-length" (toString restBody.size) head.headers
  let eventLengthOk ← liftCheck do
    if restLengthOk then
      match first.state.head? with
      | none => do
          reportFailure "C12: the event stream carries no Content-Length"
            "no response head was decoded"
          pure false
      | some head =>
          checkEq
            "C12: the event stream carries no Content-Length" 0
            (Http.Wire.headerValues head.headers "content-length").size
    else
      pure false
  let released ← liftCheck gate.isReleased
  let orderingOk ←
    if released then do
      liftCheck (reportFailure
        "C12: the REST response completes while the event producer is still blocked"
        "the REST response arrived only after the event gate had been released, so the event \
         stream held the route")
      pure false
    else do
      liftCheck (reportPass
        "C12: the REST response completes while the event producer is still blocked")
      pure true
  -- Release the producer and finish the event stream on the same decoder.
  liftCheck gate.release
  let final ← readResponse sse first (fun read => read.ended)
  let secondChunkOk ← liftCheck
    (checkEqBytes "C12: the event stream body is the two events in order"
      (firstEvent ++ secondEvent) final.body)
  let finalWireOk ← liftCheck (checkStreamWire final)
  let terminalOk ←
    if final.ended then do
      liftCheck (reportPass "C12: the event stream ends with the terminal chunk")
      pure true
    else do
      liftCheck (reportFailure "C12: the event stream ends with the terminal chunk"
        "the decoder did not report a terminal chunk before the connection closed")
      pure false
  -- Both connections have finished their exchanges; closing them here retires the client loop's
  -- readers before the loop itself is released.
  LeanIn.Net.Tcp.close sse
  LeanIn.Net.Tcp.close rest
  pure (headOk && firstChunkOk && eventFieldsOk && firstWireOk && openedOk && stillOpenOk
    && preSendOk && restOk && restLengthOk && eventLengthOk && orderingOk && secondChunkOk
    && finalWireOk && terminalOk)

/-- Deterministic, socket-free checks of the startup handshake: a published address wins over a
later terminal outcome; a completed route task's failure reaches the waiter exactly; and a
completed success without an address reports the explicit early-completion failure. -/
def runStartupHandshake : IO Bool := do
  let address := LeanIn.Runtime.loopback 12345
  let publishedAnnounce ← Announce.new
  Announce.publish publishedAnnounce address
  Announce.fail publishedAnnounce (.userError "a later terminal outcome")
  let published ← Announce.wait publishedAnnounce
  let publishedOk ←
    match published with
    | .ok actual =>
        if actual == address then do
          IO.println "PASS startup handshake: a published address wins over a later failure"
          pure true
        else do
          reportFailure "startup handshake: a published address wins over a later failure"
            "wait returned a different address"
          pure false
    | .error error => do
        reportFailure "startup handshake: a published address wins over a later failure"
          s!"wait returned the error {error}"
        pure false
  let routeTask ← IO.asTask (do
      (throw (.userError "route startup failure") : IO Unit))
  let _ ← IO.wait routeTask
  let routeAnnounce ← Announce.new
  Announce.watch routeAnnounce routeTask
  let route ← Announce.wait routeAnnounce
  let routeOk ←
    match route with
    | .error (.userError message) =>
        if message == "route startup failure" then do
          IO.println "PASS startup handshake: a route task failure reaches the waiter exactly"
          pure true
        else do
          reportFailure "startup handshake: a route task failure reaches the waiter exactly"
            s!"wait returned the message {reprStr message}"
          pure false
    | .error error => do
        reportFailure "startup handshake: a route task failure reaches the waiter exactly"
          s!"wait returned {error}"
        pure false
    | .ok _ => do
        reportFailure "startup handshake: a route task failure reaches the waiter exactly"
          "wait returned an address"
        pure false
  let successTask ← IO.asTask (do (pure () : IO Unit))
  let _ ← IO.wait successTask
  let successAnnounce ← Announce.new
  Announce.watch successAnnounce successTask
  let completed ← Announce.wait successAnnounce
  let earlyOk ←
    match completed with
    | .error (.userError message) =>
        if message == Announce.earlyCompletionMessage then do
          IO.println "PASS startup handshake: a completed success without an address reports early completion"
          pure true
        else do
          reportFailure
            "startup handshake: a completed success without an address reports early completion"
            s!"wait returned the message {reprStr message}"
          pure false
    | .error error => do
        reportFailure
          "startup handshake: a completed success without an address reports early completion"
          s!"wait returned {error}"
        pure false
    | .ok _ => do
        reportFailure
          "startup handshake: a completed success without an address reports early completion"
          "wait returned an address"
        pure false
  pure (publishedOk && routeOk && earlyOk)

end C12SseContract

open C12SseContract

def main : IO UInt32 := do
  let gate ← EventGate.new
  let opened ← IO.mkRef false
  let _watchdog ← startWatchdog gate
  let ok ←
    match ← withPinnedRoute gate 2 (handler gate opened) (client gate opened) with
    | .error error => do
        reportFailure "C12: the SSE and REST exchanges complete on the served route"
          s!"the route failed: {error}"
        pure false
    | .ok ok => pure ok
  let handshake ← runStartupHandshake
  let cleanup ← runClientErrorCleanup
  let passed := ok && handshake && cleanup
  if passed then
    IO.println "C12 SSE server contract: all assertions passed"
  else
    IO.println "C12 SSE server contract: at least one assertion failed"
  -- The watchdog is still sleeping out its ceiling. It exists to bound a route that parks its
  -- carrier, not to delay a finished run, so the process ends here instead of waiting for it.
  (← IO.getStdout).flush
  IO.Process.exit (if passed then 0 else 1)

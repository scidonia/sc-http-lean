/-
  One public `serveH1CarrierGroupPinnedStreamingUpgrade` route serves a server-sent event stream, an ordinary REST response,
  and a live WebSocket handover on the same listener, interleaved.

  Actor: a consumer of `http-server-leanin` that supplies its own handler context and a
  `PinnedStreamingUpgradeHandler`, and a repository-local loopback client with a carrier loop and executor
  of its own.

  Boundary: the public group-carrier `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade` route, bound on `127.0.0.1`
  and running its own carrier. Every exchange is a real loopback TCP exchange: no direct call
  reaches the executor or the handler, and no external peer, model, network, or file is used. The
  only doubles are the check-owned in-process event producer and its gate, and the finite
  in-memory REST body.

  Given: the handler routes `/events` to `HttpServerLeanin.Sse.headers` and `Sse.bodySource` over a
  producer that yields its first event immediately, blocks its second pull on a check-owned
  `Std.Mutex`/`Std.Condvar` gate, then yields its second event and ends. It routes `/rest` to a
  fixed status-200 response with named body bytes. It routes `/ws` through
  `Http.WebSocket.Handshake.validateServerRequest`, forms the 101 fields from the returned
  `acceptValue` and `selectedProtocol`, and hands the connection to a continuation over the public
  `UpgradeChannel.recv`/`UpgradeChannel.send` that decodes with `Http.WebSocket.decodeClient` and
  echoes with `Http.WebSocket.encodeServer`; the client uses the client-direction
  `Http.WebSocket.encode` and `Http.WebSocket.decode`. The producer gate lets the first event
  through and blocks the second pull.

  When: the client reads the SSE head and first chunk with the gate closed, then starts a separate
  incremental client read for the next SSE body bytes, synchronized on a marker the read task
  resolves immediately before its next socket read. It opens the WebSocket on the same listener,
  parses the 101, completes one actual masked-client/unmasked-server frame round-trip, sends and
  parses `/rest` while the SSE producer is still gated and the WebSocket is still open, then
  completes a second frame round-trip on that same WebSocket. No client action releases the SSE
  producer before the ordered checks, and the client sends no close frame.

  Then, in order: the parsed SSE head, first chunk, and its parsed event fields are asserted; the
  parsed 101 fields are asserted against the recorded result of
  `Http.WebSocket.Handshake.validateServerRequest`; both actual frame round-trips are asserted;
  and the parsed REST status, body, and length are asserted. Before any absence assertion,
  `LeanIn.Task.Join.value?` must report a completed control task and `EventGate.isReleased` must
  report a released control gate. The next-SSE-read start marker must be confirmed, and then the
  same read task must still be pending (`Join.value? = none`) while the producer gate is still
  closed through the parsed REST response and the post-REST WebSocket frame. If any positive
  exchange fails, the check reports it and does not claim the overlap absence. Only after those
  checks is the producer released: both detectors must then report completion and release, and the
  same read task must have decoded the exact second event and consumed the exact second chunk and
  terminal chunk, after which the sockets are closed.

  Why: this establishes both required relations on one listener: REST completes while an SSE stream
  and a live WebSocket coexist, and actual WebSocket traffic succeeds while the SSE producer is
  still gated. A route that runs a blocking body pull on its only carrier cannot accept the
  WebSocket, serve REST, or carry frames until the event stream finishes.

  The bounded 10,000 ms watchdog releases the producer only so a route that parks its carrier fails
  its ordering assertion instead of leaving the check to be killed by an outer limit. It asserts no
  elapsed-time value.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-sse-websocket-interleaving-contract && lake exe http-server-leanin-sse-websocket-interleaving-contract'
-/
import Http.H1
import Http.Server
import Http.WebSocket.Frame
import Http.WebSocket.Handshake
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.Sse
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import Std.Sync.Mutex

open Http
open Http.Server

namespace SseWebSocketInterleavingContract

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

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- One field section carries exactly one field of this name, with this value. -/
def checkSingleHeader (label name expected : String) (headers : Array Header) : IO Bool := do
  let values := Http.Wire.headerValues headers name
  if values.size == 1 && values[0]! == expected then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"expected exactly one {name} field {reprStr expected}, got {values.toList}"
    pure false

/-- A readable rendering of parsed response fields. -/
def describeFields (fields : Array Header) : String :=
  "[" ++ String.intercalate ", "
    (fields.toList.map fun field => s!"{reprStr field.name}: {reprStr field.value}") ++ "]"

/-- The parsed head carries exactly the fields expected, compared as parsed `Header` values. -/
def checkParsedFields (label : String) (expected : Array Header)
    (actual : Array Header) : IO Bool :=
  if actual == expected then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFields expected}, got {describeFields actual}"
    pure false

/-- A readable rendering of one frame for failure messages. -/
def describeFrame (frame : Http.WebSocket.Frame) : String :=
  s!"fin={frame.fin} opcode={reprStr frame.opcode} payload={describeBytes frame.payload}"

def checkFrame (label : String) (expected actual : Http.WebSocket.Frame) : IO Bool :=
  if actual == expected then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFrame expected}, got {describeFrame actual}"
    pure false

/-! ## Wire framing

  A nonempty chunked body piece is written as one chunk: its byte count in lowercase hexadecimal,
  CRLF, the piece, CRLF. The body ends with the terminal zero chunk. -/

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

def hexDigits (n : Nat) : String :=
  let rec go (n : Nat) (acc : List Char) : List Char :=
    if n < 16 then hexDigit n :: acc
    else go (n / 16) (hexDigit (n % 16) :: acc)
  String.ofList (go n [])

def chunkFrame (piece : ByteArray) : ByteArray :=
  (hexDigits piece.size ++ "\r\n").toUTF8 ++ piece ++ "\r\n".toUTF8

def terminalChunk : ByteArray := "0\r\n\r\n".toUTF8

/-- The bytes a received response carries after its head's terminating CRLFCRLF. -/
def afterHead (wire : ByteArray) : Option ByteArray :=
  Id.run do
    let mut index := 0
    while index + 4 <= wire.size do
      if wire[index]! == 13 && wire[index + 1]! == 10
          && wire[index + 2]! == 13 && wire[index + 3]! == 10 then
        return some (wire.extract (index + 4) wire.size)
      index := index + 1
    return none

/-! ## The event gate and its watchdog

  A producer that blocks until the check releases it. A `Std.Mutex`-and-`Std.Condvar` pair is the
  gate: the release runs under the lock and wakes every waiter, and the wait re-checks the flag
  under that same lock, so a release that lands before a wait is not lost. -/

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
check to be killed by an outer limit; it asserts no elapsed-time value. -/
def watchdogCeilingMs : UInt32 := 10000

def startWatchdog (gate : EventGate) : IO (Task (Except IO.Error Unit)) :=
  IO.asTask do
    IO.sleep watchdogCeilingMs
    gate.release

/-! ## The event producer and the served handler -/

/-- Run one plain `IO` action from a pinned step and resume the pinned computation on the
connection's carrier with its result. The handler builds its event producer and records the
handshake with ordinary `IO`, so those cross to the shared side and back through the public
crossings. -/
def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

/-- The first event: its bytes are the source's first piece, and the parsed-field assertion reads
the three fields back out of them. -/
def firstEvent : ByteArray :=
  "event: notice\r\ndata: first\r\nid: c4-first\r\n\r\n".toUTF8

/-- The second event; it is only produced after the gate is released. -/
def secondEvent : ByteArray := "data: second\r\n\r\n".toUTF8

/-- The finite body the `/rest` target answers with. -/
def restBody : ByteArray := "C4-rest-body".toUTF8

def restStatus : Http.Status := { code := 200 }

def restResponse : Http.Server.Response :=
  { status := restStatus,
    body := some { length := some restBody.size, openReader := do
      let consumed ← IO.mkRef false
      pure { next := do
        let already ← consumed.modifyGet fun done => (done, true)
        if already || restBody.isEmpty then pure .end
        else pure (.piece restBody) } } }

/-- A producer for one event stream: the first event immediately, then the second only after the
gate is released, then the end. -/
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

def eventsTarget : String := "/events"
def restTarget : String := "/rest"
def wsTarget : String := "/ws"

/-- The client key: base64 for the sixteen octets of "the sample nonce". -/
def wsKey : String := "dGhlIHNhbXBsZSBub25jZQ=="

/-- The subprotocol the client offers and the server supports. -/
def wsProtocol : String := "c4"

def supportedProtocols : Array String := #[wsProtocol]

/-- One field of the 101 response, built through the public constructor so an invalid value is a
typed error rather than a silently written head. -/
def handshakeField (name value : String) : Except String Header :=
  match Header.of? name value with
  | .error error => .error (reprStr error)
  | .ok header => .ok header

/-- The 101 response fields, formed only from the result `validateServerRequest` returned: the
accept value it computed, and the subprotocol it selected, if any. -/
def wsResponseFields (handshake : Http.WebSocket.Handshake.ServerHandshake) :
    Except String (Array Header) := do
  let upgrade ← handshakeField "Upgrade" "websocket"
  let connection ← handshakeField "Connection" "Upgrade"
  let accept ← handshakeField "Sec-WebSocket-Accept" handshake.acceptValue
  let base : Array Header := #[upgrade, connection, accept]
  match handshake.selectedProtocol with
  | some protocol =>
      let protocolField ← handshakeField "Sec-WebSocket-Protocol" protocol
      pure (base.push protocolField)
  | none => pure base

/-- Echo `remaining` client frames back over the handover channel: each received client frame is
decoded with `decodeClient`, encoded with
`encodeServer`, and sent on the same channel. Every channel operation is a pinned operation on the
accepted connection's owner lane. -/
partial def wsEchoLoop (channel : HttpServerLeanin.UpgradeChannel 256)
    (remaining : Nat) (buffer : ByteArray) : LeanIn.Runtime.Pinned Unit := do
  if remaining == 0 then pure ()
  else
    match Http.WebSocket.decodeClient buffer with
    | .error _ => pure ()
    | .ok (.complete frame rest) =>
        match Http.WebSocket.encodeServer frame with
        | .error _ => pure ()
        | .ok bytes => do
            channel.send bytes
            wsEchoLoop channel (remaining - 1) rest
    | .ok .incomplete =>
        match ← channel.recv with
        | none => pure ()
        | some bytes => wsEchoLoop channel remaining (buffer ++ bytes)

/-- `/events` is the event stream built from `Sse.headers` and `Sse.bodySource`, `/rest` the fixed
ordinary response, and `/ws` the server handshake over the public upgrade route. -/
def handler (gate : EventGate)
    (recorded : IO.Ref (Option Http.WebSocket.Handshake.ServerHandshake)) :
    HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
  fun _context request => do
    if request.head.target == eventsTarget then do
      let producer ← pinnedIO (eventProducer gate)
      pure (.response
        { status := { code := 200 },
          headers := HttpServerLeanin.Sse.headers,
          body := some (HttpServerLeanin.Sse.bodySource producer) })
    else if request.head.target == restTarget then
      pure (.response restResponse)
    else if request.head.target == wsTarget then
      match Http.WebSocket.Handshake.validateServerRequest request.head supportedProtocols with
      | .error _ => pure (.response { status := { code := 400 } })
      | .ok handshake => do
          let _ ← pinnedIO (recorded.set (some handshake))
          match wsResponseFields handshake with
          | .error _ => pure (.response { status := { code := 500 } })
          | .ok fields =>
              pure (.handover
                { response := { status := { code := 101 }, headers := fields },
                  continuation := fun _ channel => wsEchoLoop channel 2 ByteArray.empty })
    else
      pure (.response { status := { code := 404 } })

/-! ## Requests -/

def eventsRequest : ByteArray :=
  "GET /events HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

def restRequest : ByteArray :=
  "GET /rest HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

/-! ## The incremental response decoder

  The decoder is fed one received run at a time and its decoded body bytes are accumulated, so each
  stage is asserted on parsed state — the head, the bytes decoded so far, and the raw bytes
  received — rather than on a prefix of the raw wire. -/

structure WireRead where
  state : Http.Wire.DecoderState
  body : ByteArray
  /-- Every byte received on the connection so far, head and framing included. -/
  raw : ByteArray := .empty
  ended : Bool := false
  closed : Bool := false

def WireRead.initial : WireRead :=
  { state := Http.Wire.DecoderState.initialFor .get, body := .empty }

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
            let done := read.ended || next.phase == .complete
            readResponse client
              { read with state := next, body := read.body ++ data, raw, ended := done } enough
        | .terminal _ => readResponse client { read with raw, ended := true } enough
        | .error error =>
            throw (.userError s!"the served response does not parse: {reprStr error}")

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
def liftCheck {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α := monadLift action

/-- Read every byte the server sends until the connection ends. -/
def readToEnd (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- Read until a complete response head has arrived and parse it with the shared decoder. -/
partial def readResponseHead (client : LeanIn.Net.Tcp.Client) (buffer : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Http.Wire.ResponseHead × ByteArray) := do
  if (afterHead buffer).isSome then
    match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) buffer with
    | .error error => throw (.userError s!"the handshake response head does not parse: {reprStr error}")
    | .ok pair => pure pair
  else
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => throw (.userError "the handshake connection ended before a response head")
    | some bytes => readResponseHead client (buffer ++ bytes)

/-- Read until one whole server frame has arrived and decode it with `Http.WebSocket.decode`. -/
partial def readServerFrame (client : LeanIn.Net.Tcp.Client) (buffer : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Http.WebSocket.Frame × ByteArray) := do
  match Http.WebSocket.decode buffer with
  | .error error => throw (.userError s!"the echo frame does not decode: {reprStr error}")
  | .ok .incomplete =>
      match ← LeanIn.Net.Tcp.recv client 65536 with
      | none => throw (.userError "the echo connection ended before a frame")
      | some bytes => readServerFrame client (buffer ++ bytes)
  | .ok (.complete frame rest) => pure (frame, rest)

/-- The wire response parsed and completed. -/
def parseWireResponse (wire : ByteArray) :
    Except String (Http.Wire.ResponseHead × ByteArray) :=
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => .error s!"the served response does not parse: {reprStr error}"
  | .needMore _ => .error "the served response did not deliver a complete response"
  | .terminal _ => .error "the served response ended before a status line"
  | .data body next =>
    match next.head? with
    | none => .error "the served response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ => .ok (head, body)
      | .error error => .error s!"the served response body does not complete: {reprStr error}"
      | _ => .error "the served response body did not reach its terminal state"

/-- The first stage's stopping condition: the head has parsed and the first chunk's whole
frame — its size line, its data, and its data terminator — has been consumed. -/
def firstChunkComplete (read : WireRead) : Bool :=
  read.state.head?.isSome && read.body.size >= firstEvent.size
    && read.state.phase == .chunkSize

/-! ## One served upgrade route on a caller-owned loop, and a client on its own thread -/

/-- The event stream head is the `Sse.headers` response the handler supplied. -/
def checkEventStreamHead (read : WireRead) : IO Bool := do
  match read.state.head? with
  | none => do
      reportFailure "C4: the event stream response head is parsed" "no response head was decoded"
      pure false
  | some head => do
      let statusOk ← checkEq
        "C4: the event stream response status is the handler's status" 200 head.status.code
      let contentTypeOk ← checkSingleHeader
        "C4: the event stream declares Content-Type: text/event-stream"
        "content-type" "text/event-stream" head.headers
      let cacheOk ← checkSingleHeader
        "C4: the event stream declares Cache-Control: no-cache"
        "cache-control" "no-cache" head.headers
      let encodingOk ← checkSingleHeader
        "C4: the event stream is chunked" "transfer-encoding" "chunked" head.headers
      pure (statusOk && contentTypeOk && cacheOk && encodingOk)

/-- The event stream carries no `Content-Length`. The absence is credited only after the REST
response's positive `Content-Length` control succeeds in the same run. -/
def checkEventStreamLengthAbsence (head : Http.Wire.ResponseHead) : IO Bool :=
  checkEq "C4: the event stream carries no Content-Length" 0
    (Http.Wire.headerValues head.headers "content-length").size

/-- The bytes sent for the first event: exactly one complete chunk frame after the head. -/
def checkFirstChunkWire (read : WireRead) : IO Bool := do
  match afterHead read.raw with
  | none => do
      reportFailure "C4: the first SSE chunk is exactly one complete chunk on the wire"
        s!"the received bytes carry no head terminator: {describeBytes read.raw}"
      pure false
  | some wireBody =>
      checkEqBytes "C4: the first SSE chunk is exactly one complete chunk on the wire"
        (chunkFrame firstEvent) wireBody

/-- The interim event parser: `event:`, `data:` and `id:` fields, each with one optional leading
space after the colon, terminated by a blank line. It reads the fields back out of the received
bytes rather than asserting their literal spelling alone. -/
def fieldValue (line name : String) : Option String :=
  match line.dropPrefix? (name ++ ":") with
  | none => none
  | some value =>
      let value := value.toString
      some (if value.startsWith " " then (value.drop 1).toString else value)

def parseEvent (bytes : ByteArray) : Except String (String × String × String) := do
  let text ← match String.fromUTF8? bytes with
    | some text => pure text
    | none => throw "the event bytes are not UTF-8"
  unless text.endsWith "\r\n\r\n" || text.endsWith "\n\n" do
    throw "the event's field section is not terminated by a blank line"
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


/-- Serve `handler` through the public group-carrier `serveH1CarrierGroupPinnedStreamingUpgrade` route on a fresh single-carrier
executor, run the client program on a carrier loop and executor of its own against the published
address, release the event gate on every outcome, and return the client's result once the route
and the client have both finished. `connections` bounds the route's accepts: the event stream, the
WebSocket handover, and the REST request are its three connections.

The route's carrier is the only server-side carrier, so a route that parks it inside the producer
cannot accept the WebSocket or serve the REST request. The gate release before waiting for the
route is what lets a failed client run still drain the parked producer on the failure path. -/
def withPinnedUpgradeRoute {α : Type} (gate : EventGate) (connections : Nat)
    (handler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256))
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let onRefusal : HttpServerLeanin.HandoverRefusal → IO Unit := fun _ => pure ()
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade executor () 1 (LeanIn.Runtime.loopback 0) handler onRefusal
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
          pure (Except.error error)
        else
          pure (Except.error
            (.userError "the pinned route task had not finished after the client error"))
    | .ok value =>
        let served : Except IO.Error Unit ← match ← IO.wait server with
          | .ok () => pure (.ok ())
          | .error error => pure (.error error)
        LeanIn.Runtime.Io.stop
        match served with
        | .ok () => pure (Except.ok value)
        | .error error => pure (Except.error error)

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

/-- The ordinary response the sentinel check's handler would serve if a request reached it. -/
def sentinelHandler : HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
    (HttpServerLeanin.UpgradeChannel 256) :=
  fun _ _ => pure (.response { status := { code := 200 } })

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
  let outcome ← withPinnedUpgradeRoute gate 2 sentinelHandler client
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

/-! ## The client program -/

/-- Send one client-to-server frame with `Http.WebSocket.encode`, read the echoed server frame with
`Http.WebSocket.decode`, and bind the decoded frame to the frame the client sent. -/
def clientFrameRoundTrip (client : LeanIn.Net.Tcp.Client) (maskKey : ByteArray)
    (payload : ByteArray) (label : String) : LeanIn.Task.EAsync IO.Error Bool := do
  let frame : Http.WebSocket.Frame := { fin := true, opcode := .text, payload := payload }
  let encoded ← match Http.WebSocket.encode maskKey frame with
    | .error error => throw (.userError s!"{label}: the client frame does not encode: {reprStr error}")
    | .ok bytes => pure bytes
  let maskOk ← liftCheck do
    if encoded.size > 1 && (((encoded.get! 1) &&& 0x80) != 0) then do
      reportPass s!"{label}: the client frame is masked under the client encoder"
      pure true
    else do
      reportFailure s!"{label}: the client frame is masked under the client encoder"
        "the encoded client frame does not carry the mask bit"
      pure false
  LeanIn.Net.Tcp.send client encoded
  let (echoed, rest) ← readServerFrame client ByteArray.empty
  let singleOk ← liftCheck do
    if rest.isEmpty then do
      reportPass s!"{label}: the server's echo is the only frame on the connection"
      pure true
    else do
      reportFailure s!"{label}: the server's echo is the only frame on the connection"
        s!"{rest.size} trailing octets: {describeBytes rest}"
      pure false
  let echoOk ← liftCheck (checkFrame label frame echoed)
  pure (maskOk && singleOk && echoOk)

/-- The REST response the client parsed, bound to the handler's fixed status, body, and length.
The positive `Content-Length` result is returned beside the overall result so the event stream's
absence assertion can be credited only after it succeeds. -/
def checkRestResponse (head : Http.Wire.ResponseHead) (body : ByteArray) :
    IO (Bool × Bool) := do
  let statusOk ← checkEq
    "C4: the REST response status is the handler's status" restStatus.code head.status.code
  let bodyOk ← checkEqBytes
    "C4: the REST response body is exactly the handler's body bytes" restBody body
  let lengthOk ← checkSingleHeader
    "C4: the REST response Content-Length binds to the handler's body byte count"
    "content-length" (toString restBody.size) head.headers
  pure (statusOk && bodyOk && lengthOk, lengthOk)

/-- The parsed 101, bound to the result `Http.WebSocket.Handshake.validateServerRequest` returned for this request. -/
def checkHandshake (head : Http.Wire.ResponseHead)
    (handshake : Http.WebSocket.Handshake.ServerHandshake) : IO Bool := do
  let statusOk ← checkEq
    "C4: the parsed handshake response status is 101" 101 head.status.code
  let expectedFields ← match wsResponseFields handshake with
    | .error detail => do
        reportFailure "C4: the parsed 101 fields are the fields derived from the server handshake result"
          s!"the expected fields do not build: {detail}"
        pure (#[] : Array Header)
    | .ok fields => pure fields
  let fieldsOk ← checkParsedFields
    "C4: the parsed 101 fields are the fields derived from the server handshake result"
    expectedFields head.headers
  let keyOk ← checkEqString
    "C4: the server handshake result binds the client's key" (Http.WebSocket.Handshake.acceptKey wsKey)
    handshake.acceptValue
  let protocolOk ←
    if handshake.selectedProtocol == some wsProtocol then do
      reportPass "C4: the server handshake result binds the client's offered protocol"
      pure true
    else do
      reportFailure "C4: the server handshake result binds the client's offered protocol"
        s!"expected some {reprStr wsProtocol}, got {reprStr handshake.selectedProtocol}"
      pure false
  pure (statusOk && fieldsOk && keyOk && protocolOk)

def client (gate : EventGate)
    (recorded : IO.Ref (Option Http.WebSocket.Handshake.ServerHandshake))
    (port : Nat) : LeanIn.Task.EAsync IO.Error Bool := do
  -- Connection A: the event stream, read up to the first complete chunk.
  let sse ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send sse eventsRequest
  let first ← readResponse sse WireRead.initial firstChunkComplete
  let headOk ← liftCheck (checkEventStreamHead first)
  let firstChunkOk ← liftCheck
    (checkEqBytes "C4: the first SSE chunk body is exactly the first event's bytes"
      firstEvent first.body)
  let eventFieldsOk ← liftCheck do
    match parseEvent first.body with
    | .error detail => do
        reportFailure "C4: the first SSE chunk parses to the event's fields"
          s!"the received first chunk does not parse: {detail}"
        pure false
    | .ok fields =>
        if fields == ("notice", "first", "c4-first") then do
          reportPass "C4: the first SSE chunk parses to the event's fields"
          pure true
        else do
          reportFailure "C4: the first SSE chunk parses to the event's fields"
            s!"expected {reprStr ("notice", "first", "c4-first")}, got {reprStr fields}"
          pure false
  let firstWireOk ← liftCheck (checkFirstChunkWire first)
  -- A separate incremental read for the next SSE body bytes. It resolves the start marker as its
  -- first action and then issues its next socket read, so the marker is observable exactly at the
  -- point the read is parked.
  let started ← liftCheck (IO.Promise.new : IO (IO.Promise (Except IO.Error Unit)))
  let clientHooks ← liftCheck (LeanIn.Runtime.Hooks.new)
  let readHandle ← LeanIn.Task.MonadAsync.spawn (do
    let _ ← (monadLift (started.resolve ((.ok () : Except IO.Error Unit))) :
      LeanIn.Task.EAsync IO.Error Unit)
    readResponse sse first (fun read => read.ended))
  let startedOk ← try
      let _ ← (LeanIn.Runtime.Leaf.awaitPromiseE clientHooks started :
        LeanIn.Task.EAsync IO.Error Unit)
      liftCheck do
        reportPass "C4: the next SSE read task started its socket read"
        pure true
    catch error => liftCheck do
        reportFailure "C4: the next SSE read task started its socket read"
          s!"the start marker never resolved: {error}"
        pure false
  -- Connection B: the WebSocket handshake on the same listener.
  let ws ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let url : Url :=
    { scheme := "http", host := "127.0.0.1", port := some port, path := wsTarget, query := .empty }
  let requestBytes ← match Http.WebSocket.Handshake.renderRequest url wsKey (some wsProtocol) with
    | .error error => throw (.userError s!"the client upgrade request does not render: {reprStr error}")
    | .ok bytes => pure bytes
  LeanIn.Net.Tcp.send ws requestBytes
  let (head101, _rest101) ← readResponseHead ws ByteArray.empty
  let handshakeOk ← liftCheck do
    match (← recorded.get) with
    | none => do
        reportFailure "C4: the handler recorded the server handshake result"
          "the /ws route did not record a server handshake result for the client's request"
        pure false
    | some handshake => checkHandshake head101 handshake
  -- One actual masked-client/unmasked-server frame round-trip.
  let maskKey1 : ByteArray := ByteArray.mk #[0x37, 0xFA, 0x21, 0x3D]
  let frame1Payload : ByteArray := "C4-ws-first".toUTF8
  let frame1Ok ← clientFrameRoundTrip ws maskKey1 frame1Payload
    "C4: the first frame round-trip echoes the masked client frame exactly"
  -- Connection C: the ordinary REST response while SSE stays gated and the WebSocket stays open.
  let rest ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send rest restRequest
  let restWire ← readToEnd rest
  let (restOk, restLengthOk) ←
    match parseWireResponse restWire with
    | .error detail => liftCheck do
        reportFailure "C4: the REST response completes and parses on the same listener" detail
        pure (false, false)
    | .ok (head, body) => liftCheck (checkRestResponse head body)
  -- The event stream's absent `Content-Length` is credited only after the REST response's
  -- positive `Content-Length` control succeeds in this same run.
  let sseLengthAbsenceOk ← liftCheck do
    if restLengthOk then
      match first.state.head? with
      | some head => checkEventStreamLengthAbsence head
      | none => do
          reportFailure "C4: the event stream carries no Content-Length"
            "the event stream response head was not decoded for the absence check"
          pure false
    else do
      reportFailure "C4: the event stream carries no Content-Length"
        "the REST response Content-Length control failed, so the absence is not credited"
      pure false
  -- The second frame, on the same still-open WebSocket, after the parsed REST response.
  let maskKey2 : ByteArray := ByteArray.mk #[0x11, 0xC2, 0x5B, 0x8E]
  let frame2Payload : ByteArray := "C4-ws-second".toUTF8
  let frame2Ok ← clientFrameRoundTrip ws maskKey2 frame2Payload
    "C4: the post-REST frame round-trip echoes the masked client frame exactly"
  let positiveOk := headOk && firstChunkOk && eventFieldsOk && firstWireOk && handshakeOk
    && frame1Ok && restOk && frame2Ok
  -- Probes: the detector used for the absence assertion must report a completed control task,
  -- and the gate detector must report a released control gate.
  let controlTask ← LeanIn.Task.MonadAsync.spawn (pure () : LeanIn.Task.EAsync IO.Error Unit)
  let _ ← (LeanIn.Task.MonadAwait.await controlTask : LeanIn.Task.EAsync IO.Error Unit)
  let controlTaskOk ← liftCheck do
    match (← LeanIn.Task.Join.value? controlTask.cell) with
    | some _ => do
        reportPass "C4: Join.value? reports a completed control task"
        pure true
    | none => do
        reportFailure "C4: Join.value? reports a completed control task"
          "the completed control task's cell held no value"
        pure false
  let controlGate ← liftCheck EventGate.new
  liftCheck controlGate.release
  let controlGateOk ← liftCheck do
    let released ← controlGate.isReleased
    if released then do
      reportPass "C4: EventGate.isReleased reports a released control gate"
      pure true
    else do
      reportFailure "C4: EventGate.isReleased reports a released control gate"
        "a released control gate was reported as closed"
      pure false
  -- The ordered absence assertion, only after every positive exchange and both probes.
  let readValue ← liftCheck (LeanIn.Task.Join.value? readHandle.cell)
  let gateReleased ← liftCheck gate.isReleased
  let detectorsOk := startedOk && controlTaskOk && controlGateOk
  let namedOk ←
    if positiveOk && detectorsOk then
      if readValue.isNone && !gateReleased then do
        liftCheck do
          reportPass
            "C4: the next SSE read remains pending with the producer gate closed through parsed REST and the post-REST WebSocket frame"
        pure true
      else do
        liftCheck do
          reportFailure
            "C4: the next SSE read remains pending with the producer gate closed through parsed REST and the post-REST WebSocket frame"
            (s!"after the parsed REST response and the post-REST frame the next SSE read was "
              ++ (if readValue.isSome then "complete" else "pending")
              ++ s!" and the producer gate was "
              ++ (if gateReleased then "released" else "closed"))
        pure false
    else do
      liftCheck do
        reportFailure
          "C4: every positive exchange and detector probe completes before the overlap assertion"
          "a positive exchange or detector probe failed; the overlap absence is not claimed"
      pure false
  -- Release the producer and finish the same incremental read.
  liftCheck gate.release
  let final? ← try
      let value ← LeanIn.Task.MonadAwait.await readHandle
      pure (some value)
    catch error => liftCheck do
        reportFailure "C4: the same next SSE read task completes after the producer is released"
          s!"the read task failed: {error}"
        pure none
  let completedValue ← liftCheck (LeanIn.Task.Join.value? readHandle.cell)
  let completedOk ← liftCheck do
    if completedValue.isSome then do
      reportPass "C4: Join.value? reports the released next SSE read task as completed"
      pure true
    else do
      reportFailure "C4: Join.value? reports the released next SSE read task as completed"
        "the read task was still pending after it was awaited"
      pure false
  let releasedOk ← liftCheck do
    let released ← gate.isReleased
    if released then do
      reportPass "C4: EventGate.isReleased reports the released producer gate"
      pure true
    else do
      reportFailure "C4: EventGate.isReleased reports the released producer gate"
        "the producer gate was reported as closed after its release"
      pure false
  let finalOk ← match final? with
    | none => pure false
    | some final => do
        let secondChunkOk ← liftCheck
          (checkEqBytes "C4: the same read task decoded the second event after the release"
            (firstEvent ++ secondEvent) final.body)
        let terminalWireOk ← liftCheck do
          match afterHead final.raw with
          | none => do
              reportFailure
                "C4: the same read task consumed the second event's chunk and the terminal chunk"
                s!"the received bytes carry no head terminator: {describeBytes final.raw}"
              pure false
          | some wireBody =>
              checkEqBytes
                "C4: the same read task consumed the second event's chunk and the terminal chunk"
                (chunkFrame firstEvent ++ chunkFrame secondEvent ++ terminalChunk) wireBody
        let terminalOk ← liftCheck do
          if final.ended then do
            reportPass "C4: the SSE response ended with the terminal chunk"
            pure true
          else do
            reportFailure "C4: the SSE response ended with the terminal chunk"
              "the decoder did not report a terminal chunk before the connection closed"
            pure false
        pure (secondChunkOk && terminalWireOk && terminalOk)
  LeanIn.Net.Tcp.close sse
  LeanIn.Net.Tcp.close ws
  LeanIn.Net.Tcp.close rest
  pure (positiveOk && sseLengthAbsenceOk && detectorsOk && namedOk && completedOk && releasedOk
    && finalOk)

/-! ## WSI2 — component-backed SSE/REST/WebSocket interleaving

  A second mixed streaming-upgrade route serves the same gated `/events` stream and ordinary
  `/rest` response beside a component-backed WebSocket on `/ws/component`, installed through the
  public `HttpServerLeanin.webSocketUpgrade` helper. The layout mirrors the direct-handover case
  above, with the component's own configuration, event log and outcome callback. -/

def componentWsTarget : String := "/ws/component"

def componentConfig : HttpServerLeanin.WebSocketConfig :=
  { subprotocols := #["wsi2", "other"] }

def componentRestBody : ByteArray := "WSI2-rest-body".toUTF8

def componentRestStatus : Http.Status := { code := 200 }

def componentRestResponse : Http.Server.Response :=
  { status := componentRestStatus,
    body := some { length := some componentRestBody.size, openReader := do
      let consumed ← IO.mkRef false
      pure { next := do
        let already ← consumed.modifyGet fun done => (done, true)
        if already || componentRestBody.isEmpty then pure .end
        else pure (.piece componentRestBody) } } }

def componentHeaderPairs (headers : Array Header) : Array (String × String) :=
  headers.map fun header => (header.name, header.value)

def describeComponentHeaderPairs (pairs : Array (String × String)) : String :=
  "[" ++ String.intercalate ", "
    (pairs.toList.map fun pair => s!"({reprStr pair.1}, {reprStr pair.2})") ++ "]"

def checkComponentHeaderPairs (label : String) (expected actual : Array (String × String)) :
    IO Bool :=
  if actual == expected then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"expected {describeComponentHeaderPairs expected}, got {describeComponentHeaderPairs actual}"
    pure false

/-- Echo each component event as it arrives, recording the observed typed event in wire order
before the matching send is awaited. -/
partial def componentEcho (observed : IO.Ref (Array HttpServerLeanin.WebSocketEvent))
    (conn : HttpServerLeanin.WebSocketConnection) : LeanIn.Runtime.Pinned Unit := do
  match ← HttpServerLeanin.WebSocketConnection.next? conn with
  | .error _ => pure ()
  | .ok event =>
      match event with
      | .text value => do
          pinnedIO (observed.modify fun log =>
            log.push (HttpServerLeanin.WebSocketEvent.text value))
          let _ ← HttpServerLeanin.WebSocketConnection.sendText conn value
          componentEcho observed conn
      | .binary payload => do
          pinnedIO (observed.modify fun log =>
            log.push (HttpServerLeanin.WebSocketEvent.binary payload))
          let _ ← HttpServerLeanin.WebSocketConnection.sendBinary conn payload
          componentEcho observed conn
      | _ => componentEcho observed conn

/-- `/events` is the gated event stream, `/rest` the fixed ordinary response, and
`/ws/component` the component handshake over the public upgrade route. -/
def componentHandler (gate : EventGate)
    (observed : IO.Ref (Array HttpServerLeanin.WebSocketEvent))
    (outcome : IO.Ref (Option HttpServerLeanin.WebSocketOutcome)) :
    HttpServerLeanin.PinnedStreamingUpgradeHandler Unit
      (HttpServerLeanin.UpgradeChannel 256) :=
  fun _context request => do
    if request.head.target == eventsTarget then do
      let producer ← pinnedIO (eventProducer gate)
      pure (.response
        { status := { code := 200 },
          headers := HttpServerLeanin.Sse.headers,
          body := some (HttpServerLeanin.Sse.bodySource producer) })
    else if request.head.target == restTarget then
      pure (.response componentRestResponse)
    else if request.head.target == componentWsTarget then
      HttpServerLeanin.webSocketUpgrade (cap := 256) componentConfig request
        (componentEcho observed)
        (onOutcome := fun terminal => pinnedIO (outcome.set (some terminal)))
    else
      pure (.response { status := { code := 404 } })

def checkComponentEventStreamHead (read : WireRead) : IO Bool := do
  match read.state.head? with
  | none =>
      reportFailure "WSI2: the event stream response head is parsed" "no response head was decoded"
      pure false
  | some head => do
      reportPass "WSI2: the event stream response head is parsed"
      let statusOk ← checkEq
        "WSI2: the event stream response status is the handler's status" 200 head.status.code
      let contentTypeOk ← checkSingleHeader
        "WSI2: the event stream declares Content-Type: text/event-stream"
        "content-type" "text/event-stream" head.headers
      let cacheOk ← checkSingleHeader
        "WSI2: the event stream declares Cache-Control: no-cache"
        "cache-control" "no-cache" head.headers
      let encodingOk ← checkSingleHeader
        "WSI2: the event stream is chunked" "transfer-encoding" "chunked" head.headers
      pure (statusOk && contentTypeOk && cacheOk && encodingOk)

def checkComponentEventStreamLengthAbsence (head : Http.Wire.ResponseHead) : IO Bool :=
  checkEq "WSI2: the event stream carries no Content-Length" 0
    (Http.Wire.headerValues head.headers "content-length").size

def checkComponentFirstChunkWire (read : WireRead) : IO Bool := do
  match afterHead read.raw with
  | none => do
      reportFailure "WSI2: the first SSE chunk is exactly one complete chunk on the wire"
        s!"the received bytes carry no head terminator: {describeBytes read.raw}"
      pure false
  | some wireBody =>
      checkEqBytes "WSI2: the first SSE chunk is exactly one complete chunk on the wire"
        (chunkFrame firstEvent) wireBody

def checkComponentHandshake (head : Http.Wire.ResponseHead) : IO Bool := do
  let statusLabel := "WSI2: the parsed component handshake response status is 101"
  let statusOk ←
    if head.version == Version.http11 && head.status.code == 101 then do
      reportPass statusLabel
      pure true
    else do
      reportFailure statusLabel
        s!"expected HTTP/1.1 status 101, got version {reprStr head.version} status {head.status.code}"
      pure false
  let expectedPairs : Array (String × String) :=
    #[("Upgrade", "websocket"), ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", Http.WebSocket.Handshake.acceptKey wsKey),
      ("Sec-WebSocket-Protocol", "wsi2")]
  let fieldsOk ← checkComponentHeaderPairs
    "WSI2: the parsed component 101 fields are Upgrade, Connection, Sec-WebSocket-Accept and the selected Sec-WebSocket-Protocol in that order"
    expectedPairs (componentHeaderPairs head.headers)
  let protocolOk ← checkSingleHeader
    "WSI2: the component selected the server-preferred subprotocol from the offered list"
    "sec-websocket-protocol" "wsi2" head.headers
  let acceptOk ← checkSingleHeader
    "WSI2: the component Sec-WebSocket-Accept equals acceptKey of the client key"
    "sec-websocket-accept" (Http.WebSocket.Handshake.acceptKey wsKey) head.headers
  pure (statusOk && fieldsOk && protocolOk && acceptOk)

def checkComponentRestResponse (head : Http.Wire.ResponseHead) (body : ByteArray) :
    IO (Bool × Bool) := do
  let statusOk ← checkEq
    "WSI2: the REST response status is the handler's status" componentRestStatus.code head.status.code
  let bodyOk ← checkEqBytes
    "WSI2: the REST response body is exactly the handler's body bytes" componentRestBody body
  let lengthOk ← checkSingleHeader
    "WSI2: the REST response Content-Length binds to the handler's body byte count"
    "content-length" (toString componentRestBody.size) head.headers
  pure (statusOk && bodyOk && lengthOk, lengthOk)

/-- Send one masked client text frame and bind the decoded echo to it, reading the first server
frame from any bytes left over after the handshake head. -/
def componentFrameRoundTrip (client : LeanIn.Net.Tcp.Client) (maskKey : ByteArray)
    (payload : ByteArray) (label : String) (initial : ByteArray) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let frame : Http.WebSocket.Frame := { fin := true, opcode := .text, payload := payload }
  let encoded ← match Http.WebSocket.encode maskKey frame with
    | .error error => throw (.userError s!"{label}: the client frame does not encode: {reprStr error}")
    | .ok bytes => pure bytes
  let maskOk ← liftCheck do
    if encoded.size > 1 && (((encoded.get! 1) &&& 0x80) != 0) then do
      reportPass s!"{label}: the client frame is masked under the client encoder"
      pure true
    else do
      reportFailure s!"{label}: the client frame is masked under the client encoder"
        "the encoded client frame does not carry the mask bit"
      pure false
  LeanIn.Net.Tcp.send client encoded
  let (echoed, rest) ← readServerFrame client initial
  let singleOk ← liftCheck do
    if rest.isEmpty then do
      reportPass s!"{label}: the server's echo is the only frame on the connection"
      pure true
    else do
      reportFailure s!"{label}: the server's echo is the only frame on the connection"
        s!"{rest.size} trailing octets: {describeBytes rest}"
      pure false
  let echoOk ← liftCheck (checkFrame label frame echoed)
  pure (maskOk && singleOk && echoOk)

def componentClient (gate : EventGate) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Bool := do
  -- Connection A: the event stream, read up to the first complete chunk.
  let sse ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send sse eventsRequest
  let first ← readResponse sse WireRead.initial firstChunkComplete
  let headOk ← liftCheck (checkComponentEventStreamHead first)
  let firstChunkOk ← liftCheck
    (checkEqBytes "WSI2: the first SSE chunk body is exactly the first event's bytes"
      firstEvent first.body)
  let eventFieldsOk ← liftCheck do
    match parseEvent first.body with
    | .error detail => do
        reportFailure "WSI2: the first SSE chunk parses to the event's fields"
          s!"the received first chunk does not parse: {detail}"
        pure false
    | .ok fields =>
        if fields == ("notice", "first", "c4-first") then do
          reportPass "WSI2: the first SSE chunk parses to the event's fields"
          pure true
        else do
          reportFailure "WSI2: the first SSE chunk parses to the event's fields"
            s!"expected {reprStr ("notice", "first", "c4-first")}, got {reprStr fields}"
          pure false
  let firstWireOk ← liftCheck (checkComponentFirstChunkWire first)
  -- A separate incremental read for the next SSE body bytes, synchronized on its start marker.
  let started ← liftCheck (IO.Promise.new : IO (IO.Promise (Except IO.Error Unit)))
  let clientHooks ← liftCheck (LeanIn.Runtime.Hooks.new)
  let readHandle ← LeanIn.Task.MonadAsync.spawn (do
    let _ ← (monadLift (started.resolve ((.ok () : Except IO.Error Unit))) :
      LeanIn.Task.EAsync IO.Error Unit)
    readResponse sse first (fun read => read.ended))
  let startedOk ← try
      let _ ← (LeanIn.Runtime.Leaf.awaitPromiseE clientHooks started :
        LeanIn.Task.EAsync IO.Error Unit)
      liftCheck do
        reportPass "WSI2: the next SSE read task started its socket read"
        pure true
    catch error => liftCheck do
        reportFailure "WSI2: the next SSE read task started its socket read"
          s!"the start marker never resolved: {error}"
        pure false
  -- Connection B: the component WebSocket handshake on the same listener.
  let ws ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let url : Url :=
    { scheme := "http", host := "127.0.0.1", port := some port, path := componentWsTarget,
      query := .empty }
  let requestBytes ← match Http.WebSocket.Handshake.renderRequest url wsKey none with
    | .error error =>
        throw (.userError s!"the component upgrade request does not render: {reprStr error}")
    | .ok bytes => pure (bytes.extract 0 (bytes.size - 2) ++
        "Sec-WebSocket-Protocol: other, wsi2\r\n\r\n".toUTF8)
  LeanIn.Net.Tcp.send ws requestBytes
  let (head101, rest101) ← readResponseHead ws ByteArray.empty
  let handshakeOk ← liftCheck (checkComponentHandshake head101)
  -- One actual masked-client/unmasked-server frame round-trip on the component connection.
  let maskKey1 : ByteArray := ByteArray.mk #[0x37, 0xFA, 0x21, 0x3D]
  let frame1Payload : ByteArray := "WSI2-ws-first".toUTF8
  let frame1Ok ← componentFrameRoundTrip ws maskKey1 frame1Payload
    "WSI2: the first component frame round-trip echoes the masked client frame exactly" rest101
  -- Connection C: the ordinary REST response while SSE stays gated and the WebSocket stays open.
  let rest ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send rest restRequest
  let restWire ← readToEnd rest
  let (restOk, restLengthOk) ←
    match parseWireResponse restWire with
    | .error detail => liftCheck do
        reportFailure "WSI2: the REST response completes and parses on the same listener" detail
        pure (false, false)
    | .ok (head, body) => liftCheck do
        reportPass "WSI2: the REST response completes and parses on the same listener"
        let (ok, lengthOk) ← checkComponentRestResponse head body
        pure (ok, lengthOk)
  -- The event stream's absent `Content-Length` is credited only after the REST response's
  -- positive `Content-Length` control succeeds in this same run.
  let sseLengthAbsenceOk ← liftCheck do
    if restLengthOk then
      match first.state.head? with
      | some head => checkComponentEventStreamLengthAbsence head
      | none => do
          reportFailure "WSI2: the event stream carries no Content-Length"
            "the event stream response head was not decoded for the absence check"
          pure false
    else do
      reportFailure "WSI2: the event stream carries no Content-Length"
        "the REST response Content-Length control failed, so the absence is not credited"
      pure false
  -- The second frame, on the same still-open component WebSocket, after the parsed REST response.
  let maskKey2 : ByteArray := ByteArray.mk #[0x11, 0xC2, 0x5B, 0x8E]
  let frame2Payload : ByteArray := "WSI2-ws-second".toUTF8
  let frame2Ok ← clientFrameRoundTrip ws maskKey2 frame2Payload
    "WSI2: the post-REST component frame round-trip echoes the masked client frame exactly"
  let positiveOk := headOk && firstChunkOk && eventFieldsOk && firstWireOk && handshakeOk
    && frame1Ok && restOk && frame2Ok
  -- Probes: the detector used for the absence assertion must report a completed control task,
  -- and the gate detector must report a released control gate.
  let controlTask ← LeanIn.Task.MonadAsync.spawn (pure () : LeanIn.Task.EAsync IO.Error Unit)
  let _ ← (LeanIn.Task.MonadAwait.await controlTask : LeanIn.Task.EAsync IO.Error Unit)
  let controlTaskOk ← liftCheck do
    match (← LeanIn.Task.Join.value? controlTask.cell) with
    | some _ => do
        reportPass "WSI2: Join.value? reports a completed control task"
        pure true
    | none => do
        reportFailure "WSI2: Join.value? reports a completed control task"
          "the completed control task's cell held no value"
        pure false
  let controlGate ← liftCheck EventGate.new
  liftCheck controlGate.release
  let controlGateOk ← liftCheck do
    let released ← controlGate.isReleased
    if released then do
      reportPass "WSI2: EventGate.isReleased reports a released control gate"
      pure true
    else do
      reportFailure "WSI2: EventGate.isReleased reports a released control gate"
        "a released control gate was reported as closed"
      pure false
  -- The ordered absence assertion, only after every positive exchange and both probes.
  let readValue ← liftCheck (LeanIn.Task.Join.value? readHandle.cell)
  let gateReleased ← liftCheck gate.isReleased
  let detectorsOk := startedOk && controlTaskOk && controlGateOk
  let namedOk ←
    if positiveOk && detectorsOk then
      if readValue.isNone && !gateReleased then do
        liftCheck do
          reportPass
            "WSI2: the next SSE read remains pending with the producer gate closed through parsed REST and the post-REST component WebSocket frame"
        pure true
      else do
        liftCheck do
          reportFailure
            "WSI2: the next SSE read remains pending with the producer gate closed through parsed REST and the post-REST component WebSocket frame"
            (s!"after the parsed REST response and the post-REST frame the next SSE read was "
              ++ (if readValue.isSome then "complete" else "pending")
              ++ s!" and the producer gate was "
              ++ (if gateReleased then "released" else "closed"))
        pure false
    else do
      liftCheck do
        reportFailure
          "WSI2: every positive exchange and detector probe completes before the overlap assertion"
          "a positive exchange or detector probe failed; the overlap absence is not claimed"
      pure false
  -- Release the producer and finish the same incremental read.
  liftCheck gate.release
  let final? ← try
      let value ← LeanIn.Task.MonadAwait.await readHandle
      pure (some value)
    catch error => liftCheck do
        reportFailure "WSI2: the same next SSE read task completes after the producer is released"
          s!"the read task failed: {error}"
        pure none
  let completedValue ← liftCheck (LeanIn.Task.Join.value? readHandle.cell)
  let completedOk ← liftCheck do
    if completedValue.isSome then do
      reportPass "WSI2: Join.value? reports the released next SSE read task as completed"
      pure true
    else do
      reportFailure "WSI2: Join.value? reports the released next SSE read task as completed"
        "the read task was still pending after it was awaited"
      pure false
  let releasedOk ← liftCheck do
    let released ← gate.isReleased
    if released then do
      reportPass "WSI2: EventGate.isReleased reports the released producer gate"
      pure true
    else do
      reportFailure "WSI2: EventGate.isReleased reports the released producer gate"
        "the producer gate was reported as closed after its release"
      pure false
  let finalOk ← match final? with
    | none => pure false
    | some final => do
        let secondChunkOk ← liftCheck
          (checkEqBytes "WSI2: the same read task decoded the second event after the release"
            (firstEvent ++ secondEvent) final.body)
        let terminalWireOk ← liftCheck do
          match afterHead final.raw with
          | none => do
              reportFailure
                "WSI2: the same read task consumed the second event's chunk and the terminal chunk"
                s!"the received bytes carry no head terminator: {describeBytes final.raw}"
              pure false
          | some wireBody =>
              checkEqBytes
                "WSI2: the same read task consumed the second event's chunk and the terminal chunk"
                (chunkFrame firstEvent ++ chunkFrame secondEvent ++ terminalChunk) wireBody
        let terminalOk ← liftCheck do
          if final.ended then do
            reportPass "WSI2: the SSE response ended with the terminal chunk"
            pure true
          else do
            reportFailure "WSI2: the SSE response ended with the terminal chunk"
              "the decoder did not report a terminal chunk before the connection closed"
            pure false
        pure (secondChunkOk && terminalWireOk && terminalOk)
  LeanIn.Net.Tcp.close sse
  LeanIn.Net.Tcp.close ws
  LeanIn.Net.Tcp.close rest
  pure (positiveOk && sseLengthAbsenceOk && detectorsOk && namedOk && completedOk && releasedOk
    && finalOk)

def checkWSI2 : IO Bool := do
  let gate ← EventGate.new
  let observed ← IO.mkRef (#[] : Array HttpServerLeanin.WebSocketEvent)
  let outcome ← IO.mkRef (none : Option HttpServerLeanin.WebSocketOutcome)
  let _watchdog ← startWatchdog gate
  let ok ←
    match ← withPinnedUpgradeRoute gate 3 (componentHandler gate observed outcome)
        (fun port => componentClient gate port) with
    | .error error => do
        reportFailure "WSI2: the route and client exchanges complete"
          s!"the route failed: {error}"
        pure false
    | .ok ok => pure ok
  let eventLogOk ← do
    let log ← observed.get
    let expected : Array HttpServerLeanin.WebSocketEvent :=
      #[HttpServerLeanin.WebSocketEvent.text "WSI2-ws-first",
        HttpServerLeanin.WebSocketEvent.text "WSI2-ws-second"]
    if log == expected then do
      reportPass "WSI2: the component handler observed both text events in order"
      pure true
    else do
      reportFailure "WSI2: the component handler observed both text events in order"
        s!"expected {reprStr expected}, got {reprStr log}"
      pure false
  let outcomeOk ← do
    match ← outcome.get with
    | some _ => do
        reportPass
          "WSI2: the component outcome callback recorded a terminal outcome for the connection"
        pure true
    | none => do
        reportFailure
          "WSI2: the component outcome callback recorded a terminal outcome for the connection"
          "the component outcome callback recorded no outcome"
        pure false
  pure (ok && eventLogOk && outcomeOk)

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

end SseWebSocketInterleavingContract

open SseWebSocketInterleavingContract

def main : IO UInt32 := do
  let gate ← EventGate.new
  let recorded ← IO.mkRef (none : Option Http.WebSocket.Handshake.ServerHandshake)
  let _watchdog ← startWatchdog gate
  let ok ←
    match ← withPinnedUpgradeRoute gate 3 (handler gate recorded) (client gate recorded) with
    | .error error => do
        reportFailure "C4: the SSE, REST, and WebSocket exchanges complete on the served route"
          s!"the route failed: {error}"
        pure false
    | .ok ok => pure ok
  let component ← checkWSI2
  let handshake ← runStartupHandshake
  let cleanup ← runClientErrorCleanup
  let passed := ok && component && handshake && cleanup
  if passed then
    IO.println "SSE/WebSocket interleaving contract: all assertions passed"
  else
    IO.println "SSE/WebSocket interleaving contract: at least one assertion failed"
  (← IO.getStdout).flush
  IO.Process.exit (if passed then 0 else 1)

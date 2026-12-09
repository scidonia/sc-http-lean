/-
  SSE client behavior checks, through the public `Http.Sse.Client` entry points only.

  Actor: a consumer holding an `Http.Session.Pool` and a `text/event-stream` request. Boundary:
  `Http.Sse.Client.connect`, `Http.Sse.Client.next?`, `Http.Sse.Client.state`, and
  `Http.Sse.Client.head`, over a real `127.0.0.1` response served by this executable. The pool is
  `TransportStd.pooledPool`, whose carrier supplies `Carrier.exchangeStream`, so the body arrives
  through the adapter's incremental piece source rather than its buffered `exchange`.

  The response source is an in-file `Std.Async.TCP.Socket.Server` bound to an ephemeral `127.0.0.1`
  port; the check starts it before the pool connects and never reaches a public network.
  `TransportStd.Config.recvChunkSize := 1` bounds a carrier read to one octet, so the field lines,
  the CRLF pairs, and the multi-byte code points of the response body are split across pieces by
  construction, not by timing. The same delivery case also runs with the adapter's default read
  size, so the events and the state after each event must not depend on how the carrier packs the
  body.

  The delivery case binds three consecutive events in stream order, with the reconnection state
  read after each pull: a `retry` line and an `id` line before the first event, a second event in
  a block with neither field, and a third event after new `id` and `retry` lines. The response is
  chunked and carries a trailer section, so the pull that consumes the trailer and then the
  completion returns no event; a final unterminated `data` line is dropped at completion and the
  committed state is unchanged. A control drains the same response through the pull route first
  and asserts one data piece per body octet plus a trailer piece, so the piecewise arrival the
  delivery case rests on is observed rather than assumed. A supplementary case delivers the same
  body as one in-memory carrier piece, so the per-event state can be asserted when one piece holds
  every event; the loopback cases remain the real delivery evidence. A following case drives a
  `Content-Length` response whose body ends early and asserts the exact typed `bodyTooShort`
  failure the adapter reports, followed by completion. The client exposes no early-close or
  cancellation operation: every case reads its response to completion.

  No case reads a clock, sleeps, sets a timer, or waits for elapsed time; the pool's time source is
  `pure 0`, it retains no idle entry, and the adapter's deadline and connect timeout stay unset.
  `retry` is read as state and is never acted on: the client has no reconnect loop.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd tests/sse && lake build && lake exe sse-client-check'
-/
import Http.Engine
import Http.Sse
import Std.Async.TCP
import TransportStd.Pool

open Http
open Http.Sse
open TransportStd (Connection Error)

namespace SseClientCheck

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion in this invocation
reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

/-- Compare a complete value. The expected and actual renderings are both reported, so an
assertion names the value it received rather than only that it differed. -/
def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-! ## The loopback response source -/

/-- One in-file responder. It binds an ephemeral `127.0.0.1` port, accepts one connection, reads
the request, writes `response`, and shuts its write side down. The listener is bound before the
value is returned, so the port is known before the pool connects. -/
structure Source where
  /-- The loopback port the responder bound. -/
  port : Nat
  /-- The responder's thread: it ends after the response is written, or quietly if the exchange
  ends before the response is written. -/
  task : Task (Except IO.Error Unit)

/-- Bind, listen and serve `response` once to the first accepted connection. -/
def startSource (response : ByteArray) : IO Source := do
  let server ← Std.Async.TCP.Socket.Server.mk
  server.bind (Std.Net.SocketAddress.v4
    { addr := Std.Net.IPv4Addr.mk
        #v[(127 : UInt8), (0 : UInt8), (0 : UInt8), (1 : UInt8)]
      port := 0 })
  server.listen 8
  let bound ← server.getSockName
  let port ←
    match bound with
    | .v4 address => pure address.port.toNat
    | .v6 _ => throw (IO.userError "the SSE fixture listener bound a non-IPv4 address")
  let task ← IO.asTask (do
      try
        let client ← Std.Async.Async.block server.accept
        let _ ← Std.Async.Async.block (client.recv? 65536)
        Std.Async.Async.block (client.sendAll #[response])
        Std.Async.Async.block client.shutdown
      catch _ => pure ())
    _root_.Task.Priority.dedicated
  pure { port, task }

/-- Join the responder when it has finished. A responder still writing must not park the process,
so a case that ends before the response is fully written leaves it alone. -/
def finishSource (source : Source) : IO Unit := do
  if ← IO.hasFinished source.task then
    match source.task.get with
    | .ok () => pure ()
    | .error error => throw error
  else
    pure ()

/-! ## The pooled client and its request -/

/-- A pool over the public `std` adapter operation with no idle retention, so every case closes
its own carrier, and a fixed time source. No deadline or connect timeout is configured.
`recvChunkSize` bounds each carrier read: `1` splits every line and code point across pieces, and
the adapter's default leaves the body packing to the socket. -/
def ssePool (recvChunkSize : UInt64) : IO (Http.Session.Pool Connection Error) := do
  let config : Http.Session.Pool.Config Error :=
    { maxIdlePerOrigin := 0, now := pure 0 }
  TransportStd.pooledPool config { recvChunkSize }

/-- The loopback event-stream request. -/
def requestFor (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path } }

/-! ## Response construction -/

/-- The body of the delivery response. Every field line ends in CRLF, so the pairs are split by
one-octet reads; the payload carries two- and three-octet code points, so those are split too. A
comment line, an `id` line, and a `retry` line precede the first event; the last line is an
unterminated `data` field with no dispatching blank line, which completion must drop. -/
def eventStreamBody : ByteArray :=
  String.toUTF8
    ("retry: 250\r\n" ++
     ": keep-alive\r\n" ++
     "id: 7\r\n" ++
     "event: tick\r\n" ++
     "data: one\r\n" ++
     "\r\n" ++
     "data: two\r\n" ++
     "\r\n" ++
     "id: 8\r\n" ++
     "retry: 900\r\n" ++
     "data: héllo €\r\n" ++
     "\r\n" ++
     "data: dropped")

/-- One chunked `200` event-stream response whose single body chunk is `body` and whose trailer
section carries one field. -/
def chunkedResponse (body : ByteArray) (trailerName trailerValue : String) : ByteArray :=
  let head :=
    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n" ++
    "Transfer-Encoding: chunked\r\n" ++
    s!"Trailer: {trailerName}\r\n\r\n"
  let trailers := s!"0\r\n{trailerName}: {trailerValue}\r\n\r\n"
  String.toUTF8 head ++ Http.Engine.chunkSizeLine body.size ++ body ++
    String.toUTF8 "\r\n" ++ String.toUTF8 trailers

/-- One `200` event-stream response that declares `declared` body octets and supplies `body`. -/
def fixedLengthResponse (declared : Nat) (body : ByteArray) : ByteArray :=
  let head :=
    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n" ++
    s!"Content-Length: {declared}\r\n\r\n"
  String.toUTF8 head ++ body

/-! ## Client assertions -/

/-- Assert that the next pull delivers exactly `expected`. -/
def expectEvent {Error : Type} [Repr Error] (label : String) (expected : Event)
    (client : Client Error) : IO Bool := do
  match ← client.next? with
  | .ok (some event) => checkEq label expected event
  | .ok none => do
      reportFailure label "the stream completed before the expected event"
      pure false
  | .error error => do
      reportFailure label s!"the pull reported the failure {reprStr error}"
      pure false

/-- Assert that the next pull reports completion rather than an event or a failure. -/
def expectCompletion {Error : Type} [Repr Error] (label : String)
    (client : Client Error) : IO Bool := do
  match ← client.next? with
  | .ok none => do
      IO.println s!"PASS {label}"
      pure true
  | .ok (some event) => do
      reportFailure label s!"the pull delivered the event {repr event}"
      pure false
  | .error error => do
      reportFailure label s!"the pull reported the failure {reprStr error}"
      pure false

/-- Assert the client's committed reconnection state. -/
def checkState {Error : Type} (label : String) (expected : State)
    (client : Client Error) : IO Bool := do
  checkEq label expected (← client.state)

/-! ## Delivery over the incremental loopback response -/

/-- A control that the fixture body really arrives piecewise: drain the same loopback response
through `Pool.sendStream`, whose carrier supplies `Carrier.exchangeStream`, and assert that every
data piece is one octet, that the pieces carry exactly the body's octets, and that the chunked
trailer section is delivered as its own piece before completion. -/
def checkSegmentation : IO Bool := do
  let source ← startSource (chunkedResponse eventStreamBody "X-Check" "done")
  let pool ← ssePool 1
  match ← Http.Session.Pool.sendStream pool (requestFor source.port "/events") with
  | .error error => do
      reportFailure "C5 control: the streamed loopback exchange starts"
        s!"the pull route reported {reprStr error}"
      finishSource source
      pure false
  | .ok stream => do
      let mut pieces := 0
      let mut largest := 0
      let mut total := 0
      let mut trailers := false
      let mut failure : Option Error := none
      let mut reading := true
      while reading do
        match ← stream.read? with
        | .ok none => reading := false
        | .error error => do
            failure := some error
            reading := false
        | .ok (some (.data bytes)) => do
            pieces := pieces + 1
            largest := max largest bytes.size
            total := total + bytes.size
        | .ok (some (.trailers _)) => trailers := true
      let failureOk ← checkEq "C5 control: the streamed response ends without a failure"
        (none : Option Error) failure
      let pieceOk ← checkEq "C5 control: the body arrives as one data piece per octet"
        (eventStreamBody.size, eventStreamBody.size, 1) (pieces, total, largest)
      let trailerOk ← checkEq "C5 control: the chunked body delivers its trailer section"
        true trailers
      stream.close
      finishSource source
      pure (failureOk && pieceOk && trailerOk)

/-- Assert the three-event sequence and the reconnection state after each event, then completion.
The expected values do not depend on how the carrier packed the body: a pull leaves the state at
the dispatch line of the event it returned. -/
def checkSequence {Error : Type} [Repr Error] (tag : String)
    (client : Client Error) : IO Bool := do
  let startOk ← checkState s!"{tag} the client starts with no reconnection state"
    ({} : State) client
  let first ← expectEvent s!"{tag} the first event carries its type, data, and last event ID"
    { eventType := "tick", data := "one", lastEventId := "7" } client
  let firstState ← checkState s!"{tag} the first event's block committed its retry and id lines"
    ({ lastEventId := "7", retry := some 250 } : State) client
  let second ← expectEvent s!"{tag} the second event keeps the last event ID of its block"
    { eventType := "message", data := "two", lastEventId := "7" } client
  let secondState ← checkState
    s!"{tag} a block without id or retry leaves the reconnection state alone"
    ({ lastEventId := "7", retry := some 250 } : State) client
  let third ← expectEvent s!"{tag} the third event carries the multi-byte payload"
    { eventType := "message", data := "héllo €", lastEventId := "8" } client
  let thirdState ← checkState s!"{tag} the third event's block committed its new id and retry lines"
    ({ lastEventId := "8", retry := some 900 } : State) client
  let completed ← expectCompletion
    s!"{tag} the trailer section and the unterminated tail complete without an event" client
  let completedState ← checkState
    s!"{tag} completion drops the unterminated final line and keeps the state"
    ({ lastEventId := "8", retry := some 900 } : State) client
  pure (startOk && first && firstState && second && secondState && third && thirdState &&
    completed && completedState)

/-- Pull three ordered events from one finite loopback response, reading the reconnection state
after each, then completion. The response is chunked and delivers a trailer section after the body.
`recvChunkSize` selects how the carrier packs the body: one octet per read, or the adapter's
default `65536`. The expected events and the state after each event are the same either way,
because the client feeds the parser only through the line that dispatches the event it returns. -/
def checkDelivery (variant : String) (recvChunkSize : UInt64) : IO Bool := do
  let tag := s!"C5 {variant}:"
  let source ← startSource (chunkedResponse eventStreamBody "X-Check" "done")
  let pool ← ssePool recvChunkSize
  match ← Client.connect pool (requestFor source.port "/events") with
  | .error error => do
      reportFailure s!"{tag} the loopback event-stream exchange starts"
        s!"the client reported {reprStr error}"
      finishSource source
      pure false
  | .ok client => do
      let headOk ← checkEq s!"{tag} the client exposes the loopback response status"
        200 client.head.status.code
      let typeOk ← checkEq s!"{tag} the response head names the event-stream content type"
        (some "text/event-stream")
        (client.head.headers.findSome? fun header =>
          if header.nameEq "content-type" then some header.value else none)
      let sequenceOk ← checkSequence tag client
      let again ← expectCompletion s!"{tag} a pull after completion reports completion again" client
      finishSource source
      pure (headOk && typeOk && sequenceOk && again)

/-! ## One carrier piece holding several events -/

/-- An in-memory carrier that delivers `pieces` from one streamed exchange. It exists to pin
behavior that must not depend on how a socket happens to pack the body; the loopback cases above
remain the real delivery evidence. -/
def pieceCarrier (pieces : Array Http.StreamPiece) :
    Http.Session.Pool.Carrier Unit Unit where
  acquire := fun _ => pure (.ok ())
  exchange := fun _ _ => pure (.error ())
  reusable? := fun _ => pure (.ok false)
  close := fun _ => pure none
  exchangeStream := some fun _ _ => do
    let remaining ← IO.mkRef pieces.toList
    pure (.ok {
      head := { status := { code := 200 } }
      read? := do
        match ← remaining.get with
        | [] => pure (.ok none)
        | piece :: rest => do
            remaining.set rest
            pure (.ok (some piece))
      close := pure () })

/-- A pool over the in-memory piece carrier, with the fixed time source and no idle retention. -/
def piecePool (pieces : Array Http.StreamPiece) : IO (Http.Session.Pool Unit Unit) := do
  let config : Http.Session.Pool.Config Unit := { maxIdlePerOrigin := 0, now := pure 0 }
  Http.Session.Pool.new config (pieceCarrier pieces)

/-- The whole delivery body arrives as one carrier piece, so every event is completed from the
same piece. The state after each pull must still be that event's dispatch state, not the state at
the end of the piece. -/
def checkSinglePiece : IO Bool := do
  let tag := "C5 single piece:"
  let pool ← piecePool #[.data eventStreamBody]
  match ← Client.connect pool (requestFor 8080 "/events") with
  | .error () => do
      reportFailure s!"{tag} the in-memory streamed exchange starts"
        "the client reported a failure"
      pure false
  | .ok client => do
      let sequenceOk ← checkSequence tag client
      let again ← expectCompletion s!"{tag} a pull after completion reports completion again" client
      pure (sequenceOk && again)

/-- A response whose body ends before its declared length reports the adapter's typed
`bodyTooShort` failure through the client, and the pull after it reports completion. -/
def checkFailurePropagation : IO Bool := do
  let source ← startSource (fixedLengthResponse 40 .empty)
  let pool ← ssePool 1
  match ← Client.connect pool (requestFor source.port "/short") with
  | .error error => do
      reportFailure "C5: the short response's head is still delivered"
        s!"the client reported {reprStr error}"
      finishSource source
      pure false
  | .ok client => do
      let headOk ← checkEq "C5: the short response's head is still delivered"
        200 client.head.status.code
      let failureOk ←
        match ← client.next? with
        | .error (.protocolFailed
            (Http.Engine.Failure.wire (Http.Wire.WireError.bodyTooShort 40))) => do
            IO.println
              "PASS C5: a body that ends early reports the adapter's typed failure unchanged"
            pure true
        | .error error => do
            reportFailure "C5: a body that ends early reports the adapter's typed failure unchanged"
              s!"the pull reported the failure {reprStr error}"
            pure false
        | .ok none => do
            reportFailure "C5: a body that ends early reports the adapter's typed failure unchanged"
              "the pull reported completion"
            pure false
        | .ok (some event) => do
            reportFailure "C5: a body that ends early reports the adapter's typed failure unchanged"
              s!"the pull delivered the event {repr event}"
            pure false
      let afterFailure ← expectCompletion
        "C5: a pull after the typed stream failure reports completion" client
      let stateOk ← checkState
        "C5: the typed stream failure leaves the committed reconnection state alone"
        ({} : State) client
      finishSource source
      pure (headOk && failureOk && afterFailure && stateOk)

end SseClientCheck

open SseClientCheck

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkSegmentation) && allOk
  allOk := (← checkDelivery "one-octet pieces" 1) && allOk
  allOk := (← checkDelivery "65536-octet reads" 65536) && allOk
  allOk := (← checkSinglePiece) && allOk
  allOk := (← checkFailurePropagation) && allOk
  if allOk then
    IO.println "sse client check: all assertions passed"
  else
    throw (IO.userError "sse client check: at least one assertion failed")

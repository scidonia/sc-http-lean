/-
  C1: the pinned `serveH1CarrierGroupPinnedStreaming` route delivers the request body to a consumer-owned `PinnedStreamingHandler`
  on the accepting carrier's owner lane, and the handler can answer from exactly the bytes it
  pulled.

  Actor: a package consumer that supplies its own application context and a `PinnedStreamingHandler`, and
  a local loopback HTTP client.

  Boundary: the public group-carrier `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` route plus the parsed TCP response
  the client reads.

  Given: one executor and the route's own carrier group bound on `127.0.0.1` at an ephemeral
  port. The handler context is a value of the consumer's own type, not a `ServerContext`. The
  handler pulls the live request body through `.end` and answers 202 with a finite, in-memory
  response source carrying exactly the bytes it pulled.

  When: the check-owned loopback client sends one fixed-length `POST /c1-owner-lane` whose body
  is a distinctive nonempty payload, and reads the single response through connection close.

  Then: the parsed response status is the status of the response the handler returned; the
  parsed wire body is the bytes the returned response's body source yields; and those source
  bytes are the exact request payload the client sent. Presence of expected text in the raw
  bytes is not the assertion.

  Why: C1 pins that a pinned handler receives the accepted connection's live request body on the
  owner lane and can answer from exactly the bytes it pulled. It covers no keep-alive, limit,
  upgrade, or streaming behavior.

  Run from the package directory:
    lake build http-server-leanin-c3-check && lake exe http-server-leanin-c3-check
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import Std.Async.TCP
import Std.Sync.Mutex

open Http
open Http.Server

namespace C1ServeContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq (label : String) (expected actual : Nat) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {expected}, got {actual}"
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
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-! ## In-memory bodies -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the response. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- Drain a body source the way the route does, returning exactly the bytes its reader yields.
A reader that reports an error fails here rather than yielding a partial body. -/
partial def drainSource (source : BodySource) : IO ByteArray := do
  let reader ← source.openReader
  let rec go (acc : ByteArray) : IO ByteArray := do
    match ← reader.next with
    | .piece piece => go (acc ++ piece)
    | .end => pure acc
    | .error detail =>
      throw (IO.userError s!"the response body source reported the error {detail}")
  go ByteArray.empty

/-! ## The pinned handler

A `Pinned` step runs no plain `IO`. Recording the exact response the handler returns is ordinary
`IO`, so it crosses to the shared side and back through the public crossings. -/

/-- Run one plain `IO` action from a pinned step and resume the pinned computation on the
connection's carrier with its result. -/
def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

/-- The consumer's own handler context: a value the route carries to the handler instead of a
`ServerContext`. Its type is the application's, so the route's context parameter is exercised
with a separate value. -/
structure AppContext where
  /-- A value that identifies this consumer's context. -/
  owner : String

/-- Pull the live request body through its end, returning exactly the bytes its reader yielded. -/
partial def drainRequest (request : HttpServerLeanin.PinnedRequest)
    (acc : ByteArray := ByteArray.empty) : LeanIn.Runtime.Pinned ByteArray := do
  match ← request.body.next with
  | .piece piece => drainRequest request (acc ++ piece)
  | .end => pure acc
  | .error detail =>
    throw (.userError s!"the request body reported the error {detail}")

/-- The status the pinned handler returns and the scenario asserts: one value used by both. -/
def expectedStatus : Http.Status := { code := 202 }

/-- The pinned handler: pull the request body through `.end`, build a finite in-memory status-202
source from exactly those bytes, and record the exact source it returns. -/
def pinnedHandler (returnedSource : IO.Ref (Option BodySource)) :
    HttpServerLeanin.PinnedStreamingHandler AppContext :=
  fun _context request => do
    let body ← drainRequest request
    let source : BodySource :=
      { length := some body.size, openReader := onePieceReader body }
    pinnedIO (returnedSource.set (some source))
    pure { status := expectedStatus, body := some source }

/-! ## The wire response -/

/-- The status code and body bytes the wire carries, parsed by the shared response decoder
rather than by reading substrings of the raw bytes. -/
structure ParsedResponse where
  statusCode : Nat
  body : ByteArray

def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .post
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ => throw "the served response ended inside its head or body framing"
  | .terminal _ => throw "the served response ended without a parsed status line"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ => pure { statusCode := head.status.code, body := body }
      | .error error =>
        throw s!"the served response body does not complete: {repr error}"
      | _ => throw "the served response body did not reach its terminal state"

/-! ## The loopback client -/

/-- The distinctive request payload the handler must pull. -/
def requestPayload : ByteArray := "C1-owner-lane-payload-0123456789".toUTF8

/-- One ordinary request: a fixed target and a fixed nonempty body, with a request-side close so
the connection's end marks the response's end. -/
def serveRequest : ByteArray :=
  ("POST /c1-owner-lane HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
      ++ toString requestPayload.size ++ "\r\nConnection: close\r\n\r\n").toUTF8
    ++ requestPayload

/-- The bound address the route publishes, handed to the check's client once the group listens. -/
structure Announce where
  state : Std.Mutex (Option Std.Net.SocketAddress)
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit :=
  announce.state.atomically do
    set (some address)
    announce.cv.notifyAll

def Announce.wait (announce : Announce) : IO Std.Net.SocketAddress :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some address => return address
      | none =>
        throw (IO.userError "C1: the route woke without publishing its bound address"))

/-- Send the fixed request and read every response byte through the connection's end. -/
def exchange (address : Std.Net.SocketAddress) : IO ByteArray := do
  let client ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client serveRequest)
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 65536) with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-! ## The scenario -/

def runCheck : IO Bool := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let hooks ← LeanIn.Runtime.Hooks.new
  let _ := hooks
  let announce ← Announce.new
  let returnedSource ← IO.mkRef (none : Option BodySource)
  let context : AppContext := { owner := "c1-owner-lane" }
  -- The public group-carrier route starts its own carriers and binds the caller's address; it
  -- runs to completion when its one accepted connection has drained.
  let server ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor context 1 (LeanIn.Runtime.loopback 0)
          (pinnedHandler returnedSource) (forceHandoff := true) (count? := some 1)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  let address ← Announce.wait announce
  let wire ← exchange address
  let served ← match ← IO.wait server with
    | .ok () => pure true
    | .error error => do
      reportFailure "C1: the group-carrier route completes its one exchange"
        s!"the route failed: {error}"
      pure false
  LeanIn.Runtime.Io.stop
  if !served then
    pure false
  else
    match parseWireResponse wire with
    | .error detail => do
      reportFailure "C1: the served response parses" detail
      pure false
    | .ok parsed => do
      match ← returnedSource.get with
      | none => do
        reportFailure "C1: the handler builds its response source"
          "the handler recorded no response source"
        pure false
      | some source => do
        let statusOk ← checkEq
          "C1: the parsed status is the status the handler returned"
          expectedStatus.code parsed.statusCode
        -- The bytes the returned response's own source yields, opened after the exchange.
        let sourceBody ← drainSource source
        let bodyOk ← checkEqBytes
          "C1: the parsed body is the bytes the handler's response source yields"
          sourceBody parsed.body
        let payloadOk ← checkEqBytes
          "C1: the parsed body is the exact request payload the client sent"
          parsed.body requestPayload
        pure (statusOk && bodyOk && payloadOk)

/-! ## Handler error on the pinned route

A handler that raises before returning a response writes no response byte and ends its connection.
The serving route's outer `IO` task still completes normally, and its inner result is exactly the
`IO.Error` the handler raised, so a caller reads the handler's typed failure rather than an outer
task failure. The normal 204 control on the same route runs first, so the raw-wire detector is
known to observe response bytes before the raising handler's connection is measured as empty. -/

/-- The fixed message the raising handler supplies and the scenario asserts: one value used by
both, so the supplied error and the asserted error cannot disagree. -/
def handlerErrorMessage : String := "the supplied handler raises before returning a response"

/-- The normal-response control target on the same pinned route. -/
def controlTarget : String := "/c1-handler-error-control"

/-- The target whose handler raises before returning a response. -/
def handlerErrorTarget : String := "/c1-handler-error"

/-- The supplied handler: the control target answers a normal 204 with no body, the error target
raises the fixed message before returning, and any other target is unexpected. -/
def characterizationHandler : HttpServerLeanin.PinnedStreamingHandler AppContext :=
  fun _context request => do
    if request.head.target == controlTarget then
      pure { status := { code := 204 }, body := none }
    else if request.head.target == handlerErrorTarget then
      throw (.userError handlerErrorMessage)
    else
      pure { status := { code := 404 }, body := none }

/-- A bodyless request with a request-side close, so the connection's end marks the response's. -/
def bodylessRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

/-- Send one request and read every response byte through the connection's end. -/
def exchangeBodyless (address : Std.Net.SocketAddress) (request : ByteArray) : IO ByteArray := do
  let client ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client request)
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 65536) with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- The observation beside the C1 scenario: on the public pinned route the normal 204 control
delivers response bytes, the raising handler delivers none, the route's inner result is exactly
the handler's `.userError`, and the route's outer task completes. -/
def runHandlerErrorCharacterization : IO Bool := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let context : AppContext := { owner := "c1-handler-error" }
  -- The task body returns the route's inner result unchanged, so an outer `.error` from `IO.wait`
  -- is a task failure distinct from the handler error the route reports in its own result.
  let server ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor context 1 (LeanIn.Runtime.loopback 0)
          characterizationHandler (forceHandoff := true) (count? := some 2)
          (announce := fun address _ => Announce.publish announce address)
      pure outcome)
    _root_.Task.Priority.dedicated
  let address ← Announce.wait announce
  -- The control exchange runs first, so the detector is known to observe response bytes before
  -- the raising handler's connection is measured as empty.
  let controlWire ← exchangeBodyless address (bodylessRequest controlTarget)
  let controlOk ←
    if !controlWire.isEmpty then do
      IO.println "PASS handler error: the normal 204 control delivers response bytes"
      pure true
    else do
      reportFailure "handler error: the normal 204 control delivers response bytes"
        "the control connection ended with no response byte"
      pure false
  let errorWire ← exchangeBodyless address (bodylessRequest handlerErrorTarget)
  let errorWireOk ←
    if errorWire.isEmpty then do
      IO.println "PASS handler error: the raising handler delivers no response bytes"
      pure true
    else do
      reportFailure "handler error: the raising handler delivers no response bytes"
        s!"{errorWire.size} response octets arrived: {describeBytes errorWire}"
      pure false
  let servedOk ← match ← IO.wait server with
    | .error error => do
      reportFailure "handler error: the serving route task completes"
        s!"the route task failed: {error}"
      pure false
    | .ok outcome => do
      IO.println "PASS handler error: the serving route task completes"
      match outcome with
      | .ok () => do
        reportFailure "handler error: the inner route result is the handler's typed error"
          "the route returned the inner .ok () instead of the handler's error"
        pure false
      | .error (.userError message) =>
        if message == handlerErrorMessage then do
          IO.println "PASS handler error: the inner route result is the handler's typed error"
          pure true
        else do
          reportFailure "handler error: the inner route result is the handler's typed error"
            s!"the route returned a userError whose message is {reprStr message}"
          pure false
      | .error other => do
        reportFailure "handler error: the inner route result is the handler's typed error"
          s!"the route returned another error constructor: {other}"
        pure false
  LeanIn.Runtime.Io.stop
  pure (controlOk && errorWireOk && servedOk)

end C1ServeContract

open C1ServeContract

def main : IO UInt32 := do
  let c1 ← runCheck
  let handlerError ← runHandlerErrorCharacterization
  if c1 && handlerError then do
    IO.println "C1 pinned serve contract: all assertions passed"
    pure 0
  else do
    IO.println "C1 pinned serve contract: at least one assertion failed"
    pure 1

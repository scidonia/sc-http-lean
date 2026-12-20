/-
  H2 seam contract: the repository's own HTTP/2 client session drives the repository's own
  `serveH2CarrierGroupPinnedStreaming` route over one real loopback TCP connection.

  Actor: a Lean caller of `Http.Session` that builds a pool from `TransportLeanin.H2.h2Pool`
  (a pinned `Config`, an executor, the carrier loop it owns from `Runtime.withCarrierLoop`, and
  `Controls`), derives the session transport with `Http.Session.Pool.toTransport`, constructs a
  literal `Http.Session.Session` over that transport, and issues
  `Http.Session.Session.openStream` from the owner thread inside the `withCarrierLoop`
  continuation.

  Boundary: a real loopback TCP connection between the repository's client stack
  (`TransportLeanin.H2.h2Pool` → `Http.Session.Pool.toTransport` →
  `Http.Session.Session.openStream`) and the public `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming` route bound on
  `127.0.0.1`.

  Given: each scenario starts `serveH2CarrierGroupPinnedStreaming` on its own executor with default options, a scripted
  handler whose response heads and body sources are constructed by the check, and a check-owned
  handler register; the expected response bodies are derived by draining the same scripted body
  sources the handler returns. The client stack is the repository's real code; the only doubles
  are the scripted handlers and the check-owned register. No external network, peer process,
  model, clock, or fixture file is used.

  When:
  1. The client session opens one GET stream through `Session.openStream` and awaits its handle.
  2. The client session opens two GET streams on one connection before awaiting either handle,
     then awaits both handles.
  3. The server handler raises before any response byte on one scripted stream while a sibling
     stream is served on the same connection; the client session opens both streams before
     awaiting either handle and awaits the failing stream's handle and the sibling's handle.

  Then:
  1. The handle's final response carries the handler's scripted status, headers, and body octets
     byte-for-byte, and the handler recorded the request path.
  2. The two handles report distinct peer stream identifiers 1 and 3 in some assignment, each
     handle's reported identifier matches the server handler's recorded stream identifier for
     that handle's request path, and each handle returns its own path's scripted status, headers,
     and body octets.
  3. The failing stream's handle observes a typed `StreamFailure.transport` carrying
     `TransportLeanin.Error.receiveFailed` with the route's `RST_STREAM` refusal rendered for
     `ProtocolError.reset 2` (the route's `INTERNAL_ERROR` reset), while the sibling handle
     returns its own scripted status, headers, and body octets; each handle's identifier matches
     the server handler's recorded stream identifier for its path.

  Why: the client stack and the serving route meet at the loopback TCP boundary, so their
  request/response agreement, multiplexed stream identity, and stream-local failure scoping are
  established across both implementations rather than against either one's fixture peer.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-seam-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-seam-contract'
-/
import Http.H2
import Http.Server
import Http.Session
import Http.Session.Pool
import Http.Value
import HttpServerLeanin
import H2Peer
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Net.Tcp
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex
import TransportLeanin.H2.Pool

open Http
open HttpServerLeanin
open H2Peer
open TransportLeanin

namespace H2SeamContract

/-! ## Check-owned scripted values and handler register -/

/-- The checked header fields a scripted response carries, in wire order. -/
def makeHeaders (pairs : Array (String × String)) : IO (Array Http.Header) := do
  let mut out : Array Http.Header := #[]
  for pair in pairs do
    match Http.Header.of? pair.1 pair.2 with
    | .ok header => out := out.push header
    | .error error =>
        throw (IO.userError
          s!"the scripted header {reprStr pair.1} is invalid: {reprStr error}")
  pure out

/-- Drain a scripted body source the way the server does, returning exactly the bytes its reader
yields. -/
partial def drainSource (source : BodySource) : IO ByteArray := do
  let reader ← source.openReader
  let rec go (acc : ByteArray) : IO ByteArray := do
    match ← reader.next with
    | .piece piece => go (acc ++ piece)
    | .end => pure acc
    | .error detail =>
        throw (IO.userError s!"the scripted body source reported the error {detail}")
  go ByteArray.empty

structure HandlerEntry where
  path : String
  streamId : UInt32
  started : Bool := false
  completed : Bool := false
  deriving Repr

structure HandlerRegisterState where
  entries : Array HandlerEntry := #[]

def recordHandlerStart (register : Std.Mutex HandlerRegisterState) (path : String)
    (streamId : UInt32) : IO Unit :=
  register.atomically do
    let before ← get
    set { before with
          entries := before.entries.push { path := path, streamId := streamId, started := true } }

def recordHandlerComplete (register : Std.Mutex HandlerRegisterState) (path : String) : IO Unit :=
  register.atomically do
    let before ← get
    let entries := before.entries.map fun entry =>
      if entry.path == path then { entry with completed := true } else entry
    set { before with entries := entries }

def snapshotHandlerRegister (register : Std.Mutex HandlerRegisterState) :
    IO HandlerRegisterState :=
  register.atomically do pure (← get)

def findHandlerEntry? (state : HandlerRegisterState) (path : String) : Option HandlerEntry :=
  state.entries.findSome? fun entry =>
    if entry.path == path then some entry else none

/-- Assert a boolean condition with a caller-supplied failure detail. -/
def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    reportPass label
    pure true
  else do
    reportFailure label detail
    pure false

/-- Assert the handler recorded `path` with the given completion state and, when supplied, the
stream identifier the client handle reported. -/
def checkHandlerEntry (label : String) (path : String) (expectedId? : Option UInt32)
    (expectedCompleted : Bool) (state : HandlerRegisterState) : IO Bool := do
  match findHandlerEntry? state path with
  | none => do
      reportFailure s!"{label}: handler record for {path}"
        s!"no handler entry was recorded for {path}"
      pure false
  | some entry => do
      let startedOk ← checkThat s!"{label}: handler started for {path}"
        "the handler entry did not record a start" entry.started
      let idOk ← match expectedId? with
        | some id =>
            checkEq s!"{label}: handle stream identifier matches the server handler for {path}"
              (some id) (some entry.streamId)
        | none => pure true
      let completeOk ← checkEq s!"{label}: handler completion for {path}"
        expectedCompleted entry.completed
      pure (startedOk && idOk && completeOk)

/-! ## Loopback session harness -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

private def withSession {α : Type} (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor)
    (body : Http.Session.Session TransportLeanin.Error → IO α) : IO α := do
  let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
    { maxIdlePerOrigin := 0
      now := pure 0 }
  let sessionConfig : Http.Session.Config TransportLeanin.Error :=
    { classify := fun _ => .permanent
      policy := { maxAttempts := 1 } }
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  let controls ← TransportLeanin.Controls.withoutStop hooks clock
  let config : TransportLeanin.Config := { clientKind := .pinned }
  let pool :
      Http.Session.Pool TransportLeanin.H2.Connection TransportLeanin.Error ←
    TransportLeanin.H2.h2Pool poolConfig config executor lp (pure controls)
  let session : Http.Session.Session TransportLeanin.Error :=
    { config := sessionConfig
      transport := Http.Session.Pool.toTransport pool }
  let result ← body session
  pool.sweep
  pure result

/-- Serve `handler` through the public `serveH2CarrierGroupPinnedStreaming` route on a fresh executor, run the client stack
on its own `withCarrierLoop` loop and executor once the route publishes its address, and return
the client's result once the route and client have both finished. The client is responsible for
closing its connection so the count-bounded route can drain. -/
private def withServedH2 {α : Type} (handler : HttpServerLeanin.H2StreamingHandler Unit)
    (client : Nat → LeanIn.Runtime.Io.CarrierLoop → CheckExecutor → IO α) :
    IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH2CarrierGroupPinnedStreaming executor () 1 (LeanIn.Runtime.loopback 0) handler
          (fun _ => pure ()) (count? := some 1)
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
          pure (.ok (← client port loop clientExecutor))
        catch error => pure (.error error)
      clientExecutor.stop
      pure result
    match outcome with
    | .error error => do
        executor.stop
        let _ ← IO.wait server
        let finished ← IO.hasFinished server
        if finished then do
          LeanIn.Runtime.Io.stop
          pure (Except.error error)
        else
          pure (Except.error
            (.userError "the H2 route task had not finished after the client error"))
    | .ok value => do
        let served : Except IO.Error Unit ← match ← IO.wait server with
          | .ok () => pure (.ok ())
          | .error error => pure (.error error)
        LeanIn.Runtime.Io.stop
        match served with
        | .ok () => pure (Except.ok value)
        | .error error => pure (Except.error error)

def streamRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

/-! ## Response and failure assertions -/

/-- Assert one await outcome is a response with the exact scripted status, headers, and body
octets. -/
def checkResponseOutcome (label : String) (expectedStatus : Nat)
    (expectedHeaders : Array Http.Header) (expectedBody : ByteArray)
    (outcome : Except (Http.Session.StreamFailure TransportLeanin.Error) Http.Response) :
    IO Bool :=
  match outcome with
  | .error failure => do
      reportFailure s!"{label}: a response is observed"
        s!"await returned a typed failure: {reprStr failure}"
      pure false
  | .ok response => do
      let statusOk ← checkEq s!"{label}: status" expectedStatus response.status.code
      let headersOk ← checkEq s!"{label}: headers" expectedHeaders response.headers
      let bodyOk ← checkEqBytes s!"{label}: body" expectedBody response.body
      pure (statusOk && headersOk && bodyOk)

/-- RFC 9113 §7 INTERNAL_ERROR: the reset code the route writes on a stream-local failure before
any response byte. -/
def rfcInternalErrorCode : UInt32 := 2

/-- The refusal detail the client stack renders for a peer reset, derived from the protocol value
and the route's rendering form rather than retyped. -/
def resetRefusalDetail : String :=
  s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset rfcInternalErrorCode)}"

/-- Assert a failure is the typed transport class carrying the server's rendered reset refusal
detail. The class is matched by constructor, never by rendered text alone. -/
def checkTransportFailure (label : String) (expectedDetail : String)
    (failure : Http.Session.StreamFailure TransportLeanin.Error) : IO Bool :=
  match failure with
  | .transport (.receiveFailed detail) => do
      IO.println
        s!"PASS {label}: the failure is StreamFailure.transport carrying Error.receiveFailed"
      checkEq s!"{label}: the detail carries the server's rendered reset refusal"
        expectedDetail detail
  | .transport error => do
      reportFailure s!"{label}: the failure class"
        s!"expected StreamFailure.transport (Error.receiveFailed detail), got StreamFailure.transport {reprStr error}"
      pure false
  | other => do
      reportFailure s!"{label}: the failure class"
        s!"expected StreamFailure.transport (Error.receiveFailed detail), got {reprStr other}"
      pure false

/-- Assert one await outcome is the typed transport failure with the expected reset detail. -/
def checkTypedFailureOutcome (label : String) (expectedDetail : String)
    (outcome : Except (Http.Session.StreamFailure TransportLeanin.Error) Http.Response) :
    IO Bool :=
  match outcome with
  | .error failure => checkTransportFailure label expectedDetail failure
  | .ok response => do
      reportFailure s!"{label}: a typed failure is observed"
        s!"await returned ok with status {response.status.code} and {response.body.size} body octets"
      pure false

/-! ## Scenario 1 — one stream through the client stack to serveH2CarrierGroupPinnedStreaming -/

def seamSinglePath : String := "/seam-single"
def seamSingleStatus : Nat := 200
def seamSingleBodyBytes : ByteArray := "single-stream-scripted-body".toUTF8

def runSingleScenario : IO Bool := do
  let label := "Seam single stream"
  let bodySource := finiteSource seamSingleBodyBytes
  let expectedBody ← drainSource bodySource
  let headers ← makeHeaders #[("x-seam", "single"), ("content-type", "text/plain")]
  let register ← Std.Mutex.new ({} : HandlerRegisterState)
  let handler : HttpServerLeanin.H2StreamingHandler Unit :=
    fun _ request => do
      eio (recordHandlerStart register request.head.path request.streamId)
      eio (recordHandlerComplete register request.head.path)
      pure { status := { code := seamSingleStatus }, headers := headers, body := some bodySource }
  let outcome ← withServedH2 handler fun port loop clientExecutor =>
    withSession loop clientExecutor fun session => do
      match ← Http.Session.Session.openStream session (streamRequest port seamSinglePath) with
      | .error failure => do
          reportFailure label
            s!"Session.openStream returned a typed failure: {reprStr failure}"
          pure false
      | .ok handle => do
          match ← handle.await with
          | .error failure => do
              reportFailure label
                s!"StreamHandle.await returned a typed failure: {reprStr failure}"
              pure false
          | .ok response => do
              let statusOk ← checkEq
                s!"{label}: response status is the handler's scripted status"
                seamSingleStatus response.status.code
              let headersOk ← checkEq
                s!"{label}: response headers equal the handler's scripted headers"
                headers response.headers
              let bodyOk ← checkEqBytes
                s!"{label}: response body octets equal the handler's scripted source"
                expectedBody response.body
              let state ← snapshotHandlerRegister register
              let handlerOk ← checkHandlerEntry label seamSinglePath none true state
              pure (statusOk && headersOk && bodyOk && handlerOk)
  match outcome with
  | .error error => do
      reportFailure label s!"the route or client failed: {error}"
      pure false
  | .ok ok => pure ok

/-! ## Scenario 2 — two concurrent streams on one client connection -/

def seamFirstPath : String := "/seam-first"
def seamSecondPath : String := "/seam-second"
def seamFirstStatus : Nat := 200
def seamSecondStatus : Nat := 201
def seamFirstBodyBytes : ByteArray := "first-stream-response".toUTF8
def seamSecondBodyBytes : ByteArray := "second-stream-response".toUTF8

def runTwoStreamsScenario : IO Bool := do
  let label := "Seam two concurrent streams"
  let firstSource := finiteSource seamFirstBodyBytes
  let secondSource := finiteSource seamSecondBodyBytes
  let firstExpected ← drainSource firstSource
  let secondExpected ← drainSource secondSource
  let firstHeaders ← makeHeaders #[("x-seam-order", "first")]
  let secondHeaders ← makeHeaders #[("x-seam-order", "second")]
  let register ← Std.Mutex.new ({} : HandlerRegisterState)
  let handler : HttpServerLeanin.H2StreamingHandler Unit :=
    fun _ request => do
      eio (recordHandlerStart register request.head.path request.streamId)
      if request.head.path == seamFirstPath then do
        eio (recordHandlerComplete register seamFirstPath)
        pure { status := { code := seamFirstStatus }, headers := firstHeaders,
               body := some firstSource }
      else if request.head.path == seamSecondPath then do
        eio (recordHandlerComplete register seamSecondPath)
        pure { status := { code := seamSecondStatus }, headers := secondHeaders,
               body := some secondSource }
      else
        throw (IO.userError s!"unexpected request path {request.head.path}")
  let outcome ← withServedH2 handler fun port loop clientExecutor =>
    withSession loop clientExecutor fun session => do
      match ← Http.Session.Session.openStream session (streamRequest port seamFirstPath) with
      | .error failure => do
          reportFailure label
            s!"opening the first stream returned a typed failure: {reprStr failure}"
          pure false
      | .ok firstHandle =>
        match ← Http.Session.Session.openStream session (streamRequest port seamSecondPath) with
        | .error failure => do
            reportFailure label
              s!"opening the second stream before either await returned a typed failure: {reprStr failure}"
            pure false
        | .ok secondHandle => do
            IO.println s!"PASS {label}: both handles are open before either await"
            let firstId? ← firstHandle.streamId?
            let secondId? ← secondHandle.streamId?
            let firstOutcome ← firstHandle.await
            let secondOutcome ← secondHandle.await
            let state ← snapshotHandlerRegister register
            let idsOk ← checkThat
              s!"{label}: the two handles report distinct peer stream identifiers 1 and 3"
              s!"expected (some 1, some 3) or (some 3, some 1), got {reprStr firstId?} and {reprStr secondId?}"
              ((firstId? == some (1 : UInt32) && secondId? == some (3 : UInt32)) ||
               (firstId? == some (3 : UInt32) && secondId? == some (1 : UInt32)))
            let firstEntryOk ← checkHandlerEntry label seamFirstPath firstId? true state
            let secondEntryOk ← checkHandlerEntry label seamSecondPath secondId? true state
            let firstResponseOk ← checkResponseOutcome
              s!"{label}: first handle" seamFirstStatus firstHeaders firstExpected firstOutcome
            let secondResponseOk ← checkResponseOutcome
              s!"{label}: second handle" seamSecondStatus secondHeaders secondExpected secondOutcome
            pure (idsOk && firstEntryOk && secondEntryOk && firstResponseOk && secondResponseOk)
  match outcome with
  | .error error => do
      reportFailure label s!"the route or client failed: {error}"
      pure false
  | .ok ok => pure ok

/-! ## Scenario 3 — a pre-response stream failure is scoped to its stream -/

def seamFailsPath : String := "/seam-fails"
def seamSiblingPath : String := "/seam-sibling"
def seamFailureMessage : String := "scripted handler failure before any response byte"
def seamSiblingStatus : Nat := 202
def seamSiblingBodyBytes : ByteArray := "sibling-response-after-stream-failure".toUTF8

def runFailureScopingScenario : IO Bool := do
  let label := "Seam failure scoping"
  let siblingSource := finiteSource seamSiblingBodyBytes
  let siblingExpected ← drainSource siblingSource
  let siblingHeaders ← makeHeaders #[("x-seam-scope", "sibling")]
  let register ← Std.Mutex.new ({} : HandlerRegisterState)
  let raisedError : IO.Error := IO.userError seamFailureMessage
  let handler : HttpServerLeanin.H2StreamingHandler Unit :=
    fun _ request => do
      eio (recordHandlerStart register request.head.path request.streamId)
      if request.head.path == seamFailsPath then
        throw raisedError
      else if request.head.path == seamSiblingPath then do
        eio (recordHandlerComplete register seamSiblingPath)
        pure { status := { code := seamSiblingStatus }, headers := siblingHeaders,
               body := some siblingSource }
      else
        throw (IO.userError s!"unexpected request path {request.head.path}")
  let outcome ← withServedH2 handler fun port loop clientExecutor =>
    withSession loop clientExecutor fun session => do
      match ← Http.Session.Session.openStream session (streamRequest port seamFailsPath) with
      | .error failure => do
          reportFailure label
            s!"opening the failing stream returned a typed failure: {reprStr failure}"
          pure false
      | .ok failingHandle =>
        match ← Http.Session.Session.openStream session (streamRequest port seamSiblingPath) with
        | .error failure => do
            reportFailure label
              s!"opening the sibling stream returned a typed failure: {reprStr failure}"
            pure false
        | .ok siblingHandle => do
            IO.println s!"PASS {label}: both stream handles are open before either await"
            let failingId? ← failingHandle.streamId?
            let siblingId? ← siblingHandle.streamId?
            let failingOutcome ← failingHandle.await
            let siblingOutcome ← siblingHandle.await
            let state ← snapshotHandlerRegister register
            let distinctOk ← checkThat
              s!"{label}: the failing and sibling handles report distinct stream identifiers"
              s!"got {reprStr failingId?} and {reprStr siblingId?}"
              (failingId?.isSome && siblingId?.isSome && failingId? != siblingId?)
            let failingEntryOk ←
              checkHandlerEntry label seamFailsPath failingId? false state
            let siblingEntryOk ←
              checkHandlerEntry label seamSiblingPath siblingId? true state
            let failingOk ← checkTypedFailureOutcome
              s!"{label}: failing stream handle" resetRefusalDetail failingOutcome
            let siblingOk ← checkResponseOutcome
              s!"{label}: sibling stream handle" seamSiblingStatus siblingHeaders siblingExpected
              siblingOutcome
            pure (distinctOk && failingEntryOk && siblingEntryOk && failingOk && siblingOk)
  match outcome with
  | .error error => do
      reportFailure label s!"the route or client failed: {error}"
      pure false
  | .ok ok => pure ok

def run : IO Bool := do
  let single ← runSingleScenario
  let twoStreams ← runTwoStreamsScenario
  let failureScoping ← runFailureScopingScenario
  pure (single && twoStreams && failureScoping)

end H2SeamContract

open H2SeamContract

def main : IO UInt32 := do
  let passed ← run
  if passed then do
    IO.println "H2 seam contract: all assertions passed"
    pure 0
  else do
    IO.println "H2 seam contract: at least one assertion failed"
    pure 1

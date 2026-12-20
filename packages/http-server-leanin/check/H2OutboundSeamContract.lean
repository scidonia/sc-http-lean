/-
  Outbound seam contract: the repository's dispatched HTTP/2 client drives the repository's own
  `serveH2CarrierGroupPinnedStreaming` route over one real loopback TCP connection.

  Actor: a Lean caller of `TransportLeanin.H2.Outbound` — the owner thread inside
  `LeanIn.Runtime.withCarrierLoop` for `connect`, C's `StreamHandle.await`, A's handle await and
  `Session.close`, and a second OS thread that never enters the loop for A's parked consumer
  `StreamHandle.await`.

  Boundary: a real loopback TCP connection on `127.0.0.1` between the dispatched client stack
  (`Outbound.connect` → `Outbound.Session.openStream` → `Outbound.StreamHandle.await`, plus
  `Outbound.Session.close`) and the public `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming` route bound on
  `127.0.0.1`, with per-stream dispatch on the client side.

  Given: each scenario starts `serveH2CarrierGroupPinnedStreaming` on its own executor with default options, a scripted
  handler whose response heads and body sources are constructed by the check, a check-owned
  handler register recording each request's path and stream identifier, a check-owned cell
  recording the non-owner thread's await outcome, and an in-process one-shot gate shared between
  the check's owner thread and the `/parked` handler, which parks on it before returning its
  scripted response. The expected response bodies are derived by draining the same scripted body
  sources the handler returns. The dispatched client stack and the serving route are the
  repository's real code; the only doubles are the scripted handlers, the check-owned register
  and await-outcome cell, and the gate. No external network, peer process, model, clock, or
  fixture file is used.

  When:
  1. The owner thread connects over one loopback connection, opens stream A (`GET /parked`) and
     stream C (`GET /released`) before awaiting either, and starts a non-owner thread T_A that
     calls A's `StreamHandle.await` directly and records its outcome in the check-owned cell; the
     server-side `/parked` handler is held by the in-process gate before returning its response.
  2. The owner awaits C's handle while the gate still holds the `/parked` handler and T_A's await
     on A is outstanding; the owner asserts C's scripted response on C's own handle, observes that
     the gate is still closed and that T_A's outcome cell is unresolved, and only then releases
     the gate.
  3. The owner releases the gate, awaits A's own handle to drive the carrier loop, joins T_A, and
     closes the session.
  4. A second scenario opens stream P (`GET /held`), whose server-side scripted handler is held by
     a second in-process one-shot gate before any response; a non-owner thread T_P resolves an
     entry-intent promise immediately before calling P's `StreamHandle.await` directly and records
     its outcome in its own check-owned cell. The owner waits the entry-intent promise, calls
     P's `StreamHandle.cancel`, awaits P's own handle to drive the carrier loop, observes T_P's
     recorded outcome, releases the second gate, and closes the session.

  Then:
  1. C's own handle returns C's scripted status, headers, body octets, and version major 2 while
     the server gate is still closed and T_A's await on A is still outstanding — the parked
     client-side await does not occupy the connection lane while the server completes the sibling;
     after the gate releases, A's own handle returns A's scripted status, headers, body octets,
     and version major 2, and T_A's recorded outcome is that same scripted response; the server
     handler register records both request paths as started and completed with distinct peer
     stream identifiers 1 and 3 in some assignment; `Session.close` returns none.
  2. P's cancel returns `.ok ()`, P's own handle returns exactly the typed
     `StreamFailure.cancelled`, and T_P's recorded outcome is that same typed cancellation — an
     entered non-owner await receives the owner's typed cancellation as its terminal outcome, with
     the second gate guaranteeing the cancellation took effect rather than being ignored.

  Why: the dispatched client and the serving route meet at the loopback TCP boundary, so the
  client-side property that a parked consumer's await releases the connection lane while the
  server completes a sibling is established across both implementations rather than against a
  fixture peer.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-outbound-seam-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-outbound-seam-contract'
-/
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
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.H2.Outbound

open Http
open HttpServerLeanin
open H2Peer
open TransportLeanin

namespace H2OutboundSeamContract

/-! ## Check-owned scripted values, handler register and gate -/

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

/-- Check-owned cell holding the non-owner thread's await outcome once it returns. While the cell
still holds `none`, the thread's `StreamHandle.await` has not returned. -/
structure AwaitCell where
  outcome : Std.Mutex
    (Option (Except TransportLeanin.H2.Outbound.StreamFailure Http.Response))

def AwaitCell.new : IO AwaitCell := do
  let outcome ← Std.Mutex.new
    (none : Option (Except TransportLeanin.H2.Outbound.StreamFailure Http.Response))
  pure { outcome := outcome }

/-- Record the non-owner thread's await outcome in the cell. -/
def AwaitCell.record (cell : AwaitCell)
    (value : Except TransportLeanin.H2.Outbound.StreamFailure Http.Response) : IO Unit :=
  cell.outcome.atomically do set (some value)

/-- Observe the cell without waiting: `none` means the non-owner await has not returned. -/
def AwaitCell.snapshot (cell : AwaitCell) :
    IO (Option (Except TransportLeanin.H2.Outbound.StreamFailure Http.Response)) :=
  cell.outcome.atomically do pure (← get)

/-! ## Loopback serveH2CarrierGroupPinnedStreaming harness -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

/-- The loopback address for the route's bound port on `127.0.0.1`. -/
def loopbackAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

/-- The controls the pinned outbound dispatcher expects, without a stop signal. -/
def freshControls (executor : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  Controls.withoutStop hooks clock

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

/-! ## Response assertions -/

/-- Assert one await outcome is a parsed response with the exact scripted status, headers, body
octets, and version major 2 on the handle that produced it. -/
def checkResponseOutcome (label : String) (expectedStatus : Nat)
    (expectedHeaders : Array Http.Header) (expectedBody : ByteArray)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Http.Response) : IO Bool :=
  match outcome with
  | .error failure => do
      reportFailure label
        s!"expected a parsed response, got typed failure {reprStr failure}"
      pure false
  | .ok response => do
      let statusOk ← checkEq s!"{label}: status is {expectedStatus}"
        expectedStatus response.status.code
      let headersOk ← checkEq s!"{label}: headers equal the handler's scripted headers"
        expectedHeaders response.headers
      let bodyOk ← checkEqBytes s!"{label}: body octets equal the handler's scripted source"
        expectedBody response.body
      let versionOk ← checkEq s!"{label}: response version major is 2"
        2 response.version.major
      pure (statusOk && headersOk && bodyOk && versionOk)

/-- Assert an await outcome is exactly the typed `StreamFailure.cancelled` constructor, never by
rendered text. -/
def checkCancelledOutcome (label : String)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Http.Response) : IO Bool :=
  match outcome with
  | .error .cancelled => do
      reportPass s!"{label}: outcome is the typed StreamFailure.cancelled"
      pure true
  | .error other => do
      reportFailure s!"{label}: outcome is the typed StreamFailure.cancelled"
        s!"expected StreamFailure.cancelled, got StreamFailure {reprStr other}"
      pure false
  | .ok response => do
      reportFailure s!"{label}: outcome is the typed StreamFailure.cancelled"
        s!"expected StreamFailure.cancelled, got ok with status {response.status.code}"
      pure false

/-! ## Scenario 1 — a parked consumer's await releases the connection lane -/

def parkedPath : String := "/parked"
def releasedPath : String := "/released"
def parkedStatus : Nat := 200
def releasedStatus : Nat := 201
def parkedBodyBytes : ByteArray := "parked-consumer-response".toUTF8
def releasedBodyBytes : ByteArray := "sibling-lane-release-response".toUTF8

/-- Row `outbound-seam-gated-consumer`: the check-owned shared gate parks the route's scripted
`/parked` handler before it returns A's response, while non-owner thread T_A calls A's
`StreamHandle.await` directly and records its outcome in the check-owned `AwaitCell`. The owner
awaits C's handle and, before releasing the gate, asserts C's scripted response on C's own handle,
that the server gate is still closed, and that T_A's await outcome is still unresolved — an
outstanding parked client-side await does not occupy the connection lane while the server
completes the sibling. The owner then releases the gate, awaits A's own handle to drive the
carrier loop and asserts A's scripted response, joins T_A and asserts T_A's recorded outcome is
that same scripted response; the handler register records both request paths as started and
completed with distinct peer stream identifiers 1 and 3 in some assignment, and `Session.close`
returns none. -/
def runGatedConsumerScenario : IO Bool := do
  let label := "Outbound seam gated consumer"
  let parkedSource := finiteSource parkedBodyBytes
  let releasedSource := finiteSource releasedBodyBytes
  let parkedExpected ← drainSource parkedSource
  let releasedExpected ← drainSource releasedSource
  let parkedHeaders ← makeHeaders #[("x-outbound-seam", "parked")]
  let releasedHeaders ← makeHeaders #[("x-outbound-seam", "released")]
  let register ← Std.Mutex.new ({} : HandlerRegisterState)
  let gate ← Gate.new
  let handler : HttpServerLeanin.H2StreamingHandler Unit :=
    fun _ request => do
      eio (recordHandlerStart register request.head.path request.streamId)
      if request.head.path == parkedPath then do
        Gate.wait gate
        eio (recordHandlerComplete register parkedPath)
        pure { status := { code := parkedStatus }, headers := parkedHeaders,
               body := some parkedSource }
      else if request.head.path == releasedPath then do
        eio (recordHandlerComplete register releasedPath)
        pure { status := { code := releasedStatus }, headers := releasedHeaders,
               body := some releasedSource }
      else
        throw (IO.userError s!"unexpected request path {request.head.path}")
  let outcome ← withServedH2 handler fun port loop clientExecutor => do
    let controls ← freshControls clientExecutor
    let config : TransportLeanin.Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config clientExecutor loop (pure controls)
        (loopbackAddress port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        match ← TransportLeanin.H2.Outbound.Session.openStream session
            (streamRequest port parkedPath) with
        | .error failure => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            reportFailure label
              s!"Outbound.Session.openStream for stream A returned a typed failure: {reprStr failure}"
            pure false
        | .ok parkedHandle => do
            IO.println s!"PASS {label}: Outbound.Session.openStream returns a handle for stream A"
            match ← TransportLeanin.H2.Outbound.Session.openStream session
                (streamRequest port releasedPath) with
            | .error failure => do
                let _ ← TransportLeanin.H2.Outbound.Session.close session
                reportFailure label
                  s!"Outbound.Session.openStream for stream C returned a typed failure: {reprStr failure}"
                pure false
            | .ok releasedHandle => do
                IO.println s!"PASS {label}: Outbound.Session.openStream returns a handle for stream C"
                IO.println s!"PASS {label}: both handles are open before either await"
                let awaitCell ← AwaitCell.new
                let awaitStarted ← (IO.Promise.new : IO (IO.Promise Unit))
                let parkedAwait : IO Unit := do
                  IO.Promise.resolve () awaitStarted
                  let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await parkedHandle
                  AwaitCell.record awaitCell outcome
                let thread ← IO.asTask parkedAwait _root_.Task.Priority.dedicated
                let _ ← IO.wait (IO.Promise.result? awaitStarted)
                let releasedOutcome ←
                  TransportLeanin.H2.Outbound.StreamHandle.await releasedHandle
                let releasedOk ← checkResponseOutcome
                  s!"{label}: sibling C handle while the server gate holds /parked"
                  releasedStatus releasedHeaders releasedExpected releasedOutcome
                let releasedBeforeGate ← Gate.isReleased gate
                let parkedSnapshot ← AwaitCell.snapshot awaitCell
                let orderingOk ← checkThat
                  s!"{label}: sibling C completed while the server gate was still closed and T_A's await on A was still outstanding"
                  s!"the gate was released ({reprStr releasedBeforeGate}) or T_A's await had already returned ({reprStr parkedSnapshot.isSome}) before C's response was asserted"
                  (!releasedBeforeGate && parkedSnapshot.isNone)
                Gate.release gate
                let parkedOutcome ←
                  TransportLeanin.H2.Outbound.StreamHandle.await parkedHandle
                let parkedOk ← checkResponseOutcome
                  s!"{label}: parked A handle after gate release"
                  parkedStatus parkedHeaders parkedExpected parkedOutcome
                let parkedJoin ← IO.wait thread
                let parkedJoinOk ←
                  match parkedJoin with
                  | .error error => do
                      reportFailure s!"{label}: parked T_A wait after gate release"
                        s!"the gated consumer thread threw: {error}"
                      pure false
                  | .ok () => pure true
                let tOutcome? ← AwaitCell.snapshot awaitCell
                let tOk ←
                  match tOutcome? with
                  | none => do
                      reportFailure s!"{label}: T_A recorded outcome after gate release"
                        "T_A's await outcome cell was still unresolved after the thread joined"
                      pure false
                  | some outcome =>
                      checkResponseOutcome
                        s!"{label}: T_A's recorded A handle outcome after gate release"
                        parkedStatus parkedHeaders parkedExpected outcome
                let state ← snapshotHandlerRegister register
                let parkedEntryOk ← checkHandlerEntry label parkedPath none true state
                let releasedEntryOk ← checkHandlerEntry label releasedPath none true state
                let idsOk ←
                  match findHandlerEntry? state parkedPath,
                      findHandlerEntry? state releasedPath with
                  | some parkedEntry, some releasedEntry =>
                      checkThat
                        s!"{label}: handler records bind the two request paths to distinct peer stream identifiers 1 and 3"
                        s!"expected (1, 3) or (3, 1), got {reprStr parkedEntry.streamId} and {reprStr releasedEntry.streamId}"
                        ((parkedEntry.streamId == (1 : UInt32) &&
                          releasedEntry.streamId == (3 : UInt32)) ||
                         (parkedEntry.streamId == (3 : UInt32) &&
                          releasedEntry.streamId == (1 : UInt32)))
                  | _, _ => do
                      reportFailure
                        s!"{label}: handler records bind the two request paths to distinct peer stream identifiers 1 and 3"
                        "one of the handler entries was absent"
                      pure false
                let note ← TransportLeanin.H2.Outbound.Session.close session
                let closeOk ← checkThat s!"{label}: Session.close returns none"
                  (match note with
                   | none => "the condition was false"
                   | some error => s!"expected none, got some {reprStr error}")
                  note.isNone
                pure (releasedOk && orderingOk && parkedOk && parkedJoinOk && tOk &&
                  parkedEntryOk && releasedEntryOk && idsOk && closeOk)
  match outcome with
  | .error error => do
      reportFailure label s!"the route or client failed: {error}"
      pure false
  | .ok ok => pure ok

/-! ## Scenario 2 — an entered non-owner await receives the owner's typed cancellation -/

def heldPath : String := "/held"
def heldStatus : Nat := 200
def heldBodyBytes : ByteArray := "held-handler-response".toUTF8

/-- Row `outbound-seam-cancel-witness`: the second check-owned one-shot gate parks the route's
scripted `/held` handler before any response, so stream P cannot complete while the gate is closed.
Non-owner thread T_P resolves an entry-intent promise immediately before calling P's
`StreamHandle.await` directly and records its outcome in its own check-owned `AwaitCell`. The
owner waits the entry-intent promise, calls `P.cancel` and asserts it returns `.ok ()`, awaits P's
own handle to drive the carrier loop — processing the cancel and retiring the stream — and asserts
P's own outcome is exactly the typed `StreamFailure.cancelled`; T_P's recorded outcome is the same
typed cancellation. This pins an entered non-owner await receiving the owner's typed cancellation
as its terminal outcome, with the gate guaranteeing the cancellation took effect rather than being
ignored; it does not claim the await was in flight at the cancel instant. The owner releases the
gate so the parked handler returns and the count-bounded route can drain, then closes the
session. -/
def runCancelWitnessScenario : IO Bool := do
  let label := "Outbound seam cancel witness"
  let heldSource := finiteSource heldBodyBytes
  let heldHeaders ← makeHeaders #[("x-outbound-seam", "held")]
  let register ← Std.Mutex.new ({} : HandlerRegisterState)
  let gate ← Gate.new
  let handler : HttpServerLeanin.H2StreamingHandler Unit :=
    fun _ request => do
      eio (recordHandlerStart register request.head.path request.streamId)
      if request.head.path == heldPath then do
        Gate.wait gate
        eio (recordHandlerComplete register heldPath)
        pure { status := { code := heldStatus }, headers := heldHeaders,
               body := some heldSource }
      else
        throw (IO.userError s!"unexpected request path {request.head.path}")
  let outcome ← withServedH2 handler fun port loop clientExecutor => do
    let controls ← freshControls clientExecutor
    let config : TransportLeanin.Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config clientExecutor loop (pure controls)
        (loopbackAddress port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        match ← TransportLeanin.H2.Outbound.Session.openStream session
            (streamRequest port heldPath) with
        | .error failure => do
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            reportFailure label
              s!"Outbound.Session.openStream for stream P returned a typed failure: {reprStr failure}"
            pure false
        | .ok heldHandle => do
            IO.println s!"PASS {label}: Outbound.Session.openStream returns a handle for stream P"
            let awaitCell ← AwaitCell.new
            let awaitStarted ← (IO.Promise.new : IO (IO.Promise Unit))
            let heldAwait : IO Unit := do
              IO.Promise.resolve () awaitStarted
              let outcome ← TransportLeanin.H2.Outbound.StreamHandle.await heldHandle
              AwaitCell.record awaitCell outcome
            let thread ← IO.asTask heldAwait _root_.Task.Priority.dedicated
            let _ ← IO.wait (IO.Promise.result? awaitStarted)
            let cancelOutcome ← TransportLeanin.H2.Outbound.StreamHandle.cancel heldHandle
            let cancelOk ←
              match cancelOutcome with
              | .ok () => do
                  reportPass s!"{label}: StreamHandle.cancel returns .ok ()"
                  pure true
              | .error failure => do
                  reportFailure s!"{label}: StreamHandle.cancel returns .ok ()"
                    s!"expected .ok (), got typed failure {reprStr failure}"
                  pure false
            let ownerOutcome ← TransportLeanin.H2.Outbound.StreamHandle.await heldHandle
            let ownerOk ← checkCancelledOutcome s!"{label}: P handle await on owner thread"
              ownerOutcome
            let heldJoin ← IO.wait thread
            let joinOk ←
              match heldJoin with
              | .error error => do
                  reportFailure s!"{label}: T_P recorded outcome"
                    s!"the parked consumer thread threw: {error}"
                  pure false
              | .ok () => pure true
            let tOutcome? ← AwaitCell.snapshot awaitCell
            let tOk ←
              match tOutcome? with
              | none => do
                  reportFailure s!"{label}: T_P recorded outcome"
                    "T_P's await outcome cell was still unresolved after the thread joined"
                  pure false
              | some outcome =>
                  checkCancelledOutcome
                    s!"{label}: T_P's recorded P handle outcome" outcome
            Gate.release gate
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure (cancelOk && ownerOk && joinOk && tOk)
  match outcome with
  | .error error => do
      reportFailure label s!"the route or client failed: {error}"
      pure false
  | .ok ok => pure ok

def run : IO Bool := do
  let gated ← runGatedConsumerScenario
  let cancelWitness ← runCancelWitnessScenario
  pure (gated && cancelWitness)

end H2OutboundSeamContract

open H2OutboundSeamContract

def main : IO UInt32 := do
  let passed ← run
  if passed then do
    IO.println "H2 outbound seam contract: all assertions passed"
    pure 0
  else do
    IO.println "H2 outbound seam contract: at least one assertion failed"
    pure 1

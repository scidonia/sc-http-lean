/-
  C3: mailbox dispatch selected by the caller runs the handler as a runtime computation off the
  connection's lane, withholds a connection while the mailbox is full, keeps one connection alive
  across requests, and contains a failing handler computation to its connection.

  Actor: a package consumer that serves requests over loopback connections through
  `HttpServerLeanin.serveDispatched` with `DispatchSelection.mailbox` — a `RequestMailbox` whose
  `MailboxHandler` is check-owned (gates, start flags, a failure target) with a required
  `onHandlerFailure` counter — and parses every response from the wire.

  Boundary: the mailbox-dispatched serving path: body buffered and offered on the connection's
  lane, the job run off that lane, the outcome resumed through `awaitLeaf`, and the
  failure-containment policy, observed at the handler and through the client-parsed responses.
  LeanIn internals are not observed; every observation is of a real TCP exchange on `127.0.0.1`,
  with no internal adapter call, external network, peer process, or fixture file. Check-owned
  gates and start flags live under one `Std.Mutex` whose condition variable signals every state
  change; the gated handler records its start and the gate state atomically before parking on a
  check-owned release channel, and every check wait is a predicate wait.

  Given: each scenario builds its own executor, mailbox pool, carrier group, and handler state.
  The first scenario runs `p = 1` with two mailboxes of capacity 2 and one gated handler; the
  second runs `p = 1` with one mailbox of capacity 1 and three connections; the third runs
  `p = 1` with one mailbox and a keep-alive connection whose handler records `request.lane?` per
  request; the fourth runs `p = 1` with one mailbox,
  a handler that raises for the failure target, and an `onHandlerFailure` callback recording the
  failure. The client sends each request only after the previous response has been parsed to its
  framed end and closes every connection it opens before the route returns.

  When: one gated connection holds while a second connection completes on two mailboxes; one
  gated connection holds while a second request queues and a third is withheld on a capacity-1
  mailbox; one connection carries two sequential bodyless `GET` requests; and a failing handler
  closes its connection before a subsequent connection completes on the success target.

  Then:
    1. On `p = 1` with two mailboxes, the second connection's handler starts and completes with
       `gateOpenAtStart == false` while the first handler's gate holds, the first handler has not
       completed before the gate opens, and the first response completes after the release.
    2. On `p = 1` with one mailbox of capacity 1, neither the second nor the third connection's
       handler starts before the release; after the release all three responses complete in drain
       order with `gateOpenAtStart == true` for the queued and withheld handlers.
    3. Two sequential requests on one connection through the mailbox route both carry the
       scripted status and body, neither response carries `Connection: close`, reuse is observed
       by driving the second request on the same socket, and both per-request recordings are
       `some` and pairwise equal for that connection.
    4. The failing handler's connection ends with no response byte, `onHandlerFailure` runs
       exactly once, a subsequent connection completes with its scripted response, and the route
       result stays `.ok`.

  Why: C3 pins that mailbox dispatch runs handlers off the connection's lane, withholds a
  connection when the mailbox is full, preserves keep-alive, and contains a handler computation's
  failure to its own connection.

  Run from `packages/http-server-leanin/check/contracts`:
    lake build http-server-leanin-c3-mailbox-dispatch-contract &&
      timeout --kill-after=1s 40s lake exe http-server-leanin-c3-mailbox-dispatch-contract
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.Dispatch
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex

open Http
open Http.Server
open HttpServerLeanin
open HttpServerLeanin.Dispatch

namespace C3MailboxDispatchContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def reportPass (label : String) : IO Unit :=
  IO.println s!"PASS {label}"

/-- A readable rendering of body bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-! ## In-memory bodies and the EAsync lift -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the response. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- A finite body source that knows its exact byte count. -/
def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

/-- Run one plain `IO` action inside a `MailboxHandler` computation. -/
def liftCheck {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  monadLift action

/-! ## Scripted targets and responses -/

def laneFirstTarget : String := "/c3/lane/first"
def laneSecondTarget : String := "/c3/lane/second"
def capacityFirstTarget : String := "/c3/capacity/first"
def capacitySecondTarget : String := "/c3/capacity/second"
def capacityThirdTarget : String := "/c3/capacity/third"
def reuseFirstTarget : String := "/c3/reuse/first"
def reuseSecondTarget : String := "/c3/reuse/second"
def failureTarget : String := "/c3/failure/failing"
def successTarget : String := "/c3/failure/success"

def failureMessage : String := "C3: the handler failed for the failure target"

def scriptedStatus (target : String) : Nat :=
  if target.endsWith "/first" then 201
  else if target.endsWith "/second" then 202
  else if target.endsWith "/third" then 203
  else if target.endsWith "/success" then 209
  else 200

def responseBody (target : String) : ByteArray :=
  ("C3-response-body:" ++ target).toUTF8

def scriptedResponse (target : String) : Http.Server.Response :=
  let body := responseBody target
  { status := { code := scriptedStatus target }, headers := #[], body := some (finiteSource body) }

/-! ## Check-owned gate, start flags and failure counter

  The gate flag, every handler's own start/completion tallies, the invocation order, and the
  failure counter live under one mutex with one condition variable signalling every state change.
  A handler records its start and the gate state atomically before it parks on the release
  channel; the check's waits are predicate waits on that same lock. -/

structure TargetTally where
  target : String
  started : Nat := 0
  completed : Nat := 0
  gateOpenAtStart : Option Bool := none
  deriving Repr

structure GateState where
  gateOpen : Bool := false
  tallies : List TargetTally := []
  starts : List String := []
  completions : List String := []
  failureCount : Nat := 0
  failureMessages : List String := []
  deriving Repr

structure Gate where
  state : Std.Mutex GateState
  cv : Std.Condvar
  releaseChannel : Option (LeanIn.Task.Sync.Channel Unit)

def Gate.new (targets : List String) (gated : Bool) : IO Gate := do
  let tallies := targets.map fun target => ({ target := target } : TargetTally)
  let state ← Std.Mutex.new ({ tallies := tallies } : GateState)
  let cv ← Std.Condvar.new
  let releaseChannel ←
    if gated then do
      let channel ← LeanIn.Task.Sync.Channel.new Unit 1
      pure (some channel)
    else pure none
  pure { state := state, cv := cv, releaseChannel := releaseChannel }

private def modifyTally (target : String) (f : TargetTally → TargetTally) :
    List TargetTally → List TargetTally
  | [] => []
  | tally :: rest =>
      if tally.target == target then f tally :: rest
      else tally :: modifyTally target f rest

def tallyOf? (tallies : List TargetTally) (target : String) : Option TargetTally :=
  tallies.find? fun tally => tally.target == target

def Gate.recordStart (gate : Gate) (target : String) : IO Unit := do
  gate.state.atomically do
    let before ← get
    set { before with
      tallies := modifyTally target
        (fun tally => { tally with
          started := tally.started + 1, gateOpenAtStart := some before.gateOpen })
        before.tallies
      starts := before.starts ++ [target] }
    gate.cv.notifyAll

def Gate.recordCompleted (gate : Gate) (target : String) : IO Unit := do
  gate.state.atomically do
    let before ← get
    set { before with
      tallies := modifyTally target
        (fun tally => { tally with completed := tally.completed + 1 }) before.tallies
      completions := before.completions ++ [target] }
    gate.cv.notifyAll

def Gate.recordFailure (gate : Gate) (error : IO.Error) : IO Unit := do
  gate.state.atomically do
    let before ← get
    set { before with
      failureCount := before.failureCount + 1
      failureMessages := before.failureMessages ++ [toString error] }
    gate.cv.notifyAll

/-- Open the gate under the mutex and release the gated handler's parked receive. The gate flag is
set before the channel receives its value, so a handler resumed by the release always observes the
open gate. -/
def Gate.open (gate : Gate) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  gate.state.atomically do
    let before ← get
    set { before with gateOpen := true }
    gate.cv.notifyAll
  match gate.releaseChannel with
  | none => pure ()
  | some channel =>
      match ← LeanIn.Task.Sync.Channel.trySend channel () push with
      | .sent => pure ()
      | .full => throw (IO.userError "the release gate channel was already full")
      | .closed => throw (IO.userError "the release gate channel was closed")

def Gate.waitUntil (gate : Gate) (predicate : GateState → Bool) : IO Unit :=
  gate.state.atomicallyOnce gate.cv
    (pred := do pure (predicate (← get)))
    (k := pure ())

def Gate.snapshot (gate : Gate) : IO GateState :=
  gate.state.atomically do pure (← get)

def Gate.waitStarted (gate : Gate) (target : String) : IO Unit :=
  gate.waitUntil fun state =>
    match tallyOf? state.tallies target with
    | some tally => tally.started >= 1
    | none => false

/-! ## Handlers -/

/-- The check-owned mailbox handler: records its start and the gate state atomically, parks on the
release channel when its target is the gated one, then records its completion and answers the
scripted response. -/
def mailboxHandler (gate : Gate) (gatedTarget? : Option String) : MailboxHandler Unit :=
  fun _ request => do
    let target := request.head.target
    liftCheck (gate.recordStart target)
    match gatedTarget? with
    | some gatedTarget =>
        if target == gatedTarget then
          match gate.releaseChannel with
          | none =>
              throw (.userError "the gated handler has no release channel")
          | some channel =>
              let received ←
                LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv channel)
              match received with
              | .value _ => pure ()
              | .closed =>
                  throw (.userError "the release channel closed before the gate opened")
              | .empty =>
                  throw (.userError "the release channel reported empty on a blocking receive")
    | none => pure ()
    liftCheck (gate.recordCompleted target)
    pure (scriptedResponse target)

/-- The failure-containment handler: records its start, raises for the failure target, and
answers the scripted response for any other target. -/
def failingMailboxHandler (gate : Gate) : MailboxHandler Unit :=
  fun _ request => do
    let target := request.head.target
    liftCheck (gate.recordStart target)
    if target == failureTarget then
      throw (.userError failureMessage)
    liftCheck (gate.recordCompleted target)
    pure (scriptedResponse target)

/-! ## Wire responses and the loopback client -/

structure ParsedResponse where
  statusCode : Nat
  headers : Array Header
  body : ByteArray

/-- Send one request and read exactly one framed response from an open connection, stopping at
its decoder-reported end so the next request is never written over a half-parsed response. -/
partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ParsedResponse) := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      pure (.ok (← LeanIn.Net.Tcp.recv client 65536))
    catch error => pure (.error error)
  match incoming with
  | .error error =>
      pure (.error s!"the receive failed before a complete response: {error}")
  | .ok none =>
      pure (.error "the peer closed before a complete response arrived")
  | .ok (some bytes) =>
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        pure (.error s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        pure (.error "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body
    | .data chunk next =>
        let body := body ++ chunk
        match next.phase with
        | .complete =>
            match next.head? with
            | none => pure (.error "the served response did not deliver a parsed head")
            | some head =>
                pure (.ok
                  { statusCode := head.status.code
                    headers := head.headers
                    body := body })
        | _ =>
            readResponseLoop client next body

def sendRequest (client : LeanIn.Net.Tcp.Client) (requestBytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.send client requestBytes

def sendThenRead (client : LeanIn.Net.Tcp.Client) (method : Http.Method)
    (requestBytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ParsedResponse) := do
  sendRequest client requestBytes
  readResponseLoop client (Http.Wire.DecoderState.initialFor method) ByteArray.empty

/-- Read a connection to its end, returning every byte the peer wrote. -/
partial def readUntilEnd (client : LeanIn.Net.Tcp.Client) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ByteArray) := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      pure (.ok (← LeanIn.Net.Tcp.recv client 65536))
    catch error => pure (.error error)
  match incoming with
  | .error error =>
      pure (.error s!"the receive failed before end of stream: {error}")
  | .ok none => pure (.ok acc)
  | .ok (some bytes) => readUntilEnd client (acc ++ bytes)

def getRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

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

/-- Connect to the announced loopback port. -/
def connectPort (port : Nat) : LeanIn.Task.EAsync IO.Error LeanIn.Net.Tcp.Client := do
  liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))

/-- Close a client and turn a close failure into the check's error channel. -/
def closeClient (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.close client

/-- Close a client whose peer already ended the connection, tolerating a close error. -/
def closeClientQuietly (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error Unit := do
  let closed : Except IO.Error Unit ← try
      closeClient client
      pure (.ok ())
    catch _ => pure (.ok ())
  match closed with
  | .ok () => pure ()
  | .error error => throw error

/-! ## Route startup and driver -/

/-- The route's published address, or the outcome of the task that was starting it. -/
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

def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.earlyCompletionMessage : String :=
  "the route terminated before publishing its bound address"

def Announce.earlyCompletionError : IO.Error := .userError Announce.earlyCompletionMessage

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

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

/-- Run one client computation on the check's own carrier loop and executor. -/
structure CarrierRunner where
  run : ∀ {α : Type}, LeanIn.Task.EAsync IO.Error α → IO (Except IO.Error α)
  push : LeanIn.Task.Item → BaseIO Unit

def CarrierRunner.runOrThrow {α : Type} (runner : CarrierRunner)
    (action : LeanIn.Task.EAsync IO.Error α) : IO α := do
  match ← runner.run action with
  | .ok value => pure value
  | .error error => throw error

/-- What one mailbox-dispatched route run returned: the check driver's outcome and the route's
own serving result. -/
structure RouteRunResult (α : Type) where
  client : Except IO.Error α
  served : Except IO.Error Unit

def readServed (servedRef : IO.Ref (Option (Except IO.Error Unit))) :
    IO (Except IO.Error Unit) := do
  match ← servedRef.get with
  | some outcome => pure outcome
  | none => pure (.error (.userError "the dispatch route returned no serving result"))

/-- Serve `handler` through `serveDispatched` with `.mailbox` on a fresh executor and mailbox
pool, and drive `drive` against its published address on the check's own carrier loop and
executor. The route and the driver both finish before this returns, and both outcomes are
reported. -/
def withMailboxRoute {α : Type} (p connections mailboxes capacity : Nat)
    (handler : MailboxHandler Unit)
    (onHandlerFailure : IO.Error → IO Unit)
    (drive : Nat → CarrierRunner → IO α) : IO (RouteRunResult α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  let mailbox ←
    RequestMailbox.new Unit executor handler onHandlerFailure mailboxes capacity
  let announce ← Announce.new
  let servedRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveDispatched executor () p (LeanIn.Runtime.loopback 0)
          (DispatchSelection.mailbox mailbox) (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      servedRef.set (some outcome)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error =>
      pure { client := .error error, served := .error error }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun clientLoop => do
        let runner : CarrierRunner :=
          { run := fun action => LeanIn.Runtime.runOn clientLoop clientExecutor action
            push := LeanIn.Runtime.sharedPush executor }
        let result : Except IO.Error α ← try
            let value ← drive port runner
            pure (.ok value)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error error => do
          executor.stop
          let _ ← IO.wait server
          let finished ← IO.hasFinished server
          if finished then do
            let served ← readServed servedRef
            LeanIn.Runtime.Io.stop
            pure { client := .error error, served := served }
          else
            pure { client := .error error,
                   served := .error
                     (.userError "the dispatch route task had not finished after the client error") }
      | .ok value => do
          let served ← match ← IO.wait server with
            | .ok () => readServed servedRef
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          pure { client := .ok value, served := served }

/-! ## Observed responses and recordings -/

structure Observed where
  statusCode : Nat
  body : ByteArray
  carriesClose : Bool
  deriving BEq

def hasCloseField (headers : Array Header) : Bool :=
  headers.any fun header => header.nameEq "connection" && header.value == "close"

def observe (parsed : ParsedResponse) : Observed :=
  { statusCode := parsed.statusCode
    body := parsed.body
    carriesClose := hasCloseField parsed.headers }

def matchesScripted (target : String) (parsed : ParsedResponse) : Bool :=
  parsed.statusCode == scriptedStatus target && parsed.body == responseBody target

def describeObserved (observed : Observed) : String :=
  s!"status {observed.statusCode}, body {describeBytes observed.body}, \
    carriesClose {observed.carriesClose}"

def describeParsed (target : String) (result : Except String ParsedResponse) : String :=
  match result with
  | .error detail => s!"{target}: {detail}"
  | .ok parsed => s!"{target}: {describeObserved (observe parsed)}"

def describeState (state : GateState) : String :=
  s!"gateOpen={state.gateOpen}, starts={reprStr state.starts}, \
    completions={reprStr state.completions}, \
    failureCount={state.failureCount}, \
    failures={reprStr state.failureMessages}, tallies={reprStr state.tallies}"

def describeServed : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => s!"error {error}"

/-! ## Assertion 1 — gated handler does not occupy the connection's lane -/

def label1 : String :=
  "C3.1 mailbox dispatch off the connection lane: on p = 1 with two mailboxes, a second connection's handler starts and completes with gateOpenAtStart false while the first gated handler holds, and the first completes after the release"

structure Assertion1Observation where
  beforeRelease : GateState
  aResponse : Except String ParsedResponse
  bResponse : Except String ParsedResponse

def driveAssertion1 (gate : Gate) (port : Nat) (runner : CarrierRunner) :
    IO Assertion1Observation := do
  let clientA ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientA (getRequest laneFirstTarget))
  gate.waitStarted laneFirstTarget
  let clientB ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientB (getRequest laneSecondTarget))
  let bResponse ←
    runner.runOrThrow
      (readResponseLoop clientB (Http.Wire.DecoderState.initialFor .get) ByteArray.empty)
  let beforeRelease ← gate.snapshot
  gate.open runner.push
  let aResponse ←
    runner.runOrThrow
      (readResponseLoop clientA (Http.Wire.DecoderState.initialFor .get) ByteArray.empty)
  let _ ← runner.runOrThrow (closeClient clientA)
  let _ ← runner.runOrThrow (closeClient clientB)
  pure { beforeRelease := beforeRelease,
         aResponse := aResponse,
         bResponse := bResponse }

def checkAssertion1 : IO Bool := do
  let gate ← Gate.new [laneFirstTarget, laneSecondTarget] true
  let handler := mailboxHandler gate (some laneFirstTarget)
  let onFailure (error : IO.Error) : IO Unit := gate.recordFailure error
  let result ← withMailboxRoute 1 2 2 2 handler onFailure (driveAssertion1 gate)
  let finalState ← gate.snapshot
  match result.client with
  | .error error => do
      reportFailure label1 s!"the client failed: {error}"
      pure false
  | .ok observation =>
      let before := observation.beforeRelease
      let tallyA? := tallyOf? before.tallies laneFirstTarget
      let tallyB? := tallyOf? before.tallies laneSecondTarget
      let beforeOk :=
        !before.gateOpen
          && match tallyA?, tallyB? with
            | some tallyA, some tallyB =>
                tallyA.started == 1 && tallyA.completed == 0
                  && tallyA.gateOpenAtStart == some false
                  && tallyB.started == 1 && tallyB.completed == 1
                  && tallyB.gateOpenAtStart == some false
            | _, _ => false
      let finalOk :=
        match tallyOf? finalState.tallies laneFirstTarget,
              tallyOf? finalState.tallies laneSecondTarget with
          | some tallyA, some tallyB =>
              finalState.gateOpen
                && tallyA.started == 1 && tallyA.completed == 1
                && tallyA.gateOpenAtStart == some false
                && tallyB.started == 1 && tallyB.completed == 1
                && tallyB.gateOpenAtStart == some false
          | _, _ => false
      let aOk := match observation.aResponse with
        | .ok parsed => matchesScripted laneFirstTarget parsed
        | .error _ => false
      let bOk := match observation.bResponse with
        | .ok parsed => matchesScripted laneSecondTarget parsed
        | .error _ => false
      let servedOk := match result.served with
        | .ok () => true
        | .error _ => false
      let ok := beforeOk && finalOk && aOk && bOk && servedOk
      if ok then do
        reportPass label1
        pure true
      else do
        reportFailure label1
          s!"before release [{describeState before}]; final [{describeState finalState}]; \
            responses [{describeParsed laneFirstTarget observation.aResponse}; \
            {describeParsed laneSecondTarget observation.bResponse}]; served {describeServed result.served}"
        pure false

/-! ## Assertion 2 — capacity-1 withhold at route level -/

def label2 : String :=
  "C3.2 mailbox dispatch capacity-1 withhold: on p = 1 with one mailbox of capacity 1, neither the second nor the third connection's handler starts before the release, all three responses complete after it in drain order, and the queued and withheld handlers observe an open gate at start"

structure Assertion2Observation where
  beforeRelease : GateState
  aResponse : Except String ParsedResponse
  bResponse : Except String ParsedResponse
  cResponse : Except String ParsedResponse

def driveAssertion2 (gate : Gate) (port : Nat) (runner : CarrierRunner) :
    IO Assertion2Observation := do
  let clientA ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientA (getRequest capacityFirstTarget))
  gate.waitStarted capacityFirstTarget
  let clientB ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientB (getRequest capacitySecondTarget))
  let clientC ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientC (getRequest capacityThirdTarget))
  let beforeRelease ← gate.snapshot
  gate.open runner.push
  let aResponse ←
    runner.runOrThrow
      (readResponseLoop clientA (Http.Wire.DecoderState.initialFor .get) ByteArray.empty)
  let bResponse ←
    runner.runOrThrow
      (readResponseLoop clientB (Http.Wire.DecoderState.initialFor .get) ByteArray.empty)
  let cResponse ←
    runner.runOrThrow
      (readResponseLoop clientC (Http.Wire.DecoderState.initialFor .get) ByteArray.empty)
  let _ ← runner.runOrThrow (closeClient clientA)
  let _ ← runner.runOrThrow (closeClient clientB)
  let _ ← runner.runOrThrow (closeClient clientC)
  pure { beforeRelease := beforeRelease,
         aResponse := aResponse,
         bResponse := bResponse,
         cResponse := cResponse }

def checkAssertion2 : IO Bool := do
  let targets := [capacityFirstTarget, capacitySecondTarget, capacityThirdTarget]
  let gate ← Gate.new targets true
  let handler := mailboxHandler gate (some capacityFirstTarget)
  let onFailure (error : IO.Error) : IO Unit := gate.recordFailure error
  let result ← withMailboxRoute 1 3 1 1 handler onFailure (driveAssertion2 gate)
  let finalState ← gate.snapshot
  match result.client with
  | .error error => do
      reportFailure label2 s!"the client failed: {error}"
      pure false
  | .ok observation =>
      let before := observation.beforeRelease
      let beforeOk :=
        !before.gateOpen
          && match tallyOf? before.tallies capacityFirstTarget,
                   tallyOf? before.tallies capacitySecondTarget,
                   tallyOf? before.tallies capacityThirdTarget with
            | some tallyA, some tallyB, some tallyC =>
                tallyA.started == 1 && tallyA.completed == 0
                  && tallyA.gateOpenAtStart == some false
                  && tallyB.started == 0 && tallyC.started == 0
            | _, _, _ => false
      let finalOk :=
        match tallyOf? finalState.tallies capacityFirstTarget,
              tallyOf? finalState.tallies capacitySecondTarget,
              tallyOf? finalState.tallies capacityThirdTarget with
          | some tallyA, some tallyB, some tallyC =>
              finalState.gateOpen
                && tallyA.started == 1 && tallyA.completed == 1
                && tallyA.gateOpenAtStart == some false
                && tallyB.started == 1 && tallyB.completed == 1
                && tallyB.gateOpenAtStart == some true
                && tallyC.started == 1 && tallyC.completed == 1
                && tallyC.gateOpenAtStart == some true
          | _, _, _ => false
      let orderOk :=
        finalState.starts == targets && finalState.completions == targets
      let aOk := match observation.aResponse with
        | .ok parsed => matchesScripted capacityFirstTarget parsed
        | .error _ => false
      let bOk := match observation.bResponse with
        | .ok parsed => matchesScripted capacitySecondTarget parsed
        | .error _ => false
      let cOk := match observation.cResponse with
        | .ok parsed => matchesScripted capacityThirdTarget parsed
        | .error _ => false
      let servedOk := match result.served with
        | .ok () => true
        | .error _ => false
      let ok := beforeOk && finalOk && orderOk && aOk && bOk && cOk && servedOk
      if ok then do
        reportPass label2
        pure true
      else do
        reportFailure label2
          s!"before release [{describeState before}]; final [{describeState finalState}]; \
            responses [{describeParsed capacityFirstTarget observation.aResponse}; \
            {describeParsed capacitySecondTarget observation.bResponse}; \
            {describeParsed capacityThirdTarget observation.cResponse}]; \
            served {describeServed result.served}"
        pure false

/-! ## Assertion 3 — keep-alive through the mailbox route -/

/-- One handler recording: the request target and the `lane?` the mailbox-dispatched route
delivered. -/
structure Recording where
  target : String
  lane? : Option Nat

def recordingLane? (recordings : List Recording) (target : String) : Option (Option Nat) :=
  recordings.findSome? fun record =>
    if record.target == target then some record.lane? else none

def describeLane? : Option Nat → String
  | none => "none"
  | some id => s!"some {id}"

def describeRecordings (recordings : List Recording) : String :=
  if recordings.isEmpty then "no handler recordings"
  else String.intercalate "; " (recordings.map fun record =>
    s!"{record.target} -> {describeLane? record.lane?}")

/-- The keep-alive row's handler: records the target and `lane?` of every delivered request and
answers the scripted response for the target. -/
def recordingMailboxHandler (recordings : IO.Ref (List Recording)) : MailboxHandler Unit :=
  fun _ request => do
    let record : Recording := { target := request.head.target, lane? := request.lane? }
    liftCheck (recordings.modify fun entries => entries ++ [record])
    pure (scriptedResponse request.head.target)

def label3 : String :=
  "C3.3 mailbox dispatch keep-alive: two sequential requests on one connection are both answered with the scripted status and body, neither response carries Connection: close, and both requests record some and equal lane? identities"

def driveAssertion3 (port : Nat) (runner : CarrierRunner) :
    IO (List (Except String ParsedResponse)) := do
  let client ← runner.runOrThrow (connectPort port)
  let first ← runner.runOrThrow (sendThenRead client .get (getRequest reuseFirstTarget))
  let second ← runner.runOrThrow (sendThenRead client .get (getRequest reuseSecondTarget))
  let _ ← runner.runOrThrow (closeClient client)
  pure [first, second]

def checkAssertion3 : IO Bool := do
  let gate ← Gate.new [reuseFirstTarget, reuseSecondTarget] false
  let recordings ← IO.mkRef ([] : List Recording)
  let handler := recordingMailboxHandler recordings
  let onFailure (error : IO.Error) : IO Unit := gate.recordFailure error
  let result ← withMailboxRoute 1 1 1 1 handler onFailure (driveAssertion3)
  let recorded ← recordings.get
  match result.client with
  | .error error => do
      reportFailure label3 s!"the client failed: {error}"
      pure false
  | .ok responses =>
      match responses with
      | [first, second] =>
          let responseOk (target : String) (response : Except String ParsedResponse) : Bool :=
            match response with
            | .ok parsed => matchesScripted target parsed && !hasCloseField parsed.headers
            | .error _ => false
          let lane1? := recordingLane? recorded reuseFirstTarget
          let lane2? := recordingLane? recorded reuseSecondTarget
          let lanesOk :=
            match lane1?, lane2? with
            | some (some id1), some (some id2) => id1 == id2
            | _, _ => false
          let servedOk := match result.served with
            | .ok () => true
            | .error _ => false
          let ok := responseOk reuseFirstTarget first
            && responseOk reuseSecondTarget second && lanesOk && servedOk
          if ok then do
            reportPass label3
            pure true
          else do
            reportFailure label3
              s!"recordings [{describeRecordings recorded}]; \
                responses [{describeParsed reuseFirstTarget first}; \
                {describeParsed reuseSecondTarget second}]; served {describeServed result.served}"
            pure false
      | _ => do
          reportFailure label3 s!"expected two parsed responses, got {responses.length}"
          pure false

/-! ## Assertion 4 — failure containment -/

def label4 : String :=
  "C3.4 mailbox dispatch failure containment: a failing handler closes its connection with no response byte, onHandlerFailure runs exactly once, a subsequent connection completes with its scripted response, and the route result stays .ok"

structure Assertion4Observation where
  failingBytes : Except String ByteArray
  successResponse : Except String ParsedResponse

def driveAssertion4 (gate : Gate) (port : Nat) (runner : CarrierRunner) :
    IO Assertion4Observation := do
  let failingClient ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest failingClient (getRequest failureTarget))
  let failingBytes ← runner.runOrThrow (readUntilEnd failingClient ByteArray.empty)
  let _ ← runner.runOrThrow (closeClientQuietly failingClient)
  gate.waitUntil fun state => state.failureCount >= 1
  let successClient ← runner.runOrThrow (connectPort port)
  let successResponse ←
    runner.runOrThrow (sendThenRead successClient .get (getRequest successTarget))
  let _ ← runner.runOrThrow (closeClient successClient)
  pure { failingBytes := failingBytes, successResponse := successResponse }

def checkAssertion4 : IO Bool := do
  let gate ← Gate.new [failureTarget, successTarget] false
  let handler := failingMailboxHandler gate
  let onFailure (error : IO.Error) : IO Unit := gate.recordFailure error
  let result ← withMailboxRoute 1 2 1 1 handler onFailure (driveAssertion4 gate)
  let finalState ← gate.snapshot
  match result.client with
  | .error error => do
      reportFailure label4 s!"the client failed: {error}"
      pure false
  | .ok observation =>
      let failureBytesOk := match observation.failingBytes with
        | .ok bytes => bytes.isEmpty
        | .error _ => false
      let failureCountOk := finalState.failureCount == 1
      let servedOk := match result.served with
        | .ok () => true
        | .error _ => false
      let successOk := match observation.successResponse with
        | .ok parsed => matchesScripted successTarget parsed
        | .error _ => false
      let ok := failureBytesOk && failureCountOk && successOk && servedOk
      if ok then do
        reportPass label4
        pure true
      else do
        let failureDetail : String := match observation.failingBytes with
          | .ok bytes => s!"{bytes.size} bytes {describeBytes bytes}"
          | .error detail => detail
        reportFailure label4
          s!"failing connection [{failureDetail}]; state [{describeState finalState}]; \
            success [{describeParsed successTarget observation.successResponse}]; \
            served {describeServed result.served}"
        pure false

end C3MailboxDispatchContract

open C3MailboxDispatchContract

def main : IO UInt32 := do
  let assertion1 ← checkAssertion1
  let assertion2 ← checkAssertion2
  let assertion3 ← checkAssertion3
  let assertion4 ← checkAssertion4
  if assertion1 && assertion2 && assertion3 && assertion4 then do
    IO.println "C3 mailbox dispatch contract: all assertions passed"
    pure 0
  else do
    IO.println "C3 mailbox dispatch contract: at least one assertion failed"
    pure 1

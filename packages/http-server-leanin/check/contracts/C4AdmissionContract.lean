/-
  C4: the admission bound is observed at the accept boundary: a connection beyond the bound is
  refused, the bound is occupancy rather than a cumulative refusal count, and the unbounded default
  admits every connection.

  Actor: a package consumer that serves loopback connections through
  `HttpServerLeanin.serveDispatched` with `DispatchOptions.admission? = some 1` (mailbox
  selection, the check-owned gated-handler and gate idioms C3 established), parses every response
  from the wire, and reads refused connections to their end.

  Boundary: the accept-boundary admission gate of the dispatched route: a connection accepted while
  the bound is occupied is closed without reading a request byte or writing a response byte, the
  bound tracks connections currently being served rather than cumulative refusals, and an absent
  bound admits every accepted connection. Every observation is of a real TCP exchange on
  `127.0.0.1`, with no internal adapter call, external network, peer process, or fixture file.
  Check-owned gates and start tallies live under one `Std.Mutex` whose condition variable signals
  every state change; a gated handler records its start and the gate state atomically before
  parking on a check-owned release channel, and every check wait is a predicate wait.

  Given: the first run serves `p = 1` with one mailbox of capacity 1, `admission? = some 1`, and
  three accepts: connection A sends a request carrying `Connection: close` and parks in its gated
  handler; connection B connects while A holds the bound; after A's connection ends, connection C
  connects and completes. The second run serves `p = 1` with two mailboxes of capacity 2, the
  default `admission? = none`, and two concurrent connections whose handlers are both gated.

  When: one refused connection connects and, sending nothing, is read to its end while the
  admitted connection holds the bound; then the admitted connection's gate releases, its response
  parses, its socket reads to EOF, and a further connection completes. Under the default bound two
  concurrent gated connections are both admitted and complete after their gates release.
  Sending nothing keeps the server's receive buffer empty at the refusal close, so the peer
  observes a clean FIN (EOF) rather than a reset.

  Then:
    1. Under `admission? = some 1`, connection B's read-to-end is exactly empty (EOF, no response
       byte) and B's target's handler-start tally stays 0.
    2. The bound is occupancy, not cumulative refusals: after the admitted connection's session
       ends (the EOF on A's socket is the synchronization point), connection C is admitted and
       completes under the bound of 1, so A and C were both admitted in total with the refusal in
       between consuming nothing.
    3. With `admission? = none` (the default), two concurrent gated handlers both record started
       while both gates hold, neither connection is refused, and after both gates release both
       responses complete with their scripted status and body.

  Why: C4 pins that the dispatched route's admission bound is enforced at the accept boundary,
  that a refused connection consumes no slot, and that the default bound is unbounded.

  Run from `packages/http-server-leanin/check/contracts`:
    lake build http-server-leanin-c4-admission-contract &&
      timeout --kill-after=1s 40s lake exe http-server-leanin-c4-admission-contract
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

namespace C4AdmissionContract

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

def admissionFirstTarget : String := "/c4/admission/first"
def admissionRefusedTarget : String := "/c4/admission/refused"
def admissionThirdTarget : String := "/c4/admission/third"
def unboundedFirstTarget : String := "/c4/unbounded/first"
def unboundedSecondTarget : String := "/c4/unbounded/second"

def scriptedStatus (target : String) : Nat :=
  if target == admissionFirstTarget then 211
  else if target == admissionRefusedTarget then 212
  else if target == admissionThirdTarget then 213
  else if target == unboundedFirstTarget then 221
  else if target == unboundedSecondTarget then 222
  else 200

def responseBody (target : String) : ByteArray :=
  ("C4-response-body:" ++ target).toUTF8

def scriptedResponse (target : String) : Http.Server.Response :=
  let body := responseBody target
  { status := { code := scriptedStatus target }, headers := #[], body := some (finiteSource body) }

/-! ## Check-owned gate, start flags and release channel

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

/-- Build a gate over `targets`. `releaseSlots` is the number of gated handlers that will park on
the release channel; zero makes an ungated check with no channel. -/
def Gate.new (targets : List String) (releaseSlots : Nat) : IO Gate := do
  let tallies := targets.map fun target => ({ target := target } : TargetTally)
  let state ← Std.Mutex.new ({ tallies := tallies } : GateState)
  let cv ← Std.Condvar.new
  let releaseChannel ←
    if releaseSlots > 0 then do
      let channel ← LeanIn.Task.Sync.Channel.new Unit releaseSlots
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

/-- Open the gate under the mutex and release one parked handler. The gate flag is set before the
channel receives its value, so a handler resumed by the release always observes the open gate.
Call once per gated handler the gate is holding. -/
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

def Gate.waitAllStarted (gate : Gate) (targets : List String) : IO Unit :=
  gate.waitUntil fun state =>
    targets.all fun target =>
      match tallyOf? state.tallies target with
      | some tally => tally.started >= 1
      | none => false

/-! ## Handlers -/

/-- The check-owned mailbox handler: records its start and the gate state atomically, parks on the
release channel when its target is gated, then records its completion and answers the scripted
response. -/
def admissionHandler (gate : Gate) (gatedTargets : List String) : MailboxHandler Unit :=
  fun _ request => do
    let target := request.head.target
    liftCheck (gate.recordStart target)
    if gatedTargets.any fun gated => gated == target then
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

def closeRequest (target : String) : ByteArray :=
  ("GET " ++ target
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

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

/-- Serve `handler` through `serveDispatched` with `.mailbox` and the given dispatch options on a
fresh executor and mailbox pool, and drive `drive` against its published address on the check's
own carrier loop and executor. The route and the driver both finish before this returns, and both
outcomes are reported. -/
def withMailboxRoute {α : Type} (p connections mailboxes capacity : Nat)
    (options : DispatchOptions)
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
          (DispatchSelection.mailbox mailbox) (options := options)
          (count? := some connections)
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

def describeEnd (result : Except String ByteArray) : String :=
  match result with
  | .ok bytes => s!"{bytes.size} bytes {describeBytes bytes}"
  | .error detail => detail

def describeState (state : GateState) : String :=
  s!"gateOpen={state.gateOpen}, starts={reprStr state.starts}, \
    completions={reprStr state.completions}, \
    failureCount={state.failureCount}, \
    failures={reprStr state.failureMessages}, tallies={reprStr state.tallies}"

def describeServed : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => s!"error {error}"

/-! ## Assertions 1 and 2 — refusal at the accept boundary and occupancy release

  One route run under `admission? = some 1` with one mailbox of capacity 1 and three accepts:
  connection A sends a `Connection: close` request and parks in its gated handler; connection B
  connects while A occupies the bound and, sending nothing, is read to its end; then A's gate
  releases, A's response parses to its scripted status and body, and A's socket reads to EOF.
  That EOF is the synchronization point for the slot release, after which connection C connects
  and completes. Assertion 1 binds the refusal observation to B; assertion 2 binds the release to
  the later admission of C. -/

structure AdmissionObservation where
  beforeB : GateState
  bEnd : Except String ByteArray
  afterB : GateState
  aResponse : Except String ParsedResponse
  aEnd : Except String ByteArray
  cResponse : Except String ParsedResponse

def driveAdmission (gate : Gate) (port : Nat) (runner : CarrierRunner) :
    IO AdmissionObservation := do
  let clientA ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest clientA (closeRequest admissionFirstTarget))
  gate.waitStarted admissionFirstTarget
  let beforeB ← gate.snapshot
  let clientB ← runner.runOrThrow (connectPort port)
  let bEnd ← runner.runOrThrow (readUntilEnd clientB ByteArray.empty)
  let afterB ← gate.snapshot
  let _ ← runner.runOrThrow (closeClientQuietly clientB)
  gate.open runner.push
  let aResponse ←
    runner.runOrThrow
      (readResponseLoop clientA (Http.Wire.DecoderState.initialFor .get) ByteArray.empty)
  let aEnd ← runner.runOrThrow (readUntilEnd clientA ByteArray.empty)
  let _ ← runner.runOrThrow (closeClientQuietly clientA)
  let clientC ← runner.runOrThrow (connectPort port)
  let cResponse ←
    runner.runOrThrow (sendThenRead clientC .get (getRequest admissionThirdTarget))
  let _ ← runner.runOrThrow (closeClient clientC)
  pure { beforeB := beforeB,
         bEnd := bEnd,
         afterB := afterB,
         aResponse := aResponse,
         aEnd := aEnd,
         cResponse := cResponse }

def label1 : String :=
  "C4.1 admission refusal at the accept boundary: under admission? = some 1 with connection A holding the bound, connection B's read-to-end is exactly empty (EOF, no response byte) and B's target's handler-start tally stays 0"

def label2 : String :=
  "C4.2 admission bound is occupancy, not cumulative: after A's socket reaches EOF connection C is admitted and completes under admission? = some 1, so A and C are both admitted with the refusal in between consuming nothing"

/-- Run the admission-bound scenario once and report assertions 1 and 2 in order. -/
def checkAdmissionBound : IO (Bool × Bool) := do
  let targets := [admissionFirstTarget, admissionRefusedTarget, admissionThirdTarget]
  let gate ← Gate.new targets 1
  let handler := admissionHandler gate [admissionFirstTarget]
  let onFailure (error : IO.Error) : IO Unit := gate.recordFailure error
  let result ← withMailboxRoute 1 3 1 1
    ({ admission? := some 1 } : DispatchOptions) handler onFailure (driveAdmission gate)
  let finalState ← gate.snapshot
  match result.client with
  | .error error => do
      reportFailure label1 s!"the client failed: {error}"
      reportFailure label2 s!"the client failed: {error}"
      pure (false, false)
  | .ok observation => do
      let before := observation.beforeB
      let afterB := observation.afterB
      let holdingOk :=
        match tallyOf? before.tallies admissionFirstTarget with
        | some tally =>
            tally.started == 1 && tally.completed == 0
              && tally.gateOpenAtStart == some false
        | none => false
      let bEndOk := match observation.bEnd with
        | .ok bytes => bytes.isEmpty
        | .error _ => false
      let bAfterBZero :=
        match tallyOf? afterB.tallies admissionRefusedTarget with
        | some tally => tally.started == 0 && tally.completed == 0
        | none => false
      let bFinalZero :=
        match tallyOf? finalState.tallies admissionRefusedTarget with
        | some tally => tally.started == 0 && tally.completed == 0
        | none => false
      let ok1 := holdingOk && bEndOk && bAfterBZero && bFinalZero
      if ok1 then do
        reportPass label1
      else do
        reportFailure label1
          s!"B read-to-end [{describeEnd observation.bEnd}]; \
            before B [{describeState before}]; after B [{describeState afterB}]; \
            final [{describeState finalState}]"
      let aResponseOk := match observation.aResponse with
        | .ok parsed => matchesScripted admissionFirstTarget parsed
        | .error _ => false
      let aEndOk := match observation.aEnd with
        | .ok bytes => bytes.isEmpty
        | .error _ => false
      let cResponseOk := match observation.cResponse with
        | .ok parsed => matchesScripted admissionThirdTarget parsed
        | .error _ => false
      let finalTallyOk :=
        match tallyOf? finalState.tallies admissionFirstTarget,
              tallyOf? finalState.tallies admissionRefusedTarget,
              tallyOf? finalState.tallies admissionThirdTarget with
          | some tallyA, some tallyB, some tallyC =>
              tallyA.started == 1 && tallyA.completed == 1
                && tallyA.gateOpenAtStart == some false
                && tallyB.started == 0 && tallyB.completed == 0
                && tallyC.started == 1 && tallyC.completed == 1
          | _, _, _ => false
      let orderOk :=
        finalState.starts == [admissionFirstTarget, admissionThirdTarget]
          && finalState.completions == [admissionFirstTarget, admissionThirdTarget]
      let servedOk := match result.served with
        | .ok () => true
        | .error _ => false
      let ok2 := aResponseOk && aEndOk && cResponseOk
        && finalTallyOk && orderOk && servedOk
      if ok2 then do
        reportPass label2
      else do
        reportFailure label2
          s!"A response [{describeParsed admissionFirstTarget observation.aResponse}]; \
            A end-of-stream [{describeEnd observation.aEnd}]; \
            C response [{describeParsed admissionThirdTarget observation.cResponse}]; \
            final [{describeState finalState}]; served {describeServed result.served}"
      pure (ok1, ok2)

/-! ## Assertion 3 — the unbounded default admits concurrent connections

  A separate route with the default `admission? = none`, two mailboxes of capacity 2, and two
  concurrent gated handlers. Both handlers must start while both gates hold, neither connection
  is refused, and both responses complete with their scripted status and body after the gates
  release. -/

structure UnboundedObservation where
  beforeRelease : GateState
  firstResponse : Except String ParsedResponse
  secondResponse : Except String ParsedResponse

def driveUnbounded (gate : Gate) (port : Nat) (runner : CarrierRunner) :
    IO UnboundedObservation := do
  let firstClient ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest firstClient (getRequest unboundedFirstTarget))
  let secondClient ← runner.runOrThrow (connectPort port)
  let _ ← runner.runOrThrow (sendRequest secondClient (getRequest unboundedSecondTarget))
  gate.waitAllStarted [unboundedFirstTarget, unboundedSecondTarget]
  let beforeRelease ← gate.snapshot
  gate.open runner.push
  gate.open runner.push
  let firstResponse ←
    runner.runOrThrow
      (readResponseLoop firstClient (Http.Wire.DecoderState.initialFor .get) ByteArray.empty)
  let secondResponse ←
    runner.runOrThrow
      (readResponseLoop secondClient (Http.Wire.DecoderState.initialFor .get) ByteArray.empty)
  let _ ← runner.runOrThrow (closeClient firstClient)
  let _ ← runner.runOrThrow (closeClient secondClient)
  pure { beforeRelease := beforeRelease,
         firstResponse := firstResponse,
         secondResponse := secondResponse }

def label3 : String :=
  "C4.3 admission? = none is unbounded: with the default bound and two mailboxes, two concurrent gated handlers both record started while both gates hold, neither connection is refused, and both responses complete with their scripted status and body after the gates release"

def checkUnbounded : IO Bool := do
  let targets := [unboundedFirstTarget, unboundedSecondTarget]
  let gate ← Gate.new targets 2
  let handler := admissionHandler gate [unboundedFirstTarget, unboundedSecondTarget]
  let onFailure (error : IO.Error) : IO Unit := gate.recordFailure error
  let result ← withMailboxRoute 1 2 2 2
    ({} : DispatchOptions) handler onFailure (driveUnbounded gate)
  let finalState ← gate.snapshot
  match result.client with
  | .error error => do
      reportFailure label3 s!"the client failed: {error}"
      pure false
  | .ok observation => do
      let before := observation.beforeRelease
      let beforeOk :=
        !before.gateOpen
          && match tallyOf? before.tallies unboundedFirstTarget,
                   tallyOf? before.tallies unboundedSecondTarget with
            | some tallyFirst, some tallySecond =>
                tallyFirst.started == 1 && tallyFirst.completed == 0
                  && tallyFirst.gateOpenAtStart == some false
                  && tallySecond.started == 1 && tallySecond.completed == 0
                  && tallySecond.gateOpenAtStart == some false
            | _, _ => false
      let finalOk :=
        match tallyOf? finalState.tallies unboundedFirstTarget,
              tallyOf? finalState.tallies unboundedSecondTarget with
          | some tallyFirst, some tallySecond =>
              finalState.gateOpen
                && tallyFirst.started == 1 && tallyFirst.completed == 1
                && tallyFirst.gateOpenAtStart == some false
                && tallySecond.started == 1 && tallySecond.completed == 1
                && tallySecond.gateOpenAtStart == some false
          | _, _ => false
      let firstResponseOk := match observation.firstResponse with
        | .ok parsed => matchesScripted unboundedFirstTarget parsed
        | .error _ => false
      let secondResponseOk := match observation.secondResponse with
        | .ok parsed => matchesScripted unboundedSecondTarget parsed
        | .error _ => false
      let servedOk := match result.served with
        | .ok () => true
        | .error _ => false
      let ok := beforeOk && finalOk && firstResponseOk && secondResponseOk && servedOk
      if ok then do
        reportPass label3
        pure true
      else do
        reportFailure label3
          s!"before release [{describeState before}]; final [{describeState finalState}]; \
            responses [{describeParsed unboundedFirstTarget observation.firstResponse}; \
            {describeParsed unboundedSecondTarget observation.secondResponse}]; \
            served {describeServed result.served}"
        pure false

end C4AdmissionContract

open C4AdmissionContract

def main : IO UInt32 := do
  let (assertion1, assertion2) ← checkAdmissionBound
  let assertion3 ← checkUnbounded
  if assertion1 && assertion2 && assertion3 then do
    IO.println "C4 admission contract: all assertions passed"
    pure 0
  else do
    IO.println "C4 admission contract: at least one assertion failed"
    pure 1

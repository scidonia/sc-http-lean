/-
  Behavior contract for per-subscription close semantics over the outbound HTTP/2 dispatcher.

  Actor: one caller of `TransportLeanin.H2.Outbound` — the owner thread inside
  `Runtime.withCarrierLoop`, calling only the public API: `Outbound.connect`,
  `Outbound.Session.openSubscription` (twice per row: A, then B, both before either is awaited),
  the caller's own `onMessage` callbacks (which record into check-owned registers and wait on
  check-owned condvars), `Outbound.SubscriptionHandle.await`,
  `Outbound.SubscriptionHandle.complete`, `Outbound.SubscriptionHandle.cancel`, and
  `Outbound.Session.close`. The peer process is a separate external actor observed only through
  its readiness line, its exit status (where the row asserts it), and the wire. Delivery callbacks
  run on the implementation's per-subscription workers; the actor does not choose their threads,
  it observes them.

  Boundary: the subscription route's close semantics end to end against package-local loopback
  HTTP/2 peers over `127.0.0.1` (plaintext h2c, prior knowledge). Each row runs inside its own
  `withCarrierLoop`; no assertion depends on elapsed time, and the delivery and yield waits are
  condvar event-count waits driven through `Runtime.runOn`. The check receives the three compiled
  peers as positional arguments: argument 1 = profile peer, argument 2 = loss peer, argument 3 =
  signal peer; a missing argument is a named setup failure. From the repository root (the artifact
  directory and compiled peers live outside the repository and are removed on exit; the peers need
  no TLS library, only `-pthread`):

    nix develop "path:$PWD" -c timeout --kill-after=1s 40s bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-outbound-profile-close-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-outbound-profile-close.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/profile-peer" check/H2OutboundProfilePeer.c &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/loss-peer" check/H2OutboundLossPeer.c &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/signal-peer" check/H2OutboundSignalPeer.c &&
      lake exe transport-leanin-h2-outbound-profile-close-contract "$artifacts/profile-peer" "$artifacts/loss-peer" "$artifacts/signal-peer"'

  Scenarios:

  * `h2-outbound-profile-complete-ends-streamed-request-side` (profile peer mode
    `profile-complete`): subscription A opens with a `Request.bodySource` yielding one scripted
    piece `req-alpha` and then parking forever on a check-owned gate; subscription B opens
    bodyless; both opens return `.ok` before any await, `complete`, or register wait. The check
    waits on A's body source "yield recorded" condvar event and asserts the yield register holds
    exactly one entry (`req-alpha`). `complete` on A returns `.ok ()`; a second `complete` on A
    and `complete` on bodyless B each return `.ok ()`. The peer serves A's responses only after A's
    request-side END_STREAM, then B's 200/`ok` with END_STREAM and A's 200 head, DATA
    `resp-alpha-one`, DATA `resp-alpha-two` with END_STREAM. The check waits for A's "2 deliveries
    recorded" condvar event, asserts A's register holds exactly the scripted payloads in wire
    order, every delivery happened after `complete` returned, the yield register still holds
    exactly one entry, and every delivery ran off the owner thread. A's `await` reports A's own
    assembled 200 response body `resp-alpha-oneresp-alpha-two`; B's `await` reports B's own
    assembled 200 response body `ok` and B's register holds exactly that one payload; a third
    `complete` on retired A returns `.ok ()`. `Session.close` returns `none` and the peer exits 0
    after validating the wire order, single request-side END_STREAM, no request DATA on B, no
    RST_STREAM, no extra HEADERS, and a completed drain.
  * `h2-outbound-profile-peer-reset-retires-subscription-typed` (loss peer mode `reset-scoping`):
    bodyless subscriptions A and B open before either is awaited; A's `await` reports
    `.error (.transport (.receiveFailed detail))` with `detail` the derived rendering of
    `ProtocolError.reset 2`; A's delivery register holds exactly zero entries; B's `await` reports
    its own 200/`ok` response and B's register holds exactly that one payload; `Session.close`
    returns `none`.
  * `h2-outbound-profile-connection-loss-retires-subscription-typed` (loss peer mode `loss-eof`):
    bodyless subscriptions A and B open before either is awaited; both `await`s report
    `.error (.connectionLost "the HTTP/2 peer closed the connection")`; both delivery registers
    hold exactly zero entries; `Session.close` reports `some (.receiveFailed "the HTTP/2 peer
    closed the connection")` byte-equal to each handle's own loss detail.
  * `h2-outbound-profile-cancel-retires-subscription-typed` (signal peer mode `signal-cancel`):
    bodyless subscriptions A and B open before either is awaited; the caller cancels A, A's
    `await` reports exactly `.error .cancelled`, a second cancel on the settled handle returns
    `.ok ()`, A's delivery register holds exactly zero entries, B's `await` reports its own
    200/`ok` response and B's register holds exactly that one payload; `Session.close` returns
    `none` and the peer exits 0 after validating exactly one RST_STREAM carrying the CANCEL code
    on A's stream and no reset of any other stream.
-/
import Http.H2
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.H2.Outbound

open Http
open TransportLeanin

namespace TransportLeaninH2OutboundProfileCloseContract

/-! ## Reporting -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

/-- Report one failed assertion without stopping the run, so every assertion reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- Report one boolean assertion with a caller-supplied failure detail. -/
def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance, so
byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-- Compare the bytes by content, so a body assertion binds the exact octets rather than a
rendering or a length. -/
def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- A readable rendering of a piece list for failure messages. -/
def describePieces (pieces : List ByteArray) : String :=
  String.intercalate ", " (pieces.map describeBytes)

/-! ## The loopback peers -/

structure Peer where
  port : Nat
  /-- Wait for the peer to exit on its own and return its exit status. -/
  waitExit : IO UInt32
  /-- Release the peer: kill it if still running and reap the process; idempotent. -/
  stop : IO Unit

/-- Read one line from a pipe one byte at a time. The runtime's `read` may fill its requested count
before returning, so a one-byte request is what makes an unflushed-looking pipe safe. -/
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

/-- Start a package-local loopback peer in `mode` and read the `PORT <n>` line it prints after
binding an ephemeral port on `127.0.0.1`. Any other readiness line, or a port outside 1..65535, is
a named setup failure. The peer is reaped on failure. -/
def startPeer (executable mode : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let waited ← IO.mkRef (false : Bool)
  let exitCode ← IO.mkRef (0 : UInt32)
  let waitOnce : IO UInt32 := do
    if ← waited.get then
      pure (← exitCode.get)
    else do
      let code ← child.wait
      exitCode.set code
      waited.set true
      pure code
  let reap : IO Unit := do
    if ← waited.get then
      pure ()
    else do
      try child.kill catch _ => pure ()
      try
        let code ← child.wait
        exitCode.set code
        waited.set true
      catch _ => pure ()
  try
    let line ← readLineFrom child.stdout 128
    let text := line.trimAscii.toString
    let port? : Option Nat :=
      if text.startsWith "PORT " then
        (text.drop 5).toString.toNat?
      else
        none
    match port? with
    | some port =>
        if port == 0 || port > 65535 then
          reap
          throw (IO.userError
            s!"the loopback peer in mode {mode} reported port {port}, not a nonzero port in 1..65535")
        else do
          let stopped ← Std.Mutex.new false
          let stop : IO Unit := do
            let first ← stopped.atomically do
              let already ← get
              if already then
                return false
              else do
                set true
                return true
            if first then reap
          pure { port := port, waitExit := waitOnce, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback peer in mode {mode} printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback peer in mode {mode} failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        reportFailure label s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-! ## Check-owned delivery registers, body source and waits -/

/-- One callback delivery: the pushed payload octets, the OS thread identity of the worker that
invoked the subscription's `onMessage`, and whether `complete` had returned when the callback ran. -/
structure Delivery where
  payload : ByteArray
  tid : Nat
  completeReturned : Bool

structure RegisterState where
  deliveries : List Delivery := []

/-- One subscription's callback register: the callback records each delivery under the mutex and
signals the condvar; the check waits on the condvar for its expected delivery count, an event-count
wait and never a sleep or timeout. -/
structure DeliveryRegister where
  label : String
  state : Std.Mutex RegisterState
  delivered : Std.Condvar
  /-- The shared check-owned reference the callback reads to record whether `complete` returned
  before the delivery; absent on rows that do not call `complete`. -/
  completeFlag : Option (IO.Ref Bool)

def DeliveryRegister.new (label : String) (completeFlag : Option (IO.Ref Bool) := none) :
    IO DeliveryRegister := do
  pure { label := label
         state := ← Std.Mutex.new ({} : RegisterState)
         delivered := ← Std.Condvar.new
         completeFlag := completeFlag }

/-- The callback body: record the payload, the delivering thread's identity, and the shared
`complete`-returned flag under the mutex, then signal the condvar for this delivery. -/
def DeliveryRegister.record (reg : DeliveryRegister) (payload : ByteArray) : IO Unit := do
  let tid := (← IO.getTID).toNat
  let completeReturned ←
    match reg.completeFlag with
    | some flag => flag.get
    | none => pure false
  reg.state.atomically do
    let st ← get
    set { st with deliveries :=
      st.deliveries ++ [(⟨payload, tid, completeReturned⟩ : Delivery)] }
  reg.delivered.notifyAll

def DeliveryRegister.onMessage (reg : DeliveryRegister) : ByteArray → IO Unit :=
  fun payload => reg.record payload

def DeliveryRegister.snapshot (reg : DeliveryRegister) : IO (List Delivery) :=
  reg.state.atomically do pure (← get).deliveries

/-- Wait until `ready` holds for `state` while the owner thread keeps driving the carrier loop: a
dedicated waiter blocks on the mutex's condvar for the event and resolves a promise, and the owner
awaits that promise through `Runtime.runOn`, which keeps the connection lane progressing. -/
def awaitMutexEvent {σ : Type} (label : String) (state : Std.Mutex σ)
    (cond : Std.Condvar) (ready : σ → Bool)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (executor : CheckExecutor) : IO Unit := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let reached ← (IO.Promise.new : IO (IO.Promise (Except IO.Error Unit)))
  let waiter ← IO.asTask (do
      let outcome : Except IO.Error Unit ←
        try
          state.atomicallyOnce cond
            (pred := do return ready (← get))
            (k := do pure ())
          pure (.ok ())
        catch error => pure (.error error)
      reached.resolve outcome) _root_.Task.Priority.dedicated
  let outcome : Except IO.Error Unit ←
    try LeanIn.Runtime.runOn lp executor (LeanIn.Runtime.Leaf.awaitPromiseE hooks reached)
    catch error => pure (.error error)
  let _ ← IO.wait waiter
  match outcome with
  | .ok () => pure ()
  | .error error =>
      throw (IO.userError s!"waiting for {label}: {error}")

def DeliveryRegister.awaitCount (reg : DeliveryRegister) (expected : Nat)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (executor : CheckExecutor) : IO Unit :=
  awaitMutexEvent s!"{expected} deliveries into {reg.label}" reg.state reg.delivered
    (fun st => st.deliveries.length >= expected) lp executor

/-- The check-owned state behind row 1's streamed body source: the recorded yields, the pull
counter, whether the second pull has parked on the gate, and the gate itself (held closed through
the row's observations). -/
structure SourceState where
  pulls : Nat := 0
  yields : List ByteArray := []
  parked : Bool := false
  released : Bool := false

structure SourceControl where
  state : Std.Mutex SourceState
  yielded : Std.Condvar
  pulled : Std.Condvar
  gate : Std.Condvar

def SourceControl.new : IO SourceControl := do
  pure { state := ← Std.Mutex.new ({} : SourceState)
         yielded := ← Std.Condvar.new
         pulled := ← Std.Condvar.new
         gate := ← Std.Condvar.new }

/-- Wait for the body source's first yield event, driven through the carrier loop. -/
def SourceControl.awaitYield (control : SourceControl) (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) : IO Unit :=
  awaitMutexEvent "the body source to yield req-alpha" control.state control.yielded
    (fun st => st.yields.length >= 1) lp executor

/-- Wait until the body source's second pull has parked, which happens only after the lane wrote
the first piece off the wire. -/
def SourceControl.awaitParked (control : SourceControl) (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) : IO Unit :=
  awaitMutexEvent "the body source's second pull to park" control.state control.pulled
    (fun st => st.parked) lp executor

def SourceControl.snapshotYields (control : SourceControl) : IO (List ByteArray) :=
  control.state.atomically do pure (← get).yields

/-- Release the check-owned gate during teardown after the row's observations, so the parked
worker task can return and end. -/
def SourceControl.release (control : SourceControl) : IO Unit := do
  control.state.atomically do
    let st ← get
    if !st.released then
      set { st with released := true }
  control.gate.notifyAll

/-- The gated streamed body source: the first pull yields exactly `req-alpha` and signals the
"yield recorded" condvar; every later pull marks itself parked, signals the pull condvar, and waits
on the check-owned gate, so during the row the source cannot end itself and cannot yield a second
piece. -/
def SourceControl.source (control : SourceControl) : BodySource :=
  { length := none
    openReader := do
      pure { next := do
        let call ← control.state.atomically do
          let st ← get
          let call := st.pulls + 1
          set { st with pulls := call }
          pure call
        match call with
        | 1 => do
            let piece := "req-alpha".toUTF8
            control.state.atomically do
              let st ← get
              set { st with yields := st.yields ++ [piece] }
            control.yielded.notifyAll
            pure (.piece piece)
        | _ => do
            control.state.atomically do
              let st ← get
              set { st with parked := true }
            control.pulled.notifyAll
            control.state.atomicallyOnce control.gate
              (pred := do return (← get).released)
              (k := pure ())
            pure .end } }

/-! ## Shared expectations and checked operations -/

/-- The peer's scripted request piece for row 1. -/
def reqAlpha : ByteArray := "req-alpha".toUTF8

/-- The peer's scripted response payloads for row 1 subscription A. -/
def scriptedA : List ByteArray :=
  ["resp-alpha-one".toUTF8, "resp-alpha-two".toUTF8]

/-- The peer's scripted response payload for row 1 subscription B and the reuse rows' sibling. -/
def scriptedB : List ByteArray :=
  ["ok".toUTF8]

/-- Concatenate a piece list into the expected assembled authoritative body. -/
def concatPieces (pieces : List ByteArray) : ByteArray :=
  pieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty

/-- The refusal detail the dispatcher renders for the peer's reset: derived from the route's
rendering form (`HTTP/2 protocol refusal: {reprStr error}`) and the protocol value itself rather
than retyped, so the fixture cannot silently disagree with the mapping. -/
def resetRefusalDetail : String :=
  s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset 2)}"

/-- The detail a connection is failed with when its read arm observes end of input. -/
def eofDetail : String := "the HTTP/2 peer closed the connection"

def bodylessRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def streamedRequest (port : Nat) (path : String) (source : BodySource) : Request :=
  { method := .post
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path }
    bodySource := some source }

def peerAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def freshControls (executor : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  Controls.withoutStop hooks clock

/-- Assert one register holds exactly the expected payload list in order, comparing each piece's
octets byte-for-byte and reporting the piece count as its own row. -/
def checkPayloadSequence (label : String) (expected actual : List ByteArray) : IO Bool := do
  let countOk ← checkEq
    s!"{label}: the delivery count is {expected.length}"
    expected.length actual.length
  let mut piecesOk := true
  let mut index := 0
  for expectedPiece in expected do
    index := index + 1
    match actual[index - 1]? with
    | some actualPiece => do
        let ok ← checkEqBytes
          s!"{label}: piece {index} is exactly {describeBytes expectedPiece}"
          expectedPiece actualPiece
        piecesOk := ok && piecesOk
    | none => do
        reportFailure
          s!"{label}: piece {index} is exactly {describeBytes expectedPiece}"
          "the register recorded no piece at this position"
        piecesOk := false
  pure (countOk && piecesOk)

/-- Assert one subscription outcome is a parsed response with the expected status, body octets,
and version major 2 on the handle that produced it. -/
def checkResponseOutcome (label : String) (expectedStatus : Nat) (expectedBody : ByteArray)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) : IO Bool :=
  match outcome with
  | .error failure => do
      reportFailure label
        s!"expected a parsed response, got typed failure {reprStr failure}"
      pure false
  | .ok response => do
      let statusOk ← checkEq s!"{label}: the response status is {expectedStatus}"
        expectedStatus response.status.code
      let bodyOk ← checkEqBytes
        s!"{label}: the response body is exactly {describeBytes expectedBody}"
        expectedBody response.body
      let versionOk ← checkEq s!"{label}: the response version major is 2"
        2 response.version.major
      pure (statusOk && bodyOk && versionOk)

abbrev OpenResult := Except IO.Error
  (Except TransportLeanin.H2.Outbound.StreamFailure
    TransportLeanin.H2.Outbound.SubscriptionHandle)

/-- Open one subscription, keeping a thrown exception as a value so it reports as a failed
assertion rather than aborting the scenario. -/
def openSubscriptionTry (session : TransportLeanin.H2.Outbound.Session) (request : Request)
    (onMessage : ByteArray → IO Unit) : IO OpenResult := do
  try
    pure (.ok (← TransportLeanin.H2.Outbound.Session.openSubscription session request onMessage))
  catch error => pure (.error error)

def describeOpen (name : String) (result : OpenResult) : String :=
  match result with
  | .error error => s!"{name} threw: {error}"
  | .ok (.error failure) => s!"{name} returned typed failure {reprStr failure}"
  | .ok (.ok _) => s!"{name} returned .ok"

/-- Assert both subscription opens returned `.ok` handles, reporting the failure details otherwise. -/
def checkBothOpened (label : String) (aResult bResult : OpenResult) :
    IO (Option (TransportLeanin.H2.Outbound.SubscriptionHandle ×
      TransportLeanin.H2.Outbound.SubscriptionHandle)) := do
  match aResult, bResult with
  | .ok (.ok aHandle), .ok (.ok bHandle) => do
      IO.println s!"PASS {label}: both openSubscription calls return .ok handles before any await"
      pure (some (aHandle, bHandle))
  | _, _ => do
      reportFailure s!"{label}: both openSubscription calls return .ok handles before any await"
        s!"{describeOpen "A" aResult}; {describeOpen "B" bResult}"
      pure none

/-- Report the remaining assertions of a row as failed when its opens did not succeed. -/
def reportUnopened (label : String) (items : List String) : IO Unit :=
  for item in items do
    reportFailure s!"{label}: {item}" "the subscriptions were not opened"

/-- Check one `.ok ()` call result structurally, keeping exceptions and typed refusals as failed
assertions. -/
def checkUnitCall (label : String)
    (action : IO (Except TransportLeanin.H2.Outbound.StreamFailure Unit)) : IO Bool := do
  let outcome : Except IO.Error (Except TransportLeanin.H2.Outbound.StreamFailure Unit) ←
    try pure (.ok (← action)) catch error => pure (.error error)
  match outcome with
  | .error error => do
      reportFailure label s!"the call threw: {error}"
      pure false
  | .ok (.error failure) => do
      reportFailure label s!"expected .ok (), got typed failure {reprStr failure}"
      pure false
  | .ok (.ok ()) => do
      IO.println s!"PASS {label}"
      pure true

/-- Assert one handle's outcome is `.error (.transport (.receiveFailed expectedDetail))`: the
constructor is matched structurally and the detail compared with `checkEq` as its own reported
assertion. -/
def checkResetOutcome (label : String) (expectedDetail : String)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) : IO Bool := do
  match outcome with
  | .ok response => do
      reportFailure
        s!"{label}: the stream outcome constructor is StreamFailure.transport (Error.receiveFailed ...)"
        s!"await returned a response with status {response.status.code} and {response.body.size} body octets"
      pure false
  | .error failure => do
      let constructorOk ← checkThat
        s!"{label}: the stream outcome constructor is StreamFailure.transport (Error.receiveFailed ...)"
        s!"expected StreamFailure.transport (Error.receiveFailed ...), got {reprStr failure}"
        (match failure with
         | .transport (.receiveFailed _) => true
         | _ => false)
      let detailOk ←
        match failure with
        | .transport (.receiveFailed detail) =>
            checkEq s!"{label}: the reset detail is exactly the expected protocol refusal detail"
              expectedDetail detail
        | _ => do
            reportFailure
              s!"{label}: the reset detail is exactly the expected protocol refusal detail"
              s!"the observed failure {reprStr failure} carries no receiveFailed detail"
            pure false
      pure (constructorOk && detailOk)

/-- Assert one handle's outcome is `.error (.connectionLost expectedDetail)`: the constructor is
matched structurally and the detail compared with `checkEq`; returns the observed connection-loss
detail when the constructor matched so the close note can be bound to the same episode's cause. -/
def checkConnectionLostOutcome (label : String) (expectedDetail : String)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) :
    IO (Bool × Option String) := do
  match outcome with
  | .ok response => do
      reportFailure s!"{label}: the stream outcome constructor is StreamFailure.connectionLost"
        s!"await returned a response with status {response.status.code} and {response.body.size} body octets"
      pure (false, none)
  | .error failure => do
      let constructorOk ← checkThat
        s!"{label}: the stream outcome constructor is StreamFailure.connectionLost"
        s!"expected StreamFailure.connectionLost, got {reprStr failure}"
        (match failure with
         | .connectionLost _ => true
         | _ => false)
      let detailOk ←
        match failure with
        | .connectionLost detail =>
            checkEq s!"{label}: the loss detail is exactly the expected cause detail"
              expectedDetail detail
        | _ => do
            reportFailure s!"{label}: the loss detail is exactly the expected cause detail"
              s!"the observed failure {reprStr failure} carries no connectionLost detail"
            pure false
      let observed? :=
        match failure with
        | .connectionLost detail => some detail
        | _ => none
      pure (constructorOk && detailOk, observed?)

/-- Assert one handle's outcome is exactly `.error .cancelled`, matching the constructor
structurally. -/
def checkCancelledOutcome (label : String)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) : IO Bool :=
  match outcome with
  | .error .cancelled => do
      IO.println s!"PASS {label}: the stream outcome is exactly StreamFailure.cancelled"
      pure true
  | .error other => do
      reportFailure s!"{label}: the stream outcome is exactly StreamFailure.cancelled"
        s!"expected StreamFailure.cancelled, got {reprStr other}"
      pure false
  | .ok response => do
      reportFailure s!"{label}: the stream outcome is exactly StreamFailure.cancelled"
        s!"await returned a response with status {response.status.code} and {response.body.size} body octets"
      pure false

/-! ## The scenarios -/

def scenarioCompleteId : String := "h2-outbound-profile-complete-ends-streamed-request-side"

/-- Row `h2-outbound-profile-complete-ends-streamed-request-side`: A's streamed request side ends
through `SubscriptionHandle.complete`'s orderly END_STREAM arm while bodyless B's `complete` is a
benign no-op, both deliveries arrive after `complete` returned and on a worker thread, and the peer
validates the wire and exits 0. -/
def checkCompleteRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool := do
  let label := scenarioCompleteId
  let control ← SourceControl.new
  let result ← withPeer executable "profile-complete" label fun peer => do
    let ownerTid := (← IO.getTID).toNat
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        let completeFlag ← IO.mkRef false
        let aReg ← DeliveryRegister.new "A" (some completeFlag)
        let bReg ← DeliveryRegister.new "B"
        -- Both opens happen here, before any await, complete, or register wait begins.
        let aOpen ← openSubscriptionTry session
          (streamedRequest peer.port "/alpha" control.source) aReg.onMessage
        let bOpen ← openSubscriptionTry session
          (bodylessRequest peer.port "/beta") bReg.onMessage
        match ← checkBothOpened label aOpen bOpen with
        | none => do
            reportUnopened label [
              "the scripted piece is pulled before complete",
              "complete on A returns .ok ()",
              "a second complete on A returns .ok () benign",
              "complete on the bodyless sibling B returns .ok () benign",
              "A's register holds exactly the scripted response payloads in wire order",
              "every response delivery recorded on A happened after complete returned",
              "the body worker stopped pulling",
              "deliveries run off the owner thread",
              "A's await reports A's own assembled authoritative response",
              "B's await reports B's own assembled response",
              "B's register holds exactly that one payload",
              "complete on retired A returns .ok () benign",
              "Session.close returns none",
              "the peer validates the wire and exits 0"]
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure false
        | some (aHandle, bHandle) => do
            let mut ok := true
            -- Row 2: wait on the body source's "yield recorded" condvar event before complete,
            -- then assert exactly one yielded piece, req-alpha.
            control.awaitYield lp executor
            let yieldsBefore ← control.snapshotYields
            let yieldOk ← checkPayloadSequence
              s!"{label}: the scripted piece is pulled before complete"
              [reqAlpha] yieldsBefore
            ok := ok && yieldOk
            -- Wait until the worker's second pull parks, which happens only after the lane wrote
            -- req-alpha, so complete is issued after the scripted piece reached the wire.
            control.awaitParked lp executor
            -- Row 3: complete on A returns .ok ().
            let c1Ok ← checkUnitCall s!"{label}: complete on A returns .ok ()"
              (TransportLeanin.H2.Outbound.SubscriptionHandle.complete aHandle)
            completeFlag.set true
            ok := ok && c1Ok
            -- Row 4: a second complete on A returns .ok () benign.
            let c2Ok ← checkUnitCall
              s!"{label}: a second complete on A returns .ok () benign"
              (TransportLeanin.H2.Outbound.SubscriptionHandle.complete aHandle)
            ok := ok && c2Ok
            -- Row 5: complete on the bodyless sibling B returns .ok () benign.
            let c3Ok ← checkUnitCall
              s!"{label}: complete on the bodyless sibling B returns .ok () benign"
              (TransportLeanin.H2.Outbound.SubscriptionHandle.complete bHandle)
            ok := ok && c3Ok
            -- Rows 6-9: wait on A's "2 deliveries recorded" condvar event, then inspect.
            aReg.awaitCount scriptedA.length lp executor
            let aDeliveries ← aReg.snapshot
            let aPayloads := aDeliveries.map (·.payload)
            let aTids := aDeliveries.map (·.tid)
            let seqOk ← checkPayloadSequence
              s!"{label}: A's register holds exactly the scripted response payloads in wire order"
              scriptedA aPayloads
            -- Row 7: every delivery happened after complete returned.
            let afterOk ← checkThat
              s!"{label}: every response delivery recorded on A happened after complete returned"
              s!"complete-returned flags {repr (aDeliveries.map (·.completeReturned))}"
              (!aDeliveries.isEmpty && aDeliveries.all (fun d => d.completeReturned))
            -- Row 8: the body worker stopped pulling.
            let yieldsAfter ← control.snapshotYields
            let stoppedOk ← checkThat
              s!"{label}: the body worker stopped pulling"
              s!"expected exactly one yielded piece req-alpha, got [{describePieces yieldsAfter}]"
              (yieldsAfter == [reqAlpha])
            -- Row 9: deliveries run off the owner thread.
            let tidOk ← checkThat
              s!"{label}: deliveries run off the owner thread"
              s!"owner TID {ownerTid}, A delivery TIDs {repr aTids}"
              (!aDeliveries.isEmpty && aDeliveries.all (fun d => d.tid != ownerTid))
            ok := ok && seqOk && afterOk && stoppedOk && tidOk
            -- Row 10: A's await reports A's own assembled authoritative response.
            let aOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await aHandle
            let aAwaitOk ← checkResponseOutcome
              s!"{label}: A's await reports A's own assembled authoritative response"
              200 (concatPieces scriptedA) aOutcome
            ok := ok && aAwaitOk
            -- Row 11: B's await reports B's own assembled response; B's register holds exactly
            -- that one payload; a third complete on retired A is benign.
            let bOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await bHandle
            let bAwaitOk ← checkResponseOutcome
              s!"{label}: B's await reports B's own assembled response"
              200 (concatPieces scriptedB) bOutcome
            bReg.awaitCount scriptedB.length lp executor
            let bDeliveries ← bReg.snapshot
            let bRegOk ← checkPayloadSequence
              s!"{label}: B's register holds exactly that one payload"
              scriptedB (bDeliveries.map (·.payload))
            let c4Ok ← checkUnitCall
              s!"{label}: complete on retired A returns .ok () benign"
              (TransportLeanin.H2.Outbound.SubscriptionHandle.complete aHandle)
            ok := ok && bAwaitOk && bRegOk && c4Ok
            -- Row 12: Session close is clean; the peer validates the wire and exits 0.
            let closeNote ← TransportLeanin.H2.Outbound.Session.close session
            let closeOk ← checkThat s!"{label}: Session.close returns none"
              (match closeNote with
               | none => "the condition was false"
               | some error => s!"expected none, got some {reprStr error}")
              closeNote.isNone
            let exitOk ←
              if closeNote.isNone then do
                let code ← peer.waitExit
                checkEq s!"{label}: the peer validates the wire and exits 0" 0 code
              else do
                reportFailure s!"{label}: the peer validates the wire and exits 0"
                  "the session did not close cleanly, so the peer's exit status was not awaited"
                pure false
            ok := ok && closeOk && exitOk
            pure ok
  control.release
  pure result

def scenarioResetId : String :=
  "h2-outbound-profile-peer-reset-retires-subscription-typed"

/-- Row `h2-outbound-profile-peer-reset-retires-subscription-typed`: the peer resets the
first-arrived subscription with INTERNAL_ERROR while the sibling completes; the reset subscription's
await reports the typed transport refusal carrying the derived reset rendering, its register holds
zero entries, the sibling's register holds its one payload, and the session closes cleanly. -/
def checkResetRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  let label := scenarioResetId
  withPeer executable "reset-scoping" label fun peer => do
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        let aReg ← DeliveryRegister.new "A"
        let bReg ← DeliveryRegister.new "B"
        let aOpen ← openSubscriptionTry session
          (bodylessRequest peer.port "/reset") aReg.onMessage
        let bOpen ← openSubscriptionTry session
          (bodylessRequest peer.port "/sibling") bReg.onMessage
        match ← checkBothOpened label aOpen bOpen with
        | none => do
            reportUnopened label [
              "the reset stream's await reports the typed transport refusal",
              "the reset subscription's delivery register holds exactly zero entries",
              "the sibling's await reports its own assembled response",
              "the sibling's register holds exactly that one payload",
              "Session.close returns none"]
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure false
        | some (aHandle, bHandle) => do
            let aOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await aHandle
            let aOk ← checkResetOutcome
              s!"{label}: the reset stream's await reports the typed transport refusal"
              resetRefusalDetail aOutcome
            let aDeliveries ← aReg.snapshot
            let aZeroOk ← checkThat
              s!"{label}: the reset subscription's delivery register holds exactly zero entries"
              s!"expected zero deliveries, got [{describePieces (aDeliveries.map (·.payload))}]"
              aDeliveries.isEmpty
            let bOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await bHandle
            let bOk ← checkResponseOutcome
              s!"{label}: the sibling's await reports its own assembled response"
              200 "ok".toUTF8 bOutcome
            bReg.awaitCount scriptedB.length lp executor
            let bDeliveries ← bReg.snapshot
            let bRegOk ← checkPayloadSequence
              s!"{label}: the sibling's register holds exactly that one payload"
              scriptedB (bDeliveries.map (·.payload))
            let closeNote ← TransportLeanin.H2.Outbound.Session.close session
            let closeOk ← checkThat s!"{label}: Session.close returns none"
              (match closeNote with
               | none => "the condition was false"
               | some error => s!"expected none, got some {reprStr error}")
              closeNote.isNone
            pure (aOk && aZeroOk && bOk && bRegOk && closeOk)

def scenarioLossId : String :=
  "h2-outbound-profile-connection-loss-retires-subscription-typed"

/-- Row `h2-outbound-profile-connection-loss-retires-subscription-typed`: a peer FIN fails both
active subscriptions with the typed connection loss detail, both delivery registers hold zero
entries, and `Session.close` reports the same episode's cause detail bound to both handles. -/
def checkConnectionLossRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  let label := scenarioLossId
  withPeer executable "loss-eof" label fun peer => do
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        let aReg ← DeliveryRegister.new "A"
        let bReg ← DeliveryRegister.new "B"
        let aOpen ← openSubscriptionTry session
          (bodylessRequest peer.port "/eof-a") aReg.onMessage
        let bOpen ← openSubscriptionTry session
          (bodylessRequest peer.port "/eof-b") bReg.onMessage
        match ← checkBothOpened label aOpen bOpen with
        | none => do
            reportUnopened label [
              "both active subscriptions report the typed connection loss",
              "both delivery registers hold exactly zero entries",
              "Session.close reports the episode detail bound to both handles"]
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure false
        | some (aHandle, bHandle) => do
            let aOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await aHandle
            let (aOk, aDetail?) ← checkConnectionLostOutcome
              s!"{label}: A's await reports the typed connection loss" eofDetail aOutcome
            let bOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await bHandle
            let (bOk, bDetail?) ← checkConnectionLostOutcome
              s!"{label}: B's await reports the typed connection loss" eofDetail bOutcome
            let aDeliveries ← aReg.snapshot
            let aZeroOk ← checkThat
              s!"{label}: A's delivery register holds exactly zero entries"
              s!"expected zero deliveries, got [{describePieces (aDeliveries.map (·.payload))}]"
              aDeliveries.isEmpty
            let bDeliveries ← bReg.snapshot
            let bZeroOk ← checkThat
              s!"{label}: B's delivery register holds exactly zero entries"
              s!"expected zero deliveries, got [{describePieces (bDeliveries.map (·.payload))}]"
              bDeliveries.isEmpty
            let closeNote ← TransportLeanin.H2.Outbound.Session.close session
            let (closeOk, bindAOk, bindBOk) ←
              match closeNote with
              | some (.receiveFailed closeDetail) => do
                  IO.println
                    s!"PASS {label}: Session.close reports some (Error.receiveFailed ...)"
                  let detailOk ← checkEq
                    s!"{label}: the close note detail is exactly the expected cause detail"
                    eofDetail closeDetail
                  let aBindOk ←
                    match aDetail? with
                    | some aDetail =>
                        checkEq
                          s!"{label}: the close note detail is byte-equal to A's loss detail"
                          aDetail closeDetail
                    | none => do
                        reportFailure
                          s!"{label}: the close note detail is byte-equal to A's loss detail"
                          "A's await outcome carried no connectionLost detail"
                        pure false
                  let bBindOk ←
                    match bDetail? with
                    | some bDetail =>
                        checkEq
                          s!"{label}: the close note detail is byte-equal to B's loss detail"
                          bDetail closeDetail
                    | none => do
                        reportFailure
                          s!"{label}: the close note detail is byte-equal to B's loss detail"
                          "B's await outcome carried no connectionLost detail"
                        pure false
                  pure (detailOk, aBindOk, bBindOk)
              | none => do
                  reportFailure
                    s!"{label}: Session.close reports some (Error.receiveFailed ...)"
                    "expected some (Error.receiveFailed ...), got none"
                  reportFailure s!"{label}: the close note detail is byte-equal to A's loss detail"
                    "the close note was absent"
                  reportFailure s!"{label}: the close note detail is byte-equal to B's loss detail"
                    "the close note was absent"
                  pure (false, false, false)
              | some other => do
                  reportFailure
                    s!"{label}: Session.close reports some (Error.receiveFailed ...)"
                    s!"expected some (Error.receiveFailed ...), got some {reprStr other}"
                  reportFailure s!"{label}: the close note detail is byte-equal to A's loss detail"
                    "the close note carried another constructor"
                  reportFailure s!"{label}: the close note detail is byte-equal to B's loss detail"
                    "the close note carried another constructor"
                  pure (false, false, false)
            pure (aOk && bOk && aZeroOk && bZeroOk && closeOk && bindAOk && bindBOk)

def scenarioCancelId : String :=
  "h2-outbound-profile-cancel-retires-subscription-typed"

/-- Row `h2-outbound-profile-cancel-retires-subscription-typed`: the caller cancels A after both
bodyless subscriptions open; A's await reports exactly `.error .cancelled`, a second cancel is a
benign `.ok ()`, A's register holds zero entries, B completes its own response and register, the
session closes cleanly, and the peer validates the single CANCEL RST_STREAM and exits 0. -/
def checkCancelRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  let label := scenarioCancelId
  withPeer executable "signal-cancel" label fun peer => do
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        reportFailure label
          s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        let aReg ← DeliveryRegister.new "A"
        let bReg ← DeliveryRegister.new "B"
        let aOpen ← openSubscriptionTry session
          (bodylessRequest peer.port "/cancel") aReg.onMessage
        let bOpen ← openSubscriptionTry session
          (bodylessRequest peer.port "/sibling") bReg.onMessage
        match ← checkBothOpened label aOpen bOpen with
        | none => do
            reportUnopened label [
              "the canceled subscription's await reports exactly .error .cancelled",
              "a second cancel on the settled handle returns .ok ()",
              "the canceled subscription's delivery register holds exactly zero entries",
              "the sibling's await reports its own assembled response",
              "the sibling's register holds exactly that one payload",
              "Session.close returns none",
              "the peer validates the wire and exits 0"]
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure false
        | some (aHandle, bHandle) => do
            -- Cancel A after both opens, then await A.
            let cancelOutcome : Except IO.Error
                (Except TransportLeanin.H2.Outbound.StreamFailure Unit) ←
              try
                pure (.ok (← TransportLeanin.H2.Outbound.SubscriptionHandle.cancel aHandle))
              catch error => pure (.error error)
            let aOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await aHandle
            let aOk ←
              match cancelOutcome with
              | .ok (.ok ()) =>
                  checkCancelledOutcome
                    s!"{label}: the canceled subscription's await reports exactly .error .cancelled"
                    aOutcome
              | .ok (.error failure) => do
                  reportFailure
                    s!"{label}: the canceled subscription's await reports exactly .error .cancelled"
                    s!"cancel on A returned typed failure {reprStr failure}"
                  pure false
              | .error error => do
                  reportFailure
                    s!"{label}: the canceled subscription's await reports exactly .error .cancelled"
                    s!"cancel on A threw: {error}"
                  pure false
            -- A second cancel on the settled handle returns .ok () benign.
            let repeatOk ← checkUnitCall
              s!"{label}: a second cancel on the settled handle returns .ok ()"
              (TransportLeanin.H2.Outbound.SubscriptionHandle.cancel aHandle)
            let aDeliveries ← aReg.snapshot
            let aZeroOk ← checkThat
              s!"{label}: the canceled subscription's delivery register holds exactly zero entries"
              s!"expected zero deliveries, got [{describePieces (aDeliveries.map (·.payload))}]"
              aDeliveries.isEmpty
            let bOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await bHandle
            let bOk ← checkResponseOutcome
              s!"{label}: the sibling's await reports its own assembled response"
              200 "ok".toUTF8 bOutcome
            bReg.awaitCount scriptedB.length lp executor
            let bDeliveries ← bReg.snapshot
            let bRegOk ← checkPayloadSequence
              s!"{label}: the sibling's register holds exactly that one payload"
              scriptedB (bDeliveries.map (·.payload))
            let closeNote ← TransportLeanin.H2.Outbound.Session.close session
            let closeOk ← checkThat s!"{label}: Session.close returns none"
              (match closeNote with
               | none => "the condition was false"
               | some error => s!"expected none, got some {reprStr error}")
              closeNote.isNone
            let exitOk ←
              if closeNote.isNone then do
                let code ← peer.waitExit
                checkEq s!"{label}: the peer validates the wire and exits 0" 0 code
              else do
                reportFailure s!"{label}: the peer validates the wire and exits 0"
                  "the session did not close cleanly, so the peer's exit status was not awaited"
                pure false
            pure (aOk && repeatOk && aZeroOk && bOk && bRegOk && closeOk && exitOk)

/-! ## Entry point -/

/-- Check one positional peer argument for existence, naming exactly which argument is missing. -/
def checkPeerArgument (args : List String) (index : Nat) (role : String) :
    IO (Option String) := do
  match args[index]? with
  | none => do
      IO.println
        s!"FAIL setup: argument {index + 1} (compiled {role} peer executable) was not provided"
      pure none
  | some path => do
      if ← System.FilePath.pathExists path then
        pure (some path)
      else do
        IO.println
          s!"FAIL setup: argument {index + 1} ({role} peer executable) is missing at {path}"
        pure none

def run (args : List String) : IO UInt32 := do
  let profile? ← checkPeerArgument args 0 "profile"
  let loss? ← checkPeerArgument args 1 "loss"
  let signal? ← checkPeerArgument args 2 "signal"
  match profile?, loss?, signal? with
  | some profile, some loss, some signal => do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let profileOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
        checkCompleteRow lp e profile
      let resetOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
        checkResetRow lp e loss
      let lossOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
        checkConnectionLossRow lp e loss
      let cancelOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
        checkCancelRow lp e signal
      let ok := profileOk && resetOk && lossOk && cancelOk
      LeanIn.Runtime.Io.stop
      IO.println (if ok then
        "PASS transport-leanin-h2-outbound-profile-close-contract: all cases passed"
      else
        "FAIL transport-leanin-h2-outbound-profile-close-contract: one or more cases failed")
      pure (if ok then 0 else 1)
  | _, _, _ => pure 1

end TransportLeaninH2OutboundProfileCloseContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundProfileCloseContract.run args

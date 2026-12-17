/-
  Behavior contract for outbound HTTP/2 subscription fan-out while one consumer is parked.

  Actor: one caller of `TransportLeanin.H2.Outbound` — the owner thread inside
  `Runtime.withCarrierLoop`, calling only the public API: `Outbound.connect`,
  `Session.openSubscription` for subscription A and then for subscription B, both before either is
  awaited, the caller's own `onMessage` callbacks (A's records its deliveries and parks on a
  check-owned one-shot gate after its first delivery; B's records into a check-owned register),
  `SubscriptionHandle.await` on each handle, and `Session.close`. The peer process is a separate
  external actor observed only through its readiness line, its exit status, and the wire.

  Boundary: the subscription fan-out route end to end against a package-local loopback HTTP/2 peer
  over `127.0.0.1` (plaintext h2c, prior knowledge): client preface/SETTINGS → two
  `openSubscription` request HEADERS (streams A, B) → the peer's scripted push sequence, which
  completes B's response side before A's remaining DATA — so the sibling's completion is available
  on the wire while A's consumer is parked → A's parked worker holding inside its callback while
  the lane keeps publishing and B's dedicated worker delivers all of B's payloads and B's stream
  retires → the owner releases the gate → A's worker drains its queued pieces in wire order → both
  `await`s → `Session.close` → the peer's drain and exit. The scenario observes only public API
  returns, the check-owned registers and gate flags (payload, delivering-thread TID per recorded
  delivery, `entered`/`released`), and the peer's wire behavior; no lane, latch, queue, mailbox or
  live set is reachable.

  Scenario:

  * `h2-outbound-profile-fanout-sibling-delivers-while-parked`: the peer in mode `profile-fanout`
    (server SETTINGS, read the client preface/SETTINGS/SETTINGS-ACK and the two request HEADERS
    recording their stream identifiers in arrival order — first = A's subscription, second = B's,
    both distinct odd client streams; push the scripted response: A HEADERS 200, B HEADERS 200,
    A DATA `alpha-one`, B DATA `beta-one`, B DATA `beta-two` with END_STREAM, A DATA `alpha-two`,
    A DATA `alpha-three` with END_STREAM; any violation is a diagnostic and nonzero exit; then
    drain until the client closes). The owner connects, opens subscription A with an `onMessage`
    callback recording into A's register and parking on a one-shot gate after its first delivery,
    then subscription B with an `onMessage` callback recording into B's register, both opens
    returning `.ok` before any await or register wait; the check waits on A's first-delivery
    condvar and asserts A's register holds exactly `alpha-one` and the gate reads `entered = true`,
    `released = false`; waits on B's "2 deliveries recorded" condvar and asserts B's register holds
    exactly (`beta-one`, `beta-two`) in wire order with the gate still held; calls `B.await` on the
    owner thread and asserts its own assembled 200 response (`beta-onebeta-two`, version major 2)
    with the gate still held; releases the gate and waits on A's "3 deliveries recorded" condvar,
    asserting A's register holds exactly (`alpha-one`, `alpha-two`, `alpha-three`) in wire order;
    asserts no cross-subscription contamination or unpushed payload in either register, every
    recorded delivery ran off the owner thread's TID, and A's and B's delivery TIDs are disjoint;
    calls `A.await` and asserts its own assembled 200 response
    (`alpha-onealpha-twoalpha-three`, version major 2); closes the session asserting `none`; and
    asserts the peer exits 0 after validating the wire.

  The row runs inside its own `withCarrierLoop`; no assertion depends on elapsed time. Every wait
  is a condvar event-count wait driven through `Runtime.runOn`. The check executable receives the
  compiled loopback peer as its first argument or through `TRANSPORT_LEANIN_PEER`, and refuses
  with a named setup failure when neither is set. From the repository root (the artifact directory
  and compiled peer live outside the repository and are removed on exit; the peer needs no TLS
  library, only `-pthread`):

    nix develop "path:$PWD" -c timeout --kill-after=1s 40s bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-outbound-profile-fanout-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-outbound-profile-fanout.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/profile-peer" check/H2OutboundProfilePeer.c &&
      TRANSPORT_LEANIN_PEER="$artifacts/profile-peer" lake exe transport-leanin-h2-outbound-profile-fanout-contract'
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

namespace TransportLeaninH2OutboundProfileFanoutContract

/-! ## Reporting -/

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

/-- Compare two piece lists byte-for-byte and in order. -/
def samePieces : List ByteArray → List ByteArray → Bool
  | [], [] => true
  | expected :: expectedRest, actual :: actualRest =>
      expected == actual && samePieces expectedRest actualRest
  | _, _ => false

/-! ## The loopback peer -/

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

/-- Start the package-local profile peer in `mode` and read the `PORT <n>` line it prints after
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
            s!"the loopback profile peer reported port {port}, not a nonzero port in 1..65535")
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
          s!"the loopback profile peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable mode label : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable mode))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback profile peer in mode {mode} failed: {error}"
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

/-! ## Check-owned delivery registers and gates -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

/-- One callback delivery: the pushed payload octets and the OS thread identity of the worker
that invoked the subscription's `onMessage`. -/
structure Delivery where
  payload : ByteArray
  tid : Nat

structure RegisterState where
  deliveries : List Delivery := []

/-- One subscription's callback register: the callback records each delivery under the mutex and
signals the condvar; the check waits on the condvar for its expected delivery count, an
event-count wait and never a sleep or timeout. -/
structure DeliveryRegister where
  label : String
  state : Std.Mutex RegisterState
  delivered : Std.Condvar

def DeliveryRegister.new (label : String) : IO DeliveryRegister := do
  pure { label := label
         state := ← Std.Mutex.new ({} : RegisterState)
         delivered := ← Std.Condvar.new }

/-- The callback body: record the payload and the delivering thread's identity under the mutex,
then signal the condvar for this delivery. -/
def DeliveryRegister.record (reg : DeliveryRegister) (payload : ByteArray) : IO Unit := do
  let tid := (← IO.getTID).toNat
  reg.state.atomically do
    let st ← get
    set { st with deliveries :=
      st.deliveries ++ [(⟨payload, tid⟩ : Delivery)] }
  reg.delivered.notifyAll

def DeliveryRegister.snapshot (reg : DeliveryRegister) : IO (List Delivery) :=
  reg.state.atomically do pure (← get).deliveries

/-- Wait until `reg` has recorded at least `expected` deliveries while the owner thread keeps
driving the carrier loop: a dedicated waiter blocks on the register's condvar for the event count
and resolves a promise, and the owner awaits that promise through `Runtime.runOn`, which keeps
the connection lane progressing so the pushed DATA can arrive. -/
def DeliveryRegister.awaitCount (reg : DeliveryRegister) (expected : Nat)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (executor : CheckExecutor) : IO Unit := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let reached ← (IO.Promise.new : IO (IO.Promise (Except IO.Error Unit)))
  let waiter ← IO.asTask (do
      let outcome : Except IO.Error Unit ←
        try
          reg.state.atomicallyOnce reg.delivered
            (pred := do return (← get).deliveries.length >= expected)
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
      throw (IO.userError
        s!"waiting for {expected} deliveries into {reg.label}: {error}")

/-- The one-shot parking gate: `entered` records that A's callback has engaged and parked;
`released` records that the owner released it. Flags are read and mutated only under the mutex;
the first release wins, so a second release cannot split the property. -/
structure GateState where
  entered : Bool := false
  released : Bool := false

structure Gate where
  state : Std.Mutex GateState
  cond : Std.Condvar

def Gate.new : IO Gate := do
  pure { state := ← Std.Mutex.new ({} : GateState)
         cond := ← Std.Condvar.new }

/-- Mark the gate entered if this is the first call, returning whether it won the one-shot entry. -/
def Gate.tryEnterOnce (gate : Gate) : IO Bool :=
  gate.state.atomically do
    let st ← get
    if st.entered then
      pure false
    else do
      set { st with entered := true }
      pure true

/-- Park until the owner releases the gate. -/
def Gate.park (gate : Gate) : IO Unit :=
  gate.state.atomicallyOnce gate.cond
    (pred := do return (← get).released)
    (k := do pure ())

/-- Release the gate: the first release sets `released` under the mutex and signals; later calls
leave the first release in place. -/
def Gate.release (gate : Gate) : IO Unit := do
  let _first : Bool ← gate.state.atomically do
    let st ← get
    if st.released then
      pure false
    else do
      set { st with released := true }
      pure true
  gate.cond.notifyAll

/-- Read the gate flags under the gate mutex. -/
def Gate.flags (gate : Gate) : IO (Bool × Bool) :=
  gate.state.atomically do
    let st ← get
    pure (st.entered, st.released)

/-- A's callback: on its first delivery set `entered` under the gate mutex before recording (so the
first-delivery wait observes the park engaged), record and signal the delivery, then park on the
one-shot gate until the owner releases it. Later deliveries record without parking. -/
def Gate.onMessage (gate : Gate) (reg : DeliveryRegister) : ByteArray → IO Unit :=
  fun payload => do
    let first ← gate.tryEnterOnce
    reg.record payload
    if first then
      gate.park

/-- B's callback: record into B's register and signal. -/
def DeliveryRegister.onMessage (reg : DeliveryRegister) : ByteArray → IO Unit :=
  fun payload => reg.record payload

/-! ## The scenario -/

def scenarioId : String := "h2-outbound-profile-fanout-sibling-delivers-while-parked"

/-- The peer's scripted payloads per subscription, distinct in content and piece count. -/
def scriptedA : List ByteArray :=
  ["alpha-one".toUTF8, "alpha-two".toUTF8, "alpha-three".toUTF8]

def scriptedB : List ByteArray :=
  ["beta-one".toUTF8, "beta-two".toUTF8]

/-- Concatenate a piece list into the expected assembled authoritative body. -/
def concatPieces (pieces : List ByteArray) : ByteArray :=
  pieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty

def subscriptionRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def peerAddress (port : Nat) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def freshControls (executor : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
  Controls.withoutStop hooks clock

/-- Check one subscription outcome is a parsed response with the expected status, body octets, and
version major 2 on the handle that produced it, returning the outcome and a failure detail. -/
def responseCheck (expectedStatus : Nat) (expectedBody : ByteArray)
    (outcome : Except TransportLeanin.H2.Outbound.StreamFailure Response) : Bool × String :=
  match outcome with
  | .error failure =>
      (false, s!"expected a parsed response, got typed failure {reprStr failure}")
  | .ok response =>
      let statusOk := response.status.code == expectedStatus
      let bodyOk := response.body == expectedBody
      let versionOk := response.version.major == 2
      (statusOk && bodyOk && versionOk,
        s!"status {response.status.code} (expected {expectedStatus}), version major {response.version.major} (expected 2), body {describeBytes response.body} (expected {describeBytes expectedBody})")

def rowLabel (index : Nat) (text : String) : String :=
  s!"{scenarioId}: {index}. {text}"

/-- Row `h2-outbound-profile-fanout-sibling-delivers-while-parked`: A's consumer parked inside its
delivery callback does not serialize the connection lane: B's dedicated worker receives all of B's
pushes and B's `await` completes while the gate holds, and after release A drains its queued pieces
in wire order. -/
def checkProfileFanoutRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "profile-fanout" scenarioId fun peer => do
    let label := scenarioId
    let ownerTid := (← IO.getTID).toNat
    let controls ← freshControls executor
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.Outbound.connect config executor lp (pure controls)
        (peerAddress peer.port) with
    | .error error => do
        for row in [
          (1, "Both opens succeed before any await"),
          (2, "A's park is established before any sibling observation"),
          (3, "Sibling-completion-while-parked: B's register receives all of B's pushes in wire order while the gate holds"),
          (4, "B's await returns while the gate holds"),
          (5, "After release: A's queued pieces delivered in wire order"),
          (6, "No cross-subscription contamination"),
          (7, "Deliveries run off the owner thread"),
          (8, "The two subscriptions have distinct delivery workers"),
          (9, "A's await reports A's own assembled authoritative response"),
          (10, "Session close is clean"),
          (11, "The peer validates the wire and exits 0")] do
          reportFailure (rowLabel row.1 row.2)
            s!"Outbound.connect on the owner thread returned a typed error: {reprStr error}"
        pure false
    | .ok session => do
        IO.println s!"PASS {label}: Outbound.connect on the owner thread returns .ok session"
        let aReg ← DeliveryRegister.new "A"
        let bReg ← DeliveryRegister.new "B"
        let gate ← Gate.new
        -- Both opens happen here, before any await or register wait begins.
        let openOne (path : String) (onMessage : ByteArray → IO Unit) :
            IO (Except IO.Error
              (Except TransportLeanin.H2.Outbound.StreamFailure
                TransportLeanin.H2.Outbound.SubscriptionHandle)) :=
          try
            pure (.ok (← TransportLeanin.H2.Outbound.Session.openSubscription session
              (subscriptionRequest peer.port path) onMessage))
          catch error => pure (.error error)
        let aOpen ← openOne "/alpha" (gate.onMessage aReg)
        let bOpen ← openOne "/beta" (bReg.onMessage)
        match aOpen, bOpen with
        | .ok (.ok aHandle), .ok (.ok bHandle) => do
            let row1Ok ← checkThat
              (rowLabel 1 "Both opens succeed before any await")
              "the opens returned .ok handles"
              true
            -- Row 2: A's park is observed engaged before any sibling observation.
            aReg.awaitCount 1 lp executor
            let aEarly ← aReg.snapshot
            let aEarlyPayloads := aEarly.map (·.payload)
            let (enteredEarly, releasedEarly) ← gate.flags
            let row2Ok ← checkThat
              (rowLabel 2 "A's park is established before any sibling observation")
              s!"A's register held {describePieces aEarlyPayloads} (expected [\"alpha-one\"]); gate entered={enteredEarly}, released={releasedEarly} (expected entered=true, released=false)"
              (samePieces ["alpha-one".toUTF8] aEarlyPayloads && enteredEarly && !releasedEarly)
            -- Row 3: B's register receives all of B's pushes in wire order while the gate holds.
            bReg.awaitCount 2 lp executor
            let bMid ← bReg.snapshot
            let bMidPayloads := bMid.map (·.payload)
            let (enteredMid, releasedMid) ← gate.flags
            let row3Ok ← checkThat
              (rowLabel 3 "Sibling-completion-while-parked: B's register receives all of B's pushes in wire order while the gate holds")
              s!"B's register held {describePieces bMidPayloads} (expected {describePieces scriptedB}); gate entered={enteredMid}, released={releasedMid} (expected entered=true, released=false)"
              (samePieces scriptedB bMidPayloads && enteredMid && !releasedMid)
            -- Row 4: B's await returns while the gate holds.
            let bOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await bHandle
            let (bOk, bDetail) := responseCheck 200 (concatPieces scriptedB) bOutcome
            let (enteredAfterB, releasedAfterB) ← gate.flags
            let row4Ok ← checkThat
              (rowLabel 4 "B's await returns while the gate holds")
              s!"{bDetail}; gate after B's await entered={enteredAfterB}, released={releasedAfterB} (expected entered=true, released=false)"
              (bOk && enteredAfterB && !releasedAfterB)
            -- Row 5: after release, A's queued pieces are delivered in wire order.
            gate.release
            aReg.awaitCount 3 lp executor
            let aAfter ← aReg.snapshot
            let aAfterPayloads := aAfter.map (·.payload)
            let row5Ok ← checkThat
              (rowLabel 5 "After release: A's queued pieces delivered in wire order")
              s!"A's register held {describePieces aAfterPayloads} (expected {describePieces scriptedA})"
              (samePieces scriptedA aAfterPayloads)
            -- Row 6: no cross-subscription contamination and no unpushed payload.
            let bAfter ← bReg.snapshot
            let aFinalPayloads := aAfterPayloads
            let bFinalPayloads := bAfter.map (·.payload)
            let allScripted := scriptedA ++ scriptedB
            let aFromB := aFinalPayloads.filter fun p => scriptedB.any fun q => q == p
            let bFromA := bFinalPayloads.filter fun p => scriptedA.any fun q => q == p
            let aUnknown := aFinalPayloads.filter fun p => !(allScripted.any fun q => q == p)
            let bUnknown := bFinalPayloads.filter fun p => !(allScripted.any fun q => q == p)
            let clean := aFromB.isEmpty && bFromA.isEmpty &&
              aUnknown.isEmpty && bUnknown.isEmpty
            let contaminationDetail :=
              (if aFromB.isEmpty then ""
               else s!"A's register saw B-stream payload(s) {describePieces aFromB}; ") ++
              (if aUnknown.isEmpty then ""
               else s!"A's register saw unpushed payload(s) {describePieces aUnknown}; ") ++
              (if bFromA.isEmpty then ""
               else s!"B's register saw A-stream payload(s) {describePieces bFromA}; ") ++
              (if bUnknown.isEmpty then ""
               else s!"B's register saw unpushed payload(s) {describePieces bUnknown}")
            let row6Ok ← checkThat
              (rowLabel 6 "No cross-subscription contamination")
              (if contaminationDetail.isEmpty then "a register saw a foreign payload"
               else contaminationDetail)
              clean
            -- Row 7: deliveries run off the owner thread.
            let aTids := aAfter.map (·.tid)
            let bTids := bAfter.map (·.tid)
            let row7Ok ← checkThat
              (rowLabel 7 "Deliveries run off the owner thread")
              s!"owner TID {ownerTid}, A delivery TIDs {repr aTids}, B delivery TIDs {repr bTids}"
              (aAfter.all (fun d => d.tid != ownerTid) &&
                bAfter.all (fun d => d.tid != ownerTid) &&
                !aAfter.isEmpty && !bAfter.isEmpty)
            -- Row 8: the two subscriptions have distinct delivery workers.
            let sharedTids := aTids.filter fun tid => bTids.any fun other => other == tid
            let row8Ok ← checkThat
              (rowLabel 8 "The two subscriptions have distinct delivery workers")
              s!"A delivery TIDs {repr aTids}, B delivery TIDs {repr bTids}, shared TIDs {repr sharedTids}"
              (sharedTids.isEmpty && !aTids.isEmpty && !bTids.isEmpty)
            -- Row 9: A's await reports A's own assembled authoritative response.
            let aOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await aHandle
            let (aOk, aDetail) := responseCheck 200 (concatPieces scriptedA) aOutcome
            let row9Ok ← checkThat
              (rowLabel 9 "A's await reports A's own assembled authoritative response")
              aDetail aOk
            -- Row 10: session close is clean.
            let closeNote ← TransportLeanin.H2.Outbound.Session.close session
            let row10Ok ← checkThat
              (rowLabel 10 "Session close is clean")
              (match closeNote with
               | none => "the condition was false"
               | some error => s!"expected none, got some {reprStr error}")
              closeNote.isNone
            -- Row 11: the peer validates the wire and exits 0.
            let row11Ok ←
              if closeNote.isNone then do
                let code ← peer.waitExit
                checkEq
                  (rowLabel 11 "The peer validates the wire and exits 0")
                  0 code
              else do
                reportFailure
                  (rowLabel 11 "The peer validates the wire and exits 0")
                  "the session did not close cleanly, so the peer's exit status was not awaited"
                pure false
            pure (row1Ok && row2Ok && row3Ok && row4Ok && row5Ok && row6Ok && row7Ok &&
              row8Ok && row9Ok && row10Ok && row11Ok)
        | aResult, bResult => do
            let describeOpen (name : String)
                (result : Except IO.Error
                  (Except TransportLeanin.H2.Outbound.StreamFailure
                    TransportLeanin.H2.Outbound.SubscriptionHandle)) : String :=
              match result with
              | .error error => s!"{name} threw: {error}"
              | .ok (.error failure) => s!"{name} returned typed failure {reprStr failure}"
              | .ok (.ok _) => s!"{name} returned .ok"
            reportFailure
              (rowLabel 1 "Both opens succeed before any await")
              s!"{describeOpen "A" aResult}; {describeOpen "B" bResult}"
            for row in [
              (2, "A's park is established before any sibling observation"),
              (3, "Sibling-completion-while-parked: B's register receives all of B's pushes in wire order while the gate holds"),
              (4, "B's await returns while the gate holds"),
              (5, "After release: A's queued pieces delivered in wire order"),
              (6, "No cross-subscription contamination"),
              (7, "Deliveries run off the owner thread"),
              (8, "The two subscriptions have distinct delivery workers"),
              (9, "A's await reports A's own assembled authoritative response"),
              (10, "Session close is clean"),
              (11, "The peer validates the wire and exits 0")] do
              reportFailure (rowLabel row.1 row.2) "the subscriptions were not opened"
            let _ ← TransportLeanin.H2.Outbound.Session.close session
            pure false

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback profile peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback profile peer executable is missing at {executable}"
        pure 1
      else do
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let fanoutOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkProfileFanoutRow lp e executable
        LeanIn.Runtime.Io.stop
        IO.println (if fanoutOk then
          "PASS transport-leanin-h2-outbound-profile-fanout-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-outbound-profile-fanout-contract: one or more cases failed")
        pure (if fanoutOk then 0 else 1)

end TransportLeaninH2OutboundProfileFanoutContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundProfileFanoutContract.run args

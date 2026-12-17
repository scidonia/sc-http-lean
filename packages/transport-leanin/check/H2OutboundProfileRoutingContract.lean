/-
  Behavior contract for per-subscription routing over the outbound HTTP/2 dispatcher.

  Actor: one caller of `TransportLeanin.H2.Outbound` — the owner thread inside
  `Runtime.withCarrierLoop`, calling only the public API.

  Boundary: the subscription route end to end against a package-local loopback HTTP/2 peer over
  `127.0.0.1`: `Outbound.connect` → `Outbound.Session.openSubscription` for subscription A and
  then for subscription B, both before either is awaited → the peer's scripted interleaved
  response HEADERS and DATA pushes → the lane routing each DATA payload by the dispatcher's stream
  binding into that subscription's delivery queue → each subscription's dedicated worker calling
  its own `onMessage` callback per payload → `Outbound.SubscriptionHandle.await` on each handle →
  `Outbound.Session.close`. The scenario observes only the public API's returns, the caller's own
  callback registers (payload and delivering TID per delivery), and the peer's wire behavior; no
  lane state, latch, queue, mailbox or live set is reachable.

  Scenario:

  * `h2-outbound-profile-routing-delivers-per-subscription`: the peer in mode `profile-routing`
    (server SETTINGS, read the client preface/SETTINGS/SETTINGS-ACK and the two request HEADERS
    recording their stream identifiers in arrival order — first = A's subscription, second = B's,
    both distinct odd client streams; push the scripted interleaved response: A HEADERS 200,
    B HEADERS 200, A DATA `alpha-one`, B DATA `beta-one`, A DATA `alpha-two`, A DATA
    `alpha-three` with END_STREAM, B DATA `beta-two` with END_STREAM; any violation is a
    diagnostic and nonzero exit; then drain until the client closes). The owner connects, opens
    subscription A with an `onMessage` callback recording into A's register and subscription B
    likewise, both opens returning `.ok` before any await or register wait; the check waits on
    each register's condvar for "N deliveries recorded" (3 for A, 2 for B) while driving the
    carrier loop through `Runtime.runOn`; asserts each register holds exactly its own stream's
    payloads in wire order (`alpha-one`, `alpha-two`, `alpha-three` for A; `beta-one`, `beta-two`
    for B) and that neither register saw a foreign or unpushed payload; asserts every recorded
    delivery ran off the owner thread's TID and that A's and B's delivery TIDs are disjoint;
    awaits each handle and asserts its own assembled 200 response body (A
    `alpha-onealpha-twoalpha-three`, B `beta-onebeta-two`, version major 2, status 200); closes
    the session asserting `none`; and asserts the peer exits 0 after validating the wire.

  The row runs inside its own `withCarrierLoop`; no assertion depends on elapsed time. The
  delivery waits are condvar event-count waits driven through `Runtime.runOn`. The check executable
  receives the compiled loopback peer as its first argument or through `TRANSPORT_LEANIN_PEER`,
  and refuses with a named setup failure when neither is set. From the repository root (the
  artifact directory and compiled peer live outside the repository and are removed on exit; the
  peer needs no TLS library, only `-pthread`):

    nix develop "path:$PWD" -c timeout --kill-after=1s 40s bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-outbound-profile-routing-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-outbound-profile-routing.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/profile-peer" check/H2OutboundProfilePeer.c &&
      TRANSPORT_LEANIN_PEER="$artifacts/profile-peer" lake exe transport-leanin-h2-outbound-profile-routing-contract'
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

namespace TransportLeaninH2OutboundProfileRoutingContract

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

def DeliveryRegister.onMessage (reg : DeliveryRegister) : ByteArray → IO Unit :=
  fun payload => reg.record payload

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

/-! ## The scenario -/

def scenarioId : String := "h2-outbound-profile-routing-delivers-per-subscription"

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

/-- Row `h2-outbound-profile-routing-delivers-per-subscription`: two subscriptions opened before
either is awaited each receive their own stream's pushed payloads on their own callback register
and dedicated worker, each `await` reports its own assembled authoritative response, the session
closes cleanly, and the peer exits 0 after validating the scripted wire. -/
def checkProfileRoutingRow (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable "profile-routing" scenarioId fun peer => do
    let label := scenarioId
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
        let aReg ← DeliveryRegister.new "A"
        let bReg ← DeliveryRegister.new "B"
        -- Both opens happen here, before any await or register wait begins.
        let openOne (path : String) (reg : DeliveryRegister) :
            IO (Except IO.Error
              (Except TransportLeanin.H2.Outbound.StreamFailure
                TransportLeanin.H2.Outbound.SubscriptionHandle)) :=
          try
            pure (.ok (← TransportLeanin.H2.Outbound.Session.openSubscription session
              (subscriptionRequest peer.port path) (reg.onMessage)))
          catch error => pure (.error error)
        let aOpen ← openOne "/alpha" aReg
        let bOpen ← openOne "/beta" bReg
        match aOpen, bOpen with
        | .ok (.ok aHandle), .ok (.ok bHandle) => do
            IO.println
              s!"PASS {label}: both openSubscription calls return .ok handles before any await"
            aReg.awaitCount scriptedA.length lp executor
            bReg.awaitCount scriptedB.length lp executor
            let aDeliveries ← aReg.snapshot
            let bDeliveries ← bReg.snapshot
            let aPayloads := aDeliveries.map (·.payload)
            let bPayloads := bDeliveries.map (·.payload)
            let aTids := aDeliveries.map (·.tid)
            let bTids := bDeliveries.map (·.tid)
            -- Row 2: A's register holds exactly its own stream's payloads in wire order.
            let row2Ok ← checkPayloadSequence
              s!"{label}: A's register holds exactly its own stream's payloads in wire order"
              scriptedA aPayloads
            -- Row 3: B's register holds exactly its own stream's payloads in wire order.
            let row3Ok ← checkPayloadSequence
              s!"{label}: B's register holds exactly its own stream's payloads in wire order"
              scriptedB bPayloads
            -- Row 4: no cross-subscription contamination and no unpushed payload.
            let aFromB := aPayloads.filter fun p => scriptedB.any fun q => q == p
            let bFromA := bPayloads.filter fun p => scriptedA.any fun q => q == p
            let allScripted := scriptedA ++ scriptedB
            let aUnknown := aPayloads.filter fun p => !(allScripted.any fun q => q == p)
            let bUnknown := bPayloads.filter fun p => !(allScripted.any fun q => q == p)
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
            let row4Ok ← checkThat
              s!"{label}: no cross-subscription contamination between A's and B's registers"
              (if contaminationDetail.isEmpty then "a register saw a foreign payload"
               else contaminationDetail)
              clean
            -- Row 5: A's deliveries run off the owner thread.
            let row5Ok ← checkThat
              s!"{label}: A's deliveries run off the owner thread"
              s!"owner TID {ownerTid}, A delivery TIDs {repr aTids}"
              (aDeliveries.all (fun d => d.tid != ownerTid) && !aTids.isEmpty)
            -- Row 6: B's deliveries run off the owner thread.
            let row6Ok ← checkThat
              s!"{label}: B's deliveries run off the owner thread"
              s!"owner TID {ownerTid}, B delivery TIDs {repr bTids}"
              (bDeliveries.all (fun d => d.tid != ownerTid) && !bTids.isEmpty)
            -- Row 7: the two subscriptions have distinct delivery workers.
            let sharedTids := aTids.filter fun tid => bTids.any fun other => other == tid
            let row7Ok ← checkThat
              s!"{label}: the two subscriptions have distinct delivery workers"
              s!"A delivery TIDs {repr aTids}, B delivery TIDs {repr bTids}, shared TIDs {repr sharedTids}"
              (sharedTids.isEmpty && !aTids.isEmpty && !bTids.isEmpty)
            -- Row 8: A's await reports A's own assembled authoritative response.
            let aOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await aHandle
            let row8Ok ← checkResponseOutcome
              s!"{label}: A's await reports A's own assembled authoritative response"
              200 (concatPieces scriptedA) aOutcome
            -- Row 9: B's await reports B's own assembled authoritative response.
            let bOutcome ← TransportLeanin.H2.Outbound.SubscriptionHandle.await bHandle
            let row9Ok ← checkResponseOutcome
              s!"{label}: B's await reports B's own assembled authoritative response"
              200 (concatPieces scriptedB) bOutcome
            -- Row 10: session close is clean.
            let closeNote ← TransportLeanin.H2.Outbound.Session.close session
            let row10Ok ← checkThat s!"{label}: Session close is clean"
              (match closeNote with
               | none => "the condition was false"
               | some error => s!"expected none, got some {reprStr error}")
              closeNote.isNone
            -- Row 11: the peer validates the wire and exits 0.
            let row11Ok ←
              if closeNote.isNone then do
                let code ← peer.waitExit
                checkEq
                  s!"{label}: the peer validates the wire and exits 0"
                  0 code
              else do
                reportFailure
                  s!"{label}: the peer validates the wire and exits 0"
                  "the session did not close cleanly, so the peer's exit status was not awaited"
                pure false
            pure (row2Ok && row3Ok && row4Ok && row5Ok && row6Ok && row7Ok &&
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
              s!"{label}: both openSubscription calls return .ok handles before any await"
              s!"{describeOpen "A" aResult}; {describeOpen "B" bResult}"
            for rowLabel in [
              "A's register holds exactly its own stream's payloads in wire order",
              "B's register holds exactly its own stream's payloads in wire order",
              "no cross-subscription contamination between A's and B's registers",
              "A's deliveries run off the owner thread",
              "B's deliveries run off the owner thread",
              "the two subscriptions have distinct delivery workers",
              "A's await reports A's own assembled authoritative response",
              "B's await reports B's own assembled authoritative response",
              "Session close is clean",
              "the peer validates the wire and exits 0"] do
              reportFailure s!"{label}: {rowLabel}" "the subscriptions were not opened"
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
        let profileOk ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkProfileRoutingRow lp e executable
        LeanIn.Runtime.Io.stop
        IO.println (if profileOk then
          "PASS transport-leanin-h2-outbound-profile-routing-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-outbound-profile-routing-contract: one or more cases failed")
        pure (if profileOk then 0 else 1)

end TransportLeaninH2OutboundProfileRoutingContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2OutboundProfileRoutingContract.run args

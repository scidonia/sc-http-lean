/-
  Behavior contracts for the adapter's host-connect budget and resolver order.

  Actor: a Lean caller of `TransportLeanin.H2.connectHost` or `TransportLeanin.connect` holding a
  `Config`, its `Controls`, and a controlled `LeanIn.Net.Resolver` assigned to `Config.resolver`.

  Boundary: the adapter's public host-connect entry points — the pinned HTTP/2 route
  `TransportLeanin.H2.connectHost` and the HTTP/1.1 `TransportLeanin.connect` route (the default
  pinned `clientKind` and the `.ordinary` client) — observed only through the controlled resolver's
  own records and the connect outcome. No trace-event assertion and no real-clock assertion is
  made: the clock in the budget and stalled-first rows is a `HarnessClock`.

  Scenario `connect-budget-h2-pinned`: the pinned HTTP/2 connect is given a controlled resolver
  whose lookup parks forever and a 400 ms connect budget on a harness clock. Stepping the clock
  through three instants strictly before the budget produces no outcome; at the budget instant the
  connect fails with the typed connect-deadline refusal `Error.connectFailed "connect: the
  deadline expired"`, the harness clock reads exactly the configured budget, and the resolver record
  holds exactly one started lookup and zero served arrays.

  Scenario `connect-budget-ordinary`: the same budget outcome and record through
  `TransportLeanin.connect` with `clientKind := .ordinary`.

  Scenario `connect-order-refusal-control`: the default pinned HTTP/1.1 connect is given a
  controlled resolver serving exactly one address, a loopback port whose listener was closed so the
  connect is refused. The exchange fails with the typed connect refusal, and the resolver record
  holds one lookup serving exactly that one address.

  Scenario `connect-order-failover`: the same default pinned route is given a controlled resolver
  serving exactly [A, B] in that order: A is the refused loopback port and B is the package-local
  loopback peer in plain `normal` mode. The exchange succeeds through B with status 200, body
  byte-equal to the peer's fixed five-octet body, and completion, and the resolver record holds one
  lookup serving exactly [A, B] in that order.

  Scenario `connect-order-stalled-first`: the same default pinned route is given a controlled
  resolver serving exactly [A-stall, B] in that order: A-stall is the package-local loopback peer
  in plain `stall` mode (it accepts, reads the request, and sends nothing) and B is the peer in
  plain `normal` mode. The controls carry a small relative read deadline on a harness clock, and
  the driver advances the clock only after a read bound is armed, so the connect budget never
  races. The exchange fails with the typed read-deadline refusal produced by a stalled first
  carrier read, the resolver record holds one lookup serving exactly [A-stall, B] in that order,
  and the failure distinguishes an in-order implementation from one that tries B first. No
  per-address accounting and no trace event is asserted.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit):

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-connect-budget-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-connect-budget.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -o "$artifacts/peer" peer/peer.c -lssl -lcrypto &&
      TRANSPORT_LEANIN_PEER="$artifacts/peer" timeout --kill-after=1s 60s lake exe transport-leanin-connect-budget-contract'
-/
import TransportLeanin
import TransportLeanin.H2.Carrier
import Http.Value
import LeanIn.Net.Resolver
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex

open Http
open TransportLeanin

namespace TransportLeaninConnectBudgetContract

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

/-! ## The controlled resolver and its record -/

/-- The controlled resolver's own record: how many lookups started and the exact address arrays
any completed lookup served. The budget rows assert one started lookup and zero served arrays; the
order rows assert one started lookup whose served array is the configured one. -/
structure ResolverLog where
  started : Nat := 0
  served : Array (Array LeanIn.Net.Resolved) := #[]

def describeAddress : Std.Net.SocketAddress → String
  | .v4 a =>
    let octets := a.addr.octets.toList.map (fun b => toString b.toNat)
    s!"{String.intercalate "." octets}:{a.port.toNat}"
  | .v6 a => s!"v6:{a.port.toNat}"

def describeResolved (record : LeanIn.Net.Resolved) : String :=
  describeAddress record.address

def describeResolvedArray (records : Array LeanIn.Net.Resolved) : String :=
  "[" ++ String.intercalate ", " (records.toList.map describeResolved) ++ "]"

def describeServed (served : Array (Array LeanIn.Net.Resolved)) : String :=
  "[" ++ String.intercalate ", " (served.toList.map describeResolvedArray) ++ "]"

def resolvedEq (a b : LeanIn.Net.Resolved) : Bool := decide (a = b)

def resolvedArrayEq (a b : Array LeanIn.Net.Resolved) : Bool :=
  a.size == b.size &&
    (a.toList.zip b.toList).all (fun pair => resolvedEq pair.1 pair.2)

/-- Whether the record holds one lookup and that lookup served exactly `expected`. -/
def servedExactlyOne (served : Array (Array LeanIn.Net.Resolved))
    (expected : Array LeanIn.Net.Resolved) : Bool :=
  match served.toList with
  | [only] => resolvedArrayEq only expected
  | _ => false

/-! ## The harness-clock budget gate -/

/-- What the budget scenarios observe across the owner thread and the clock driver: the lookup
started, the budget sleep armed, each intermediate clock step and whether any outcome existed
strictly before the budget instant, and the final connect outcome. -/
structure BudgetGateState where
  lookupsStarted : Nat := 0
  sleepsArmed : Nat := 0
  completed : Bool := false
  steps : Array (Nat × Bool) := #[]

structure BudgetGate where
  state : Std.Mutex BudgetGateState
  cv : Std.Condvar

def BudgetGate.new : IO BudgetGate := do
  let state ← Std.Mutex.new ({} : BudgetGateState)
  let cv ← Std.Condvar.new
  pure { state, cv }

def BudgetGate.recordLookup (gate : BudgetGate) : IO Unit := do
  gate.state.atomically do
    let s ← get
    set { s with lookupsStarted := s.lookupsStarted + 1 }
    gate.cv.notifyAll

def BudgetGate.recordArm (gate : BudgetGate) : IO Unit := do
  gate.state.atomically do
    let s ← get
    set { s with sleepsArmed := s.sleepsArmed + 1 }
    gate.cv.notifyAll

def BudgetGate.recordStep (gate : BudgetGate) (instant : Nat) (completed : Bool) : IO Unit := do
  gate.state.atomically do
    let s ← get
    set { s with steps := s.steps.push (instant, completed) }
    gate.cv.notifyAll

def BudgetGate.complete (gate : BudgetGate) : IO Unit := do
  gate.state.atomically do
    let s ← get
    set { s with completed := true }
    gate.cv.notifyAll

def BudgetGate.isCompleted (gate : BudgetGate) : IO Bool :=
  gate.state.atomically do return (← get).completed

def BudgetGate.snapshot (gate : BudgetGate) : IO BudgetGateState :=
  gate.state.atomically do return (← get)

def BudgetGate.waitReady (gate : BudgetGate) : IO Unit :=
  gate.state.atomicallyOnce gate.cv
    (pred := do
      let s ← get
      return (s.lookupsStarted >= 1 && s.sleepsArmed >= 1) || s.completed)
    (k := pure ())

/-- A clock over the harness clock that signals once the budget sleep's arm step has completed,
so the driver advances only after the budget deadline exists at the initial instant. -/
def armedSleepClock (base : LeanIn.Runtime.Clock) (gate : BudgetGate) :
    LeanIn.Runtime.Clock :=
  { base with
    sleep := fun d => ⟨fun k ctx => do
      (base.sleep d).step k ctx
      gate.recordArm
      pure ()⟩ }

/-- The resolver whose lookup records its start with `gate`, then parks on a task that is never
completed: only the budget race's limit can end the connect. -/
def parkedResolver (log : IO.Ref ResolverLog) (gate : BudgetGate) :
    LeanIn.Net.Resolver :=
  { resolve := fun _ _ => do
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        log.modify fun s => { s with started := s.started + 1 }
        gate.recordLookup)
      let parked : LeanIn.Task.Task Unit ←
        LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
          let cell ← LeanIn.Task.Join.new
          let token ← LeanIn.Task.Cancel.new
          pure ({ cell := cell, token := token } : LeanIn.Task.Task Unit))
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.await parked)
      pure (#[] : Array LeanIn.Net.Resolved) }

/-- The resolver that records each lookup and serves the configured array in the order given. -/
def servingResolver (log : IO.Ref ResolverLog)
    (records : Array LeanIn.Net.Resolved) : LeanIn.Net.Resolver :=
  { resolve := fun _ _ => do
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        log.modify fun s => { s with started := s.started + 1 })
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        log.modify fun s => { s with served := s.served.push records })
      pure records }

/-- The serving resolver whose start also records a lookup with `gate`, so the stalled-first
driver's readiness predicate observes that the lookup ran before the response read arms. -/
def stalledServingResolver (log : IO.Ref ResolverLog) (gate : BudgetGate)
    (records : Array LeanIn.Net.Resolved) : LeanIn.Net.Resolver :=
  { resolve := fun _ _ => do
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        log.modify fun s => { s with started := s.started + 1 }
        gate.recordLookup)
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO do
        log.modify fun s => { s with served := s.served.push records })
      pure records }

/-- Step the harness clock through three instants strictly before the budget instant, recording
at each whether an outcome already existed, then advance to the budget instant. Runs on its own OS
thread while the connect occupies the carrier-loop owner thread. -/
private def orchestrateBudget (hc : LeanIn.Runtime.HarnessClock) (gate : BudgetGate)
    (budgetMs : Nat) : IO Unit := do
  gate.waitReady
  if ← gate.isCompleted then
    pure ()
  else do
    let budgetNanos := budgetMs * 1000000
    let steps : List Nat := [budgetNanos / 4, budgetNanos / 2, (3 * budgetNanos) / 4]
    for instant in steps do
      LeanIn.Runtime.HarnessClock.schedule hc instant (do
        gate.recordStep (← LeanIn.Runtime.HarnessClock.now hc) (← gate.isCompleted))
    for _ in steps do
      let _ ← LeanIn.Runtime.HarnessClock.advance hc
      pure ()
    let _ ← LeanIn.Runtime.HarnessClock.advance hc
    pure ()

/-- Advance the harness clock once the resolver lookup has run and the response read's bound has
armed. The clock moves only after the arm, so the read deadline exists at the initial instant and
the connect budget never advances. Runs on its own OS thread while the exchange occupies the
carrier-loop owner thread. -/
private def orchestrateReadDeadline (hc : LeanIn.Runtime.HarnessClock) (gate : BudgetGate) :
    IO Unit := do
  gate.waitReady
  if ← gate.isCompleted then
    pure ()
  else do
    let _ ← LeanIn.Runtime.HarnessClock.advance hc
    pure ()

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync Error α) :
    IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

/-! ## The two budget scenarios -/

/-- One budget scenario: a controlled resolver parks forever, the connect runs against the harness
clock with the configured connect timeout, and the driver advances stepwise to the budget. Both
scenarios assert the same observable outcome: no outcome strictly before the budget instant, the
typed connect-deadline refusal at the budget instant, the clock reading bound to the configured
budget, and exactly one lookup started with zero served. -/
private def runBudgetRow {α : Type} (e : CheckExecutor)
    (label : String)
    (configFor : LeanIn.Net.Resolver → Config)
    (action : Config → Controls → IO (Except Error α)) : IO Bool := do
  let log ← IO.mkRef ({} : ResolverLog)
  let gate ← BudgetGate.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let hooks ← LeanIn.Runtime.Hooks.new
  let baseClock := LeanIn.Runtime.HarnessClock.clockWithWake hc
    (LeanIn.Runtime.sharedPush e)
  let clock := armedSleepClock baseClock gate
  let controls ← Controls.withoutStop hooks clock
  let resolver := parkedResolver log gate
  let config := configFor resolver
  let budgetMs :=
    let requested := config.connectTimeout.toInt
    if requested <= 0 then 0 else requested.toNat
  let budgetNanos := budgetMs * 1000000
  let orchestrator ← IO.asTask (orchestrateBudget hc gate budgetMs)
    _root_.Task.Priority.dedicated
  let outcome : Except Error α ←
    try action config controls
    catch error => pure (.error (.connectFailed s!"the connect raised {error}"))
  gate.complete
  let orchestration ← IO.wait orchestrator
  let orchestrationOk ←
    match orchestration with
    | .ok () => pure true
    | .error error => do
        reportFailure s!"{label}: the clock driver completes" (toString error)
        pure false
  let clockNow ← LeanIn.Runtime.HarnessClock.now hc
  let state ← gate.snapshot
  let logState ← log.get
  let mut ok := orchestrationOk
  -- The exact typed refusal at the budget instant.
  ok := (← match outcome with
    | .error error =>
        checkEq s!"{label}: the connect fails with the typed connect-deadline refusal"
          (Error.connectFailed "connect: the deadline expired") error
    | .ok _ => do
        reportFailure s!"{label}: the connect fails with the typed connect-deadline refusal"
          "the connect returned a live connection instead"
        pure false) && ok
  -- The clock reading at failure is the configured budget instant, derived from connectTimeout.
  ok := (← checkEq
    s!"{label}: the harness clock reads the configured budget instant when the connect fails"
    budgetNanos clockNow) && ok
  -- Stepwise observation strictly before the budget instant: no outcome existed at any step.
  let expectedSteps : List Nat :=
    [budgetNanos / 4, budgetNanos / 2, (3 * budgetNanos) / 4]
  let stepsCountOk ← checkEq
    s!"{label}: the clock visited three instants strictly before the budget"
    expectedSteps.length state.steps.size
  let mut stepsOk := stepsCountOk
  for (expected, (observed, completed)) in
      expectedSteps.zip state.steps.toList do
    let instantOk ← checkEq
      s!"{label}: a clock step landed at the expected pre-budget instant"
      expected observed
    let pendingOk ← checkThat
      s!"{label}: no connect outcome existed strictly before the budget instant"
      s!"at clock instant {observed} the connect had already produced an outcome"
      (!completed)
    stepsOk := stepsOk && instantOk && pendingOk
  ok := stepsOk && ok
  -- The resolver's own record: exactly one lookup started and zero served.
  ok := (← checkEq s!"{label}: the resolver record holds exactly one started lookup"
    (1 : Nat) logState.started) && ok
  ok := (← checkThat
    s!"{label}: the resolver record holds zero served arrays"
    s!"served {describeServed logState.served}"
    (logState.served.isEmpty)) && ok
  pure ok

/-- `connect-budget-h2-pinned`: the pinned HTTP/2 host connect driven through its public entry
with a parked controlled resolver on the harness clock. -/
def checkBudgetH2Pinned (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) :
    IO Bool := do
  runBudgetRow e "connect-budget-h2-pinned"
    (fun resolver => {
      clientKind := .pinned
      connectTimeout := Std.Time.Millisecond.Offset.ofNat 400
      resolver := resolver })
    (fun config controls =>
      TransportLeanin.H2.connectHost config e lp (pure controls)
        "connect-budget.test" 80)

/-- `connect-budget-ordinary`: the ordinary HTTP/1.1 exchange connect driven through
`TransportLeanin.connect` with `clientKind := .ordinary` on the harness clock. -/
def checkBudgetOrdinary (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) :
    IO Bool := do
  let request : Request :=
    { method := .get
      url := { scheme := "http", host := "connect-budget.test", port := some 80,
               path := "/ok" } }
  runBudgetRow e "connect-budget-ordinary"
    (fun resolver => {
      clientKind := .ordinary
      connectTimeout := Std.Time.Millisecond.Offset.ofNat 400
      resolver := resolver })
    (fun config controls =>
      runEA lp e (TransportLeanin.connect config request controls))

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  /-- Release the peer: kill it and reap the process; idempotent. -/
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

/-- Start the tracked peer in the given plain mode and read the `PORT <n>` line it prints after
binding an ephemeral port on `127.0.0.1`. Any other readiness line, or port zero, is a named setup
failure. The peer is reaped on failure; a later `READY` line, such as a `stall` peer's, is left
unconsumed. -/
def startPeer (executable : String) (mode : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #[mode]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let reap : IO Unit := do
    try child.kill catch _ => pure ()
    try
      let _ ← child.wait
      pure ()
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
            s!"the loopback peer reported port {port}, not a nonzero port in 1..65535")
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
          pure { port := port, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run one scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable "normal"))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback peer failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        reportFailure "connect-order-failover" s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-- Run one scenario against two peers the check starts and stops in the named plain modes, so a
failed start or scenario still reaps every peer it started. -/
def withTwoPeers (executable : String) (label : String) (modeA modeB : String)
    (body : Peer → Peer → IO Bool) : IO Bool := do
  let first? ←
    try pure (some (← startPeer executable modeA))
    catch error => do
      IO.println s!"FAIL setup: {label}: starting the {modeA} loopback peer failed: {error}"
      pure none
  match first? with
  | none => pure false
  | some first => do
      let second? ←
        try pure (some (← startPeer executable modeB))
        catch error => do
          first.stop
          IO.println
            s!"FAIL setup: {label}: starting the {modeB} loopback peer failed: {error}"
          pure none
      match second? with
      | none => pure false
      | some second => do
          let result ←
            try body first second
            catch error => do
              reportFailure label s!"the scenario threw: {error}"
              pure false
          first.stop
          second.stop
          pure result

/-! ## The three order scenarios -/

/-- The peer's fixed `normal` body: NUL, SOH, `0xFF`, `ok` (five octets), the bytes its fixed-length
200 response carries. -/
def fixedBody : ByteArray := ByteArray.mk #[0x00, 0x01, 0xFF, 0x6F, 0x6B]

def orderRequest : Request :=
  { method := .get
    url := { scheme := "http", host := "connect-order.test", port := some 80,
             path := "/ok" } }

/-- The default h1 pinned configuration with the controlled resolver: `clientKind` is left at its
default `.pinned`, so the route is `connectClient` → `connectPinnedHost` → `resolveHostStep`. -/
def orderConfig (resolver : LeanIn.Net.Resolver) : Config :=
  { connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000
    resolver := resolver }

/-- Bind a loopback listener on an ephemeral port, read its port, close it, and drive the loop so
the close is applied. A connect to the closed port is refused immediately (ECONNREFUSED). -/
def freshRefusedPort : IO (Except String Nat) := do
  let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
  let address ← LeanIn.Runtime.Listener.sockName listener
  LeanIn.Runtime.Listener.close listener
  let _ ← LeanIn.Runtime.Io.driveOnce false
  let _ ← LeanIn.Runtime.Io.driveOnce false
  match address with
  | .v4 a => pure (.ok a.port.toNat)
  | .v6 _ => pure (.error "the refused-port listener bound a non-IPv4 address")

def unscriptedControls (e : CheckExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
    (LeanIn.Runtime.sharedPush e)
  Controls.withoutStop hooks clock

/-- A fresh loopback address for the configured port. -/
def loopbackResolved (port : Nat) : LeanIn.Net.Resolved :=
  LeanIn.Net.Resolved.ofAddress (LeanIn.Runtime.loopback port.toUInt16)

/-- A drained exchange: every returned piece and how it ended. -/
structure Drained where
  pieces : Array Http.StreamPiece
  outcome : Except Error Unit

partial def drain (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (stream : Stream) (pieces : Array Http.StreamPiece) : IO Drained := do
  match ← runEA lp e (Stream.read? stream) with
  | .ok none => pure { pieces := pieces, outcome := .ok () }
  | .ok (some piece) => drain lp e stream (pieces.push piece)
  | .error error => pure { pieces := pieces, outcome := .error error }

/-- The body bytes across the returned data pieces. -/
def dataBytes (pieces : Array Http.StreamPiece) : ByteArray :=
  pieces.foldl (fun acc piece =>
    match piece with
    | .data bytes => acc ++ bytes
    | .trailers _ => acc) ByteArray.empty

def headerOf? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def checkCompleted (label : String) (outcome : Except Error Unit) : IO Bool :=
  match outcome with
  | .ok () => do
    IO.println s!"PASS {label}"
    pure true
  | .error error => do
    reportFailure label s!"the exchange ended as {reprStr error}"
    pure false

/-- `connect-order-refusal-control`: with the resolver serving exactly the one refused loopback
address [A], the default h1 pinned exchange fails with the typed connect refusal, and the resolver
record holds one lookup serving exactly [A]. -/
def checkOrderRefusalControl (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) :
    IO Bool := do
  let label := "connect-order-refusal-control"
  match ← freshRefusedPort with
  | .error detail => do
      IO.println s!"FAIL setup: {label}: {detail}"
      pure false
  | .ok portA => do
      let log ← IO.mkRef ({} : ResolverLog)
      let records : Array LeanIn.Net.Resolved := #[loopbackResolved portA]
      let resolver := servingResolver log records
      let config := orderConfig resolver
      let controls ← unscriptedControls e
      let outcome ← runEA lp e
        (TransportLeanin.connect config orderRequest controls)
      let logState ← log.get
      let mut ok := true
      match outcome with
      | .error (.connectFailed detail) =>
          ok := (← checkThat
            s!"{label}: A alone refuses with the typed connect refusal"
            s!"expected an ECONNREFUSED detail, got {reprStr detail}"
            (detail.startsWith "ECONNREFUSED")) && ok
      | .error error => do
          reportFailure s!"{label}: A alone refuses with the typed connect refusal"
            s!"expected Error.connectFailed, got {reprStr error}"
          ok := false
      | .ok connection => do
          let _ ← runEA lp e (Connection.close connection)
          reportFailure s!"{label}: A alone refuses with the typed connect refusal"
            "the connect returned a live connection through the refused port"
          ok := false
      ok := (← checkEq s!"{label}: the resolver record holds one started lookup"
        (1 : Nat) logState.started) && ok
      ok := (← checkThat
        s!"{label}: the resolver record serves exactly the configured [A] array"
        s!"expected {describeResolvedArray records}, got {describeServed logState.served}"
        (servedExactlyOne logState.served records)) && ok
      pure ok

/-- `connect-order-failover`: the resolver serves exactly [A, B] in that order where A is the
refused loopback port and B is the plain loopback peer; the exchange succeeds through B with
status 200, Content-Length 5, the peer's exact five body octets and completion, and the resolver
record holds one lookup serving exactly [A, B] in that order. -/
def checkOrderFailover (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withPeer executable fun peer => do
    let label := "connect-order-failover"
    match ← freshRefusedPort with
    | .error detail => do
        IO.println s!"FAIL setup: {label}: {detail}"
        pure false
    | .ok portA => do
        let log ← IO.mkRef ({} : ResolverLog)
        let records : Array LeanIn.Net.Resolved :=
          #[loopbackResolved portA, loopbackResolved peer.port]
        let resolver := servingResolver log records
        let config := orderConfig resolver
        let controls ← unscriptedControls e
        match ← runEA lp e
            (TransportLeanin.connect config orderRequest controls) with
        | .error error => do
            reportFailure s!"{label}: the exchange connects through B"
              s!"the connect failed as {reprStr error}"
            let logState ← log.get
            reportFailure s!"{label}: the resolver record serves exactly the configured [A, B] array"
              s!"got {describeServed logState.served}"
            pure false
        | .ok connection => do
            match ← runEA lp e
                (Connection.start connection orderRequest controls .closing) with
            | .error error => do
                let _ ← runEA lp e (Connection.close connection)
                reportFailure s!"{label}: the exchange starts on the carrier"
                  s!"the start failed as {reprStr error}"
                pure false
            | .ok (.error error) => do
                let _ ← runEA lp e (Connection.close connection)
                reportFailure s!"{label}: the exchange starts on the carrier"
                  s!"the carrier refused: {reprStr error}"
                pure false
            | .ok (.ok stream) => do
                let status ← checkEq s!"{label}: the parsed response status is 200"
                  200 stream.response.status.code
                let length ← checkEq
                  s!"{label}: the parsed Content-Length is the body's octet count"
                  (some (toString fixedBody.size))
                  (headerOf? stream.response.headers "content-length")
                let drained ← drain lp e stream #[]
                let body ← checkEqBytes
                  s!"{label}: the response body is exactly the B peer's five fixed octets"
                  fixedBody (dataBytes drained.pieces)
                let complete ← checkCompleted
                  s!"{label}: the exchange through B completes" drained.outcome
                let closed ←
                  match ← runEA lp e (Connection.close connection) with
                  | .ok (.ok ()) => do
                      IO.println s!"PASS {label}: the carrier closes without an error"
                      pure true
                  | other => do
                      reportFailure s!"{label}: the carrier closes without an error"
                        s!"close reported {reprStr other}"
                      pure false
                let logState ← log.get
                let started ← checkEq
                  s!"{label}: the resolver record holds one started lookup"
                  (1 : Nat) logState.started
                let served ← checkThat
                  s!"{label}: the resolver record serves exactly the configured [A, B] array in order"
                  s!"expected {describeResolvedArray records}, got {describeServed logState.served}"
                  (servedExactlyOne logState.served records)
                pure (status && length && body && complete && closed && started && served)

/-- `connect-order-stalled-first`: the resolver serves exactly [A-stall, B] in that order, where
A-stall is the plain `stall` loopback peer (accepts, reads the request, sends nothing) and B is
the plain `normal` peer. A small relative read deadline is armed on the harness clock and the
driver advances only after the read bound has armed, so the exchange fails with the typed
read-deadline refusal through A-stall's carrier rather than succeeding through B. The resolver
record holds one lookup serving exactly [A-stall, B] in that order. -/
def checkOrderStalledFirst (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (executable : String) : IO Bool :=
  withTwoPeers executable "connect-order-stalled-first" "stall" "normal"
    fun stallPeer normalPeer => do
      let label := "connect-order-stalled-first"
      let log ← IO.mkRef ({} : ResolverLog)
      let records : Array LeanIn.Net.Resolved :=
        #[loopbackResolved stallPeer.port, loopbackResolved normalPeer.port]
      let gate ← BudgetGate.new
      let hc ← LeanIn.Runtime.HarnessClock.new
      let hooks ← LeanIn.Runtime.Hooks.new
      let baseClock := LeanIn.Runtime.HarnessClock.clockWithWake hc
        (LeanIn.Runtime.sharedPush e)
      let clock := armedSleepClock baseClock gate
      let baseControls ← Controls.withoutStop hooks clock
      let controls := { baseControls with
        readDeadline := some (Std.Time.Millisecond.Offset.ofNat 100) }
      let resolver := stalledServingResolver log gate records
      let config := orderConfig resolver
      let orchestrator ← IO.asTask (orchestrateReadDeadline hc gate)
        _root_.Task.Priority.dedicated
      let connectResult : Except String (Except Error Connection) ←
        try pure (.ok (← runEA lp e
            (TransportLeanin.connect config orderRequest controls)))
        catch error => pure (.error (toString error))
      match connectResult with
      | .error detail => do
          gate.complete
          let _ ← IO.wait orchestrator
          reportFailure s!"{label}: the exchange fails with the typed read-deadline refusal"
            s!"the connect raised {detail}"
          pure false
      | .ok (.error error) => do
          gate.complete
          let _ ← IO.wait orchestrator
          reportFailure s!"{label}: the exchange fails with the typed read-deadline refusal"
            s!"the connect failed as {reprStr error}"
          pure false
      | .ok (.ok connection) => do
          let startResult : Except String (Except Error (Except ConnectionError Stream)) ←
            try pure (.ok (← runEA lp e
                (Connection.start connection orderRequest controls .closing)))
            catch error => pure (.error (toString error))
          gate.complete
          let orchestration ← IO.wait orchestrator
          let orchestrationOk ←
            match orchestration with
            | .ok () => pure true
            | .error error => do
                reportFailure s!"{label}: the read-deadline clock driver completes"
                  (toString error)
                pure false
          let _ ← runEA lp e (Connection.close connection)
          let logState ← log.get
          let mut ok := orchestrationOk
          match startResult with
          | .error detail => do
              reportFailure
                s!"{label}: the exchange fails with the typed read-deadline refusal"
                s!"the exchange raised {detail}"
              ok := false
          | .ok startOutcome =>
              match startOutcome with
              | .ok (.error (.exchange error)) =>
                  ok := (← checkEq
                    s!"{label}: the exchange fails with the typed read-deadline refusal"
                    (Error.protocolFailed .deadlineExpired) error) && ok
              | .ok (.error other) => do
                  reportFailure
                    s!"{label}: the exchange fails with the typed read-deadline refusal"
                    s!"expected Error.protocolFailed Http.Engine.Failure.deadlineExpired, got {reprStr other}"
                  ok := false
              | .ok (.ok stream) => do
                  let _ ← runEA lp e (Stream.close stream)
                  reportFailure
                    s!"{label}: the exchange fails with the typed read-deadline refusal"
                    "the exchange succeeded; a B-first implementation would succeed through B"
                  ok := false
              | .error error => do
                  reportFailure
                    s!"{label}: the exchange fails with the typed read-deadline refusal"
                    s!"the exchange threw {reprStr error}"
                  ok := false
          ok := (← checkEq s!"{label}: the resolver record holds one started lookup"
            (1 : Nat) logState.started) && ok
          ok := (← checkThat
            s!"{label}: the resolver record serves exactly the configured [A-stall, B] array in order"
            s!"expected {describeResolvedArray records}, got {describeServed logState.served}"
            (servedExactlyOne logState.served records)) && ok
          pure ok

/-! ## Entry point -/

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback peer executable is missing at {executable}"
        pure 1
      else do
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let mut ok := true
        ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkBudgetH2Pinned lp e) && ok
        ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkBudgetOrdinary lp e) && ok
        ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkOrderRefusalControl lp e) && ok
        ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkOrderFailover lp e executable) && ok
        ok := (← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkOrderStalledFirst lp e executable) && ok
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-connect-budget-contract: all scenarios passed"
        else
          "FAIL transport-leanin-connect-budget-contract: one or more scenarios failed")
        pure (if ok then 0 else 1)

end TransportLeaninConnectBudgetContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninConnectBudgetContract.run args

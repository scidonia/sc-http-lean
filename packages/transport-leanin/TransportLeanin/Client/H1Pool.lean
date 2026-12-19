/-
  Per-worker HTTP/1.1 owner-lane pool.

  The pool runs on the owner worker's pinned lane as a P252 pinned computation started with
  `Runtime.Pinned.start`. Its state is guarded by one mutex and holds the live connections, the
  bounded FIFO of waiters and the queued lane commands; a waiter parks on a one-shot latch.

  The actor handles only short state transitions. Opening a connection and carrying an exchange
  run on the owner lane in the calling task, cooperatively with the actor, so a parked exchange
  never blocks the queue or a sibling connection. Connections and non-idle slots are reused only
  when `Connection.reusable?` agrees; there is no idle eviction and no background reconnect.
-/
import Http.Session.Transport
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Exchange
import TransportLeanin.Client.Error
import TransportLeanin.Client.Connection
import TransportLeanin.Client.Runtime

namespace TransportLeanin.Client.Internal

open Http

/-- One borrowed connection slot for the duration of one exchange. -/
structure Lease where
  /-- The slot identifier inside the pool. -/
  slotId : Nat
  /-- The borrowed open connection. -/
  connection : TransportLeanin.Connection
  /-- The per-exchange stop task passed through `Controls`. -/
  stop : LeanIn.Task.Task Unit
  /-- The delivery push used to cancel the stop task. -/
  stopPush : LeanIn.Task.Item → BaseIO Unit

private structure SlotState where
  id : Nat
  conn : TransportLeanin.Connection
  busy : Bool := false
  stop? : Option (LeanIn.Task.Task Unit) := none

private structure Waiter where
  cancel : LeanIn.Task.Cancel
  latch : Latch Lease

private structure PoolState where
  nextId : Nat := 0
  slots : Array SlotState := #[]
  waiters : BoundedFifo Waiter := BoundedFifo.empty 0
  maxConnections : Nat := 1
  pendingLimit : Nat := 64
  closing : Bool := false
  closed : Bool := false
  closeError? : Option Error := none
  closeWaiters : Array (Latch (Option Error)) := #[]
  commands : Array (LeanIn.Runtime.Pinned Unit) := #[]
  wake : Option (LeanIn.Task.Join Unit) := none
  drainExpired : Bool := false
  drainTimerCancel? : Option LeanIn.Task.Cancel := none

private structure PoolShared where
  state : Std.Mutex PoolState
  push : LeanIn.Task.Item → BaseIO Unit
  binding : OwnerBinding
  connectConfig : TransportLeanin.Config
  originRequest : Http.Request
  controls : IO TransportLeanin.Controls
  maxConnections : Nat
  pendingLimit : Nat
  drainDeadlineMs : Nat

private def runOnOwner {α : Type} (shared : PoolShared)
    (action : LeanIn.Task.Async α) : LeanIn.Task.Async α :=
  shared.binding.runAsync action

private structure H1PoolImpl where
  shared : PoolShared

private structure H1PoolSpec where
  ty : Type
  ofImpl : H1PoolImpl → ty
  toImpl : ty → H1PoolImpl

private def h1PoolSpecImpl : H1PoolSpec where
  ty := H1PoolImpl
  ofImpl := id
  toImpl := id

private opaque h1PoolSpec : H1PoolSpec := h1PoolSpecImpl

/-- An opaque per-worker HTTP/1.1 pool. Its state is reachable only through the operations in
this module. -/
def H1Pool : Type := h1PoolSpec.ty

private def H1Pool.ofImpl (impl : H1PoolImpl) : H1Pool := h1PoolSpec.ofImpl impl

private def H1Pool.toImpl (pool : H1Pool) : H1PoolImpl := h1PoolSpec.toImpl pool

private def H1Pool.shared (pool : H1Pool) : PoolShared := (H1Pool.toImpl pool).shared

/-! ## State helpers -/

private def findIdleSlot (slots : Array SlotState) : Option (Nat × SlotState) :=
  let rec go : Nat → List SlotState → Option (Nat × SlotState)
    | _, [] => none
    | i, slot :: rest => if !slot.busy then some (i, slot) else go (i + 1) rest
  go 0 slots.toList

private def findSlot (slots : Array SlotState) (id : Nat) : Option (Nat × SlotState) :=
  let rec go : Nat → List SlotState → Option (Nat × SlotState)
    | _, [] => none
    | i, slot :: rest => if slot.id == id then some (i, slot) else go (i + 1) rest
  go 0 slots.toList

private def leaseOf (shared : PoolShared) (slot : SlotState)
    (stop : LeanIn.Task.Task Unit) : Lease :=
  { slotId := slot.id
    connection := slot.conn
    stop := stop
    stopPush := shared.push }

private def liveWaiters (queue : BoundedFifo Waiter) : BaseIO (BoundedFifo Waiter) := do
  let mut live : Array Waiter := #[]
  for waiter in queue.items do
    let cancelled ← LeanIn.Task.Cancel.isSet waiter.cancel
    unless cancelled do
      live := live.push waiter
  pure { queue with items := live }

private def recordCloseError (shared : PoolShared) (err : Option Error) : IO Unit :=
  shared.state.atomically do
    let st ← get
    match err, st.closeError? with
    | some value, none => set { st with closeError? := some value }
    | _, _ => pure ()

private def forceCloseCommand (shared : PoolShared) : LeanIn.Runtime.Pinned Unit := do
  let stops ← pinnedIO (α := Array (LeanIn.Task.Task Unit))
    (shared.state.atomically do
      let st ← get
      if st.closed || !st.closing then
        pure #[]
      else
        set { st with drainExpired := true }
        pure ((st.slots.filter fun s => s.busy).filterMap fun s => s.stop?))
  for stop in stops.toList do
    pinnedIO (LeanIn.Task.Task.cancel stop shared.push ())

private def resolveWaiters (shared : PoolShared) (waiters : Array Waiter) (err : Error) :
    IO Unit := do
  for waiter in waiters do
    Latch.resolve waiter.latch shared.push (.error err)

private def resolveCloseWaiters (shared : PoolShared)
    (waiters : Array (Latch (Option Error))) : IO Unit := do
  let err? : Option Error ← shared.state.atomically do
    let st ← get
    pure st.closeError?
  for waiter in waiters do
    Latch.resolve waiter shared.push (.ok err?)

/-! ## Lane command queue -/

private def enqueue (shared : PoolShared) (cmd : LeanIn.Runtime.Pinned Unit) : IO Bool := do
  let outcome : Except Unit (Option (LeanIn.Task.Join Unit)) ←
    shared.state.atomically do
      let st ← get
      if st.closed then
        pure (.error ())
      else
        let wake? := st.wake
        set { st with commands := st.commands.push cmd, wake := none }
        pure (.ok wake?)
  match outcome with
  | .error () => pure false
  | .ok wake? =>
      match wake? with
      | some cell =>
          let _ ← LeanIn.Task.Join.resolveFirst? cell shared.push ()
          pure true
      | none => pure true

private def takeNext (shared : PoolShared) : IO (Option (LeanIn.Runtime.Pinned Unit)) :=
  shared.state.atomically do
    let st ← get
    match st.commands[0]? with
    | some cmd =>
        set { st with commands := st.commands.extract 1 st.commands.size }
        pure (some cmd)
    | none => pure none

private def installWake (shared : PoolShared) : IO (Option (LeanIn.Task.Join Unit)) := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let accepted ← shared.state.atomically do
    let st ← get
    if !st.commands.isEmpty || st.wake.isSome then
      pure false
    else
      set { st with wake := some cell }
      pure true
  if accepted then pure (some cell) else pure none

partial def H1Pool.actorLoop (pool : H1Pool) : LeanIn.Runtime.Pinned Unit := do
  let shared := pool.shared
  match ← pinnedIO (takeNext shared) with
  | some cmd =>
      cmd
      H1Pool.actorLoop pool
  | none =>
      match ← pinnedIO (installWake shared) with
      | none => H1Pool.actorLoop pool
      | some cell =>
          pinnedAsync (awaitJoin cell)
          H1Pool.actorLoop pool

/-! ## Connection open and close on the owner lane -/

private def cancelDrainTimer (shared : PoolShared) : IO Unit := do
  let token? ← shared.state.atomically do
    let st ← get
    set { st with drainTimerCancel? := none }
    pure st.drainTimerCancel?
  match token? with
  | some token => LeanIn.Task.Cancel.cancel token
  | none => pure ()

private def closeConnection (shared : PoolShared) (conn : TransportLeanin.Connection) :
    LeanIn.Runtime.Pinned (Option Error) := do
  let res ← pinnedAsync (runOnOwner shared (TransportLeanin.Connection.close conn))
  match res with
  | .error err => pure (some (errorOfTransportError err))
  | .ok (.ok ()) => pure none
  | .ok (.error cerr) => pure (some (errorOfConnectionError cerr))

/-- Open one connection on the actor's owner lane and register it as a busy slot with `stop`. -/
private def openLease (shared : PoolShared) (stop : LeanIn.Task.Task Unit) :
    LeanIn.Runtime.Pinned (Except Error Lease) := do
  let controls ← pinnedIO shared.controls
  let opened ← pinnedAsync (runOnOwner shared
    (TransportLeanin.connect shared.connectConfig shared.originRequest controls))
  match opened with
  | .error err => pure (.error (errorOfTransportError err))
  | .ok conn =>
      let accepted ← pinnedIO (shared.state.atomically do
        let st ← get
        if st.closed || st.closing then
          pure none
        else
          let id := st.nextId
          let slot : SlotState := { id := id, conn := conn, busy := true, stop? := some stop }
          set { st with nextId := id + 1, slots := st.slots.push slot }
          pure (some id))
      match accepted with
      | some id =>
          pure (.ok { slotId := id, connection := conn,
                      stop := stop, stopPush := shared.push })
      | none =>
          let _ ← closeConnection shared conn
          pure (.error .closing)

/-! ## Commands -/

private inductive AcquireDecision where
  | reject (err : Error)
  | assign (lease : Lease)
  | queued
  | openNew

private def acquireCommand (shared : PoolShared) (cancel : LeanIn.Task.Cancel)
    (latch : Latch Lease) : LeanIn.Runtime.Pinned Unit := do
  let stop ← pinnedIO newStopTask
  let decision ← pinnedIO (α := AcquireDecision) (shared.state.atomically do
    let st0 ← get
    let waiters ← liveWaiters st0.waiters
    let st := { st0 with waiters := waiters }
    if st.closed then
      pure (AcquireDecision.reject .closed)
    else if st.closing then
      pure (AcquireDecision.reject .closing)
    else
      match findIdleSlot st.slots with
      | some (idx, slot) =>
          let updated := { slot with busy := true, stop? := some stop }
          set { st with slots := st.slots.modify idx (fun _ => updated) }
          pure (AcquireDecision.assign (leaseOf shared slot stop))
      | none =>
          if st.slots.size < st.maxConnections then
            set st
            pure AcquireDecision.openNew
          else
            match waiters.push? { cancel := cancel, latch := latch } with
            | some queue =>
                set { st with waiters := queue }
                pure AcquireDecision.queued
            | none =>
                set { st with waiters := waiters }
                pure (AcquireDecision.reject (.busy "the pending queue is full"))
  )
  match decision with
  | .reject err => pinnedIO (Latch.resolve latch shared.push (.error err))
  | .assign lease => pinnedIO (Latch.resolve latch shared.push (.ok lease))
  | .queued => pure ()
  | .openNew =>
      let leaseResult ← openLease shared stop
      pinnedIO (Latch.resolve latch shared.push leaseResult)

private inductive ServiceDecision where
  | done
  | assign (waiter : Waiter) (lease : Lease)
  | reject (waiters : Array Waiter) (err : Error)
  | openFor (waiter : Waiter)

private partial def serviceWaiters (shared : PoolShared) : LeanIn.Runtime.Pinned Unit := do
  let newStop ← pinnedIO newStopTask
  let decision ← pinnedIO (α := ServiceDecision) (shared.state.atomically do
    let st ← get
    let waiters ← liveWaiters st.waiters
    if st.closed || st.closing then
      if waiters.items.isEmpty then
        set { st with waiters := waiters }
        pure ServiceDecision.done
      else
        set { st with waiters := { waiters with items := #[] } }
        pure (ServiceDecision.reject waiters.items
          (if st.closed then Error.closed else Error.closing))
    else if waiters.items.isEmpty then
      set { st with waiters := waiters }
      pure ServiceDecision.done
    else
      match findIdleSlot st.slots with
      | some (idx, slot) =>
          match waiters.pop? with
          | some (waiter, rest) =>
              let updated := { slot with busy := true, stop? := some newStop }
              set { st with
                slots := st.slots.modify idx (fun _ => updated)
                waiters := rest }
              pure (ServiceDecision.assign waiter (leaseOf shared slot newStop))
          | none =>
              set { st with waiters := waiters }
              pure ServiceDecision.done
      | none =>
          if st.slots.size < st.maxConnections then
            match waiters.pop? with
            | some (waiter, rest) =>
                set { st with waiters := rest }
                pure (ServiceDecision.openFor waiter)
            | none =>
                set { st with waiters := waiters }
                pure ServiceDecision.done
          else
            set { st with waiters := waiters }
            pure ServiceDecision.done
  )
  match decision with
  | .done => pure ()
  | .reject waiters err => pinnedIO (resolveWaiters shared waiters err)
  | .assign waiter lease =>
      pinnedIO (Latch.resolve waiter.latch shared.push (.ok lease))
      serviceWaiters shared
  | .openFor waiter =>
      let leaseResult ← openLease shared newStop
      pinnedIO (Latch.resolve waiter.latch shared.push leaseResult)
      serviceWaiters shared

private inductive ReleaseDecision where
  | ignore
  | assign (waiter : Waiter) (lease : Lease)
  | dropped (conn? : Option TransportLeanin.Connection)
      (closeWaiters : Array (Latch (Option Error)))

private def releaseCommand (shared : PoolShared) (slotId : Nat) (keep : Bool)
    (latch : Latch Unit) : LeanIn.Runtime.Pinned Unit := do
  let newStop ← pinnedIO newStopTask
  let outcome ← pinnedIO (α := ReleaseDecision) (shared.state.atomically do
    let st0 ← get
    let waiters ← liveWaiters st0.waiters
    let st := { st0 with waiters := waiters }
    match findSlot st.slots slotId with
    | none =>
        set st
        pure ReleaseDecision.ignore
    | some (idx, slot) =>
        if keep && !st.closing && !st.closed then
          match waiters.pop? with
          | some (waiter, rest) =>
              let updated := { slot with busy := true, stop? := some newStop }
              set { st with
                slots := st.slots.modify idx (fun _ => updated)
                waiters := rest }
              pure (ReleaseDecision.assign waiter (leaseOf shared slot newStop))
          | none =>
              let updated := { slot with busy := false, stop? := none }
              set { st with slots := st.slots.modify idx (fun _ => updated) }
              pure ReleaseDecision.ignore
        else
          let slots := st.slots.filter (fun s => s.id != slotId)
          let closing := st.closing || st.closed
          let closedNow := closing && slots.isEmpty
          let closeWaiters := if closedNow then st.closeWaiters else #[]
          set { st with
            slots := slots
            closed := st.closed || closedNow
            closeWaiters := if closedNow then #[] else st.closeWaiters }
          pure (ReleaseDecision.dropped (some slot.conn) closeWaiters)
  )
  match outcome with
  | .ignore =>
      pinnedIO (Latch.resolve latch shared.push (.ok ()))
  | .assign waiter lease =>
      pinnedIO (Latch.resolve waiter.latch shared.push (.ok lease))
      pinnedIO (Latch.resolve latch shared.push (.ok ()))
  | .dropped conn? closeWaiters =>
      match conn? with
      | some conn =>
          let err? ← closeConnection shared conn
          pinnedIO (recordCloseError shared err?)
      | none => pure ()
      pinnedIO (Latch.resolve latch shared.push (.ok ()))
      pinnedIO (resolveCloseWaiters shared closeWaiters)
      let (closing, closed) ← pinnedIO (shared.state.atomically do
        let st ← get
        pure (st.closing, st.closed))
      if closed then pinnedIO (cancelDrainTimer shared)
      if !closing && !closed then
        serviceWaiters shared

private inductive CloseDecision where
  | alreadyClosed
  | finish (idle : Array SlotState) (pending : Array Waiter)
      (closeWaiters : Array (Latch (Option Error)))
  | waiting (idle : Array SlotState) (pending : Array Waiter)

private def closeCommand (shared : PoolShared) (latch : Latch (Option Error)) :
    LeanIn.Runtime.Pinned Unit := do
  let decision ← pinnedIO (α := CloseDecision) (shared.state.atomically do
    let st ← get
    if st.closed then
      pure CloseDecision.alreadyClosed
    else if st.closing then
      set { st with closeWaiters := st.closeWaiters.push latch }
      pure (CloseDecision.waiting (#[] : Array SlotState) (#[] : Array Waiter))
    else
      let pending := st.waiters.items
      let idle := st.slots.filter (fun s => !s.busy)
      let busy := st.slots.filter (fun s => s.busy)
      if busy.isEmpty then
        let waiters := st.closeWaiters.push latch
        set { st with
          closing := true
          closed := true
          waiters := { st.waiters with items := #[] }
          slots := #[]
          closeWaiters := #[] }
        pure (CloseDecision.finish idle pending waiters)
      else
        set { st with
          closing := true
          waiters := { st.waiters with items := #[] }
          slots := busy
          closeWaiters := st.closeWaiters.push latch }
        pure (CloseDecision.waiting idle pending)
  )
  match decision with
  | .alreadyClosed =>
      pinnedIO (Latch.resolve latch shared.push (.ok none))
  | .finish idle pending waiters =>
      pinnedIO (cancelDrainTimer shared)
      pinnedIO (resolveWaiters shared pending .closing)
      for slot in idle.toList do
        let err? ← closeConnection shared slot.conn
        pinnedIO (recordCloseError shared err?)
      pinnedIO (resolveCloseWaiters shared waiters)
  | .waiting idle pending =>
      pinnedIO (resolveWaiters shared pending .closing)
      for slot in idle.toList do
        let err? ← closeConnection shared slot.conn
        pinnedIO (recordCloseError shared err?)
      let ctrl ← pinnedIO shared.controls
      let timerCancel ← pinnedIO LeanIn.Task.Cancel.new
      pinnedIO (α := Unit) (shared.state.atomically do
        modify fun st => { st with drainTimerCancel? := some timerCancel })
      if shared.drainDeadlineMs == 0 then
        pinnedIO (do
          let _ ← enqueue shared (forceCloseCommand shared)
          pure ())
      else
        pinnedIO (ctrl.clock.schedule
          (Std.Time.Millisecond.Offset.ofNat shared.drainDeadlineMs) timerCancel
          (do
            let _ ← enqueue shared (forceCloseCommand shared)
            pure ()))

/-! ## Public pool operations -/

/-- Create an empty pool on the current owner lane's configured executor. The caller starts the
actor with `H1Pool.actorLoop` on the same pinned lane. -/
def H1Pool.create (connectConfig : TransportLeanin.Config)
    (originRequest : Http.Request)
    (controls : IO TransportLeanin.Controls)
    (maxConnections pendingLimit : Nat)
    (drainDeadlineMs : Nat)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (binding : OwnerBinding) :
    IO H1Pool := do
  let bound := if maxConnections == 0 then 1 else maxConnections
  let state ← Std.Mutex.new {
    nextId := 0
    slots := #[]
    waiters := BoundedFifo.empty pendingLimit
    maxConnections := bound
    pendingLimit := pendingLimit
    closing := false
    closed := false
    closeError? := none
    closeWaiters := #[]
    commands := #[]
    wake := none
    drainExpired := false
    drainTimerCancel? := none }
  pure (H1Pool.ofImpl { shared := {
    state := state
    push := push
    binding := binding
    connectConfig := connectConfig
    originRequest := originRequest
    controls := controls
    maxConnections := bound
    pendingLimit := pendingLimit
    drainDeadlineMs := drainDeadlineMs } })

/-- Acquire one connection lease for the calling task, queued FIFO when the pool is at its
connection bound and the bounded pending queue has room. Queue overflow returns typed `busy`
before any connection or request write. -/
def H1Pool.acquire (pool : H1Pool) :
    LeanIn.Task.Async (Except Error Lease) := do
  let shared := pool.shared
  let status : Except Error Unit ← LeanIn.Task.Async.ofIO (shared.state.atomically do
    let st ← get
    if st.closed then
      pure (.error .closed)
    else if st.closing then
      pure (.error .closing)
    else
      pure (.ok ()))
  match status with
  | .error err => pure (.error err)
  | .ok () =>
      let cancel ← currentCancel
      let latch ← LeanIn.Task.Async.ofIO (Latch.new (α := Lease))
      let queued ← LeanIn.Task.Async.ofIO
        (enqueue shared (acquireCommand shared cancel latch))
      if !queued then
        pure (.error .closed)
      else
        latch.await

/-- Release a connection lease. `keep` keeps the connection reusable when the exchange left it
reusable and the pool is not closing; otherwise the connection is closed and its slot removed and
any queued waiter lazily opens a replacement. -/
def H1Pool.release (pool : H1Pool) (lease : Lease) (keep : Bool) :
    LeanIn.Task.Async (Except Error Unit) := do
  let shared := pool.shared
  let latch ← LeanIn.Task.Async.ofIO (Latch.new (α := Unit))
  let queued ← LeanIn.Task.Async.ofIO
    (enqueue shared (releaseCommand shared lease.slotId keep latch))
  if !queued then
    pure (.ok ())
  else
    latch.await

/-- Close the pool: refuse and resolve queued waiters with `closing`, close idle connections,
drain active leases up to the configured drain deadline (cancelling active exchange stops at
expiry), and close their connections as they release. Idempotent. -/
def H1Pool.close (pool : H1Pool) :
    LeanIn.Task.Async (Except Error (Option Error)) := do
  let shared := pool.shared
  let latch ← LeanIn.Task.Async.ofIO (Latch.new (α := Option Error))
  let queued ← LeanIn.Task.Async.ofIO (enqueue shared (closeCommand shared latch))
  if !queued then
    pure (.ok none)
  else
    latch.await

/-- Whether the pool's drain deadline expired and cancelled active exchanges. -/
def H1Pool.drainExpired (pool : H1Pool) : IO Bool :=
  pool.shared.state.atomically do pure (← get).drainExpired

end TransportLeanin.Client.Internal

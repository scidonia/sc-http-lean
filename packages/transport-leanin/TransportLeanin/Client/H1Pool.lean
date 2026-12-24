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

/-- Reuse an existing slot's stop task when its cancellation token is unset and its join cell is
unresolved; otherwise mint a fresh one. -/
private def reuseOrNewStop (slot : SlotState) : IO (LeanIn.Task.Task Unit) :=
  match slot.stop? with
  | some task => do
      let reusable ← stopTaskReusable task
      if reusable then pure task else newStopTask
  | none => newStopTask

private structure Waiter where
  cancel : LeanIn.Task.Cancel
  latch : Latch Lease

private structure PoolState where
  nextId : Nat := 0
  slots : Array SlotState := #[]
  opening : Nat := 0
  waiters : BoundedFifo Waiter := BoundedFifo.empty 0
  maxConnections : Nat := 1
  pendingLimit : Nat := 64
  closing : Bool := false
  closed : Bool := false
  closePreparing : Bool := false
  closeError? : Option Error := none
  closeWaiters : Array (Latch (Option Error)) := #[]
  commands : Array (LeanIn.Runtime.Pinned Unit) := #[]
  actorBusy : Bool := false
  wake : Option (LeanIn.Task.Join Unit) := none
  drainExpired : Bool := false
  drainTimerArmed : Bool := false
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
  let rec go (i : Nat) : Option (Nat × SlotState) :=
    if i < slots.size then
      match slots[i]? with
      | some slot => if !slot.busy then some (i, slot) else go (i + 1)
      | none => none
    else none
  go 0

private def findSlot (slots : Array SlotState) (id : Nat) : Option (Nat × SlotState) :=
  let rec go (i : Nat) : Option (Nat × SlotState) :=
    if i < slots.size then
      match slots[i]? with
      | some slot => if slot.id == id then some (i, slot) else go (i + 1)
      | none => none
    else none
  go 0

private def leaseOf (shared : PoolShared) (slot : SlotState)
    (stop : LeanIn.Task.Task Unit) : Lease :=
  { slotId := slot.id
    connection := slot.conn
    stop := stop
    stopPush := shared.push }

private def liveWaiters (queue : BoundedFifo Waiter) : BaseIO (BoundedFifo Waiter) := do
  if queue.items.isEmpty then
    pure queue
  else do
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
  let stops ← pinnedLift (α := Array (LeanIn.Task.Task Unit))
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
        set { st with
          commands := st.commands.extract 1 st.commands.size
          actorBusy := true }
        pure (some cmd)
    | none => pure none

private def cancelDrainTimer (shared : PoolShared) : IO Unit := do
  let token? ← shared.state.atomically do
    let st ← get
    set { st with drainTimerCancel? := none }
    pure st.drainTimerCancel?
  match token? with
  | some token => LeanIn.Task.Cancel.cancel token
  | none => pure ()

private def takeCloseWaitersIfReady (shared : PoolShared) :
    IO (Option (Array (Latch (Option Error)))) :=
  shared.state.atomically do
    let st ← get
    if !st.actorBusy && !st.closePreparing && st.closing && !st.closed
        && st.opening == 0 && st.slots.isEmpty && st.commands.isEmpty then
      set { st with closed := true, closeWaiters := #[] }
      pure (some st.closeWaiters)
    else
      pure none

private def clearClosePreparingAndTakeWaiters (shared : PoolShared) :
    IO (Option (Array (Latch (Option Error)))) :=
  shared.state.atomically do
    let st0 ← get
    let st := { st0 with closePreparing := false }
    if !st.actorBusy && st.closing && !st.closed && st.opening == 0
        && st.slots.isEmpty && st.commands.isEmpty then
      set { st with closed := true, closeWaiters := #[] }
      pure (some st.closeWaiters)
    else
      set st
      pure none

private def clearActorBusyAndTakeWaiters (shared : PoolShared) :
    IO (Option (Array (Latch (Option Error)))) :=
  shared.state.atomically do
    let st0 ← get
    let st := { st0 with actorBusy := false }
    if st.closing && !st.closePreparing && st.opening == 0
        && st.slots.isEmpty && st.commands.isEmpty
        && (!st.closed || !st.closeWaiters.isEmpty) then
      set { st with closed := true, closeWaiters := #[] }
      pure (some st.closeWaiters)
    else
      set st
      pure none

private def resolveReadyCloseWaiters (shared : PoolShared)
    (waiters? : Option (Array (Latch (Option Error)))) : IO Unit := do
  match waiters? with
  | none => pure ()
  | some waiters =>
      resolveCloseWaiters shared waiters
      cancelDrainTimer shared

/-- Arm the drain timer once, only after a closing pool has no in-flight opens left and still has
busy slots to drain. Scheduling failure falls back to immediate force-close cancellation. -/
private def armDrainTimerIfNeeded (shared : PoolShared) : IO Unit := do
  let needed ← shared.state.atomically do
    let st ← get
    if st.closing && !st.closed && !st.closePreparing && st.opening == 0
        && !st.slots.isEmpty && !st.drainTimerArmed then
      set { st with drainTimerArmed := true }
      pure true
    else
      pure false
  if !needed then
    pure ()
  else
    try
      if shared.drainDeadlineMs == 0 then
        let _ ← enqueue shared (forceCloseCommand shared)
        pure ()
      else do
        let ctrl ← shared.controls
        let timerCancel ← LeanIn.Task.Cancel.new
        let stored ← shared.state.atomically do
          let st ← get
          if st.closed then
            pure false
          else
            set { st with drainTimerCancel? := some timerCancel }
            pure true
        if stored then do
          let _ ← ctrl.clock.schedule
            (Std.Time.Millisecond.Offset.ofNat shared.drainDeadlineMs) timerCancel
            (do
              let _ ← enqueue shared (forceCloseCommand shared)
              pure ())
          let closedNow ← shared.state.atomically do pure (← get).closed
          if closedNow then
            LeanIn.Task.Cancel.cancel timerCancel
          else
            pure ()
        else
          pure ()
    catch _ =>
      let _ ← enqueue shared (forceCloseCommand shared)
      pure ()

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
  let finishCommand : LeanIn.Runtime.Pinned Unit := do
    let ready ← pinnedLift (clearActorBusyAndTakeWaiters shared)
    pinnedIO (resolveReadyCloseWaiters shared ready)
    pinnedIO (armDrainTimerIfNeeded shared)
  match ← pinnedLift (takeNext shared) with
  | some cmd =>
      let body : LeanIn.Runtime.Pinned Unit := do
        cmd
        finishCommand
      LeanIn.Runtime.Pinned.handle body
        (fun error => do
          finishCommand
          throw error)
      H1Pool.actorLoop pool
  | none =>
      match ← pinnedLift (installWake shared) with
      | none => H1Pool.actorLoop pool
      | some cell =>
          pinnedAsync (awaitJoin cell)
          H1Pool.actorLoop pool

/-! ## Connection open and close on the owner lane -/

private def closeConnectionAsync (shared : PoolShared) (conn : TransportLeanin.Connection) :
    LeanIn.Task.Async (Option Error) := do
  let res ← runOnOwner shared (TransportLeanin.Connection.close conn)
  match res with
  | .error err => pure (some (errorOfTransportError err))
  | .ok (.ok ()) => pure none
  | .ok (.error cerr) => pure (some (errorOfConnectionError cerr))

private def closeConnection (shared : PoolShared) (conn : TransportLeanin.Connection) :
    LeanIn.Runtime.Pinned (Option Error) :=
  pinnedAsync (closeConnectionAsync shared conn)

private def releaseOpening (st : PoolState) : PoolState :=
  { st with opening := if st.opening == 0 then 0 else st.opening - 1 }

/-- Resolve the pending close latches once a closing pool has no busy slots and no in-flight
opening reservations left. -/
private def finishCloseIfReady (shared : PoolShared) : LeanIn.Task.Async Unit := do
  let ready ← LeanIn.Task.Async.ofIO (takeCloseWaitersIfReady shared)
  LeanIn.Task.Async.ofIO (resolveReadyCloseWaiters shared ready)
  LeanIn.Task.Async.ofIO (armDrainTimerIfNeeded shared)

private inductive OpenSlot where
  | registered (id : Nat)
  | closing

/-- Open one connection on the owner lane and register it as a busy slot with `stop`. The caller
has already reserved capacity in `opening`; the reservation is consumed on registration and
released once a failed or closed connection has been torn down. -/
private def openLeaseAsync (shared : PoolShared) (stop : LeanIn.Task.Task Unit) :
    LeanIn.Task.Async (Except Error Lease) := do
  let controls ← LeanIn.Task.Async.ofIO shared.controls
  let opened ← runOnOwner shared
    (TransportLeanin.connect shared.connectConfig shared.originRequest controls)
  match opened with
  | .error err =>
      let _ ← LeanIn.Task.Async.ofIO (shared.state.atomically do
        modify fun st => releaseOpening st)
      finishCloseIfReady shared
      pure (.error (errorOfTransportError err))
  | .ok conn =>
      let accepted ← LeanIn.Task.Async.ofIO (α := OpenSlot) (shared.state.atomically do
        let st ← get
        if st.closed || st.closing then
          pure OpenSlot.closing
        else
          let id := st.nextId
          let slot : SlotState := { id := id, conn := conn, busy := true, stop? := some stop }
          set { st with
            opening := if st.opening == 0 then 0 else st.opening - 1
            nextId := id + 1
            slots := st.slots.push slot }
          pure (OpenSlot.registered id))
      match accepted with
      | .registered id =>
          pure (.ok { slotId := id, connection := conn,
                      stop := stop, stopPush := shared.push })
      | .closing =>
          let err? ← closeConnectionAsync shared conn
          LeanIn.Task.Async.ofIO (recordCloseError shared err?)
          let _ ← LeanIn.Task.Async.ofIO (shared.state.atomically do
            modify fun st => releaseOpening st)
          finishCloseIfReady shared
          pure (.error .closing)

private def openLease (shared : PoolShared) (stop : LeanIn.Task.Task Unit) :
    LeanIn.Runtime.Pinned (Except Error Lease) :=
  pinnedAsync (openLeaseAsync shared stop)

/-! ## Commands -/

private inductive ServiceDecision where
  | done
  | assign (waiter : Waiter) (lease : Lease)
  | reject (waiters : Array Waiter) (err : Error)
  | openFor (waiter : Waiter) (stop : LeanIn.Task.Task Unit)

private partial def serviceWaiters (shared : PoolShared) : LeanIn.Runtime.Pinned Unit := do
  let decision ← pinnedLift (α := ServiceDecision) (shared.state.atomically do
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
              let stop ← reuseOrNewStop slot
              let updated := { slot with busy := true, stop? := some stop }
              set { st with
                slots := st.slots.modify idx (fun _ => updated)
                waiters := rest }
              pure (ServiceDecision.assign waiter (leaseOf shared slot stop))
          | none =>
              set { st with waiters := waiters }
              pure ServiceDecision.done
      | none =>
          if st.slots.size + st.opening < st.maxConnections then
            match waiters.pop? with
            | some (waiter, rest) =>
                let stop ← newStopTask
                set { st with
                  waiters := rest
                  opening := st.opening + 1 }
                pure (ServiceDecision.openFor waiter stop)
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
  | .openFor waiter stop =>
      let leaseResult ← openLease shared stop
      pinnedIO (Latch.resolve waiter.latch shared.push leaseResult)
      serviceWaiters shared

private inductive AcquireDecision where
  | reject (err : Error)
  | assign (lease : Lease)
  | queued
  | openNew (stop : LeanIn.Task.Task Unit)

private def acquireCommand (shared : PoolShared) (cancel : LeanIn.Task.Cancel)
    (latch : Latch Lease) : LeanIn.Runtime.Pinned Unit := do
  let decision ← pinnedLift (α := AcquireDecision) (shared.state.atomically do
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
          let stop ← reuseOrNewStop slot
          let updated := { slot with busy := true, stop? := some stop }
          set { st with slots := st.slots.modify idx (fun _ => updated) }
          pure (AcquireDecision.assign (leaseOf shared slot stop))
      | none =>
          if st.slots.size + st.opening < st.maxConnections then
            let stop ← newStopTask
            set { st with opening := st.opening + 1 }
            pure (AcquireDecision.openNew stop)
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
  | .openNew stop =>
      let leaseResult ← openLease shared stop
      pinnedIO (Latch.resolve latch shared.push leaseResult)
      match leaseResult with
      | .error _ => serviceWaiters shared
      | .ok _ => pure ()

private inductive ReleaseDecision where
  | ignore
  | assign (waiter : Waiter) (lease : Lease)
  | dropped (conn? : Option TransportLeanin.Connection)
      (closeWaiters : Array (Latch (Option Error)))

private def releaseCommand (shared : PoolShared) (slotId : Nat) (keep : Bool)
    (latch : Latch Unit) : LeanIn.Runtime.Pinned Unit := do
  let outcome ← pinnedLift (α := ReleaseDecision) (shared.state.atomically do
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
              let stop ← reuseOrNewStop slot
              let updated := { slot with busy := true, stop? := some stop }
              set { st with
                slots := st.slots.modify idx (fun _ => updated)
                waiters := rest }
              pure (ReleaseDecision.assign waiter (leaseOf shared slot stop))
          | none =>
              let updated := { slot with busy := false }
              set { st with slots := st.slots.modify idx (fun _ => updated) }
              pure ReleaseDecision.ignore
        else
          let slots := st.slots.filter (fun s => s.id != slotId)
          let closing := st.closing || st.closed
          let closedNow := closing && !st.actorBusy && !st.closePreparing
            && slots.isEmpty && st.opening == 0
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
          pinnedLift (recordCloseError shared err?)
      | none => pure ()
      pinnedIO (Latch.resolve latch shared.push (.ok ()))
      pinnedIO (resolveCloseWaiters shared closeWaiters)
      let (closing, closed) ← pinnedLift (shared.state.atomically do
        let st ← get
        pure (st.closing, st.closed))
      if closed then pinnedIO (cancelDrainTimer shared)
      if !closing && !closed then
        serviceWaiters shared

private inductive AcquireFast where
  | reject (err : Error)
  | assign (lease : Lease)
  | openNew (stop : LeanIn.Task.Task Unit)
  | fallback

private inductive ReleaseFast where
  | done
  | assign (waiter : Waiter) (lease : Lease)

private inductive CloseDecision where
  | alreadyClosed
  | finish (idle : Array SlotState) (pending : Array Waiter)
  | waiting (idle : Array SlotState) (pending : Array Waiter)

private def closeCommand (shared : PoolShared) (latch : Latch (Option Error)) :
    LeanIn.Runtime.Pinned Unit := do
  let decision ← pinnedLift (α := CloseDecision) (shared.state.atomically do
    let st ← get
    if st.closed then
      if st.closeWaiters.isEmpty then
        pure CloseDecision.alreadyClosed
      else
        set { st with closeWaiters := st.closeWaiters.push latch }
        pure (CloseDecision.waiting (#[] : Array SlotState) (#[] : Array Waiter))
    else if st.closing then
      set { st with
        closeWaiters := st.closeWaiters.push latch
        closePreparing := true }
      pure (CloseDecision.waiting (#[] : Array SlotState) (#[] : Array Waiter))
    else
      let pending := st.waiters.items
      let idle := st.slots.filter (fun s => !s.busy)
      let busy := st.slots.filter (fun s => s.busy)
      if busy.isEmpty && st.opening == 0 then
        set { st with
          closing := true
          closed := true
          closePreparing := false
          waiters := { st.waiters with items := #[] }
          slots := #[]
          closeWaiters := st.closeWaiters.push latch }
        pure (CloseDecision.finish idle pending)
      else
        set { st with
          closing := true
          closePreparing := true
          waiters := { st.waiters with items := #[] }
          slots := busy
          closeWaiters := st.closeWaiters.push latch }
        pure (CloseDecision.waiting idle pending)
  )
  match decision with
  | .alreadyClosed =>
      pinnedIO (Latch.resolve latch shared.push (.ok none))
  | .finish idle pending =>
      pinnedIO (cancelDrainTimer shared)
      pinnedIO (resolveWaiters shared pending .closing)
      for slot in idle.toList do
        let err? ← closeConnection shared slot.conn
        pinnedLift (recordCloseError shared err?)
  | .waiting idle pending =>
      pinnedIO (resolveWaiters shared pending .closing)
      for slot in idle.toList do
        let err? ← closeConnection shared slot.conn
        pinnedLift (recordCloseError shared err?)
      let ready ← pinnedLift (clearClosePreparingAndTakeWaiters shared)
      pinnedIO (resolveReadyCloseWaiters shared ready)
      pinnedIO (armDrainTimerIfNeeded shared)

/-! ## Public pool operations -/

private def createPool (connectConfig : TransportLeanin.Config)
    (originRequest : Http.Request)
    (controls : IO TransportLeanin.Controls)
    (seed? : Option TransportLeanin.Connection)
    (maxConnections pendingLimit : Nat)
    (drainDeadlineMs : Nat)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (binding : OwnerBinding) :
    IO H1Pool := do
  let bound := if maxConnections == 0 then 1 else maxConnections
  let initial : Array SlotState :=
    match seed? with
    | none => #[]
    | some conn => #[{ id := 0, conn := conn, busy := false, stop? := none }]
  let state ← Std.Mutex.new {
    nextId := initial.size
    slots := initial
    opening := 0
    waiters := BoundedFifo.empty pendingLimit
    maxConnections := bound
    pendingLimit := pendingLimit
    closing := false
    closed := false
    closePreparing := false
    closeError? := none
    closeWaiters := #[]
    commands := #[]
    actorBusy := false
    wake := none
    drainExpired := false
    drainTimerArmed := false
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

/-- Create an empty pool on the current owner lane's configured executor. The caller starts the
actor with `H1Pool.actorLoop` on the same pinned lane. -/
def H1Pool.create (connectConfig : TransportLeanin.Config)
    (originRequest : Http.Request)
    (controls : IO TransportLeanin.Controls)
    (maxConnections pendingLimit : Nat)
    (drainDeadlineMs : Nat)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (binding : OwnerBinding) :
    IO H1Pool :=
  createPool connectConfig originRequest controls none maxConnections pendingLimit
    drainDeadlineMs push binding

/-- Create a pool pre-seeded with one already-open connection as its first idle slot. The seed
counts toward `maxConnections`; later slot opens connect through `connectConfig`, whose ALPN offer
is the pool's fixed protocol. The caller starts `H1Pool.actorLoop` on the same pinned lane. -/
def H1Pool.createSeeded (connectConfig : TransportLeanin.Config)
    (originRequest : Http.Request)
    (controls : IO TransportLeanin.Controls)
    (seed : TransportLeanin.Connection)
    (maxConnections pendingLimit : Nat)
    (drainDeadlineMs : Nat)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (binding : OwnerBinding) :
    IO H1Pool :=
  createPool connectConfig originRequest controls (some seed) maxConnections pendingLimit
    drainDeadlineMs push binding

/-- Acquire one connection lease for the calling task, queued FIFO when the pool is at its
connection bound and the bounded pending queue has room. Queue overflow returns typed `busy`
before any connection or request write. -/
def H1Pool.acquire (pool : H1Pool) :
    LeanIn.Task.Async (Except Error Lease) := do
  let shared := pool.shared
  let fast ← LeanIn.Task.Async.ofIO (α := AcquireFast) (shared.state.atomically do
    let st ← get
    if st.closed then
      pure (AcquireFast.reject .closed)
    else if st.closing then
      pure (AcquireFast.reject .closing)
    else if !st.commands.isEmpty || st.actorBusy || !st.waiters.items.isEmpty then
      pure AcquireFast.fallback
    else
      match findIdleSlot st.slots with
      | some (idx, slot) =>
          let stop ← reuseOrNewStop slot
          let updated := { slot with busy := true, stop? := some stop }
          set { st with slots := st.slots.modify idx (fun _ => updated) }
          pure (AcquireFast.assign (leaseOf shared slot stop))
      | none =>
          if st.slots.size + st.opening < st.maxConnections then
            let stop ← newStopTask
            set { st with opening := st.opening + 1 }
            pure (AcquireFast.openNew stop)
          else
            pure AcquireFast.fallback)
  match fast with
  | .reject err => pure (.error err)
  | .assign lease => pure (.ok lease)
  | .openNew stop =>
      match ← openLeaseAsync shared stop with
      | .ok lease => pure (.ok lease)
      | .error err => do
          let _ ← LeanIn.Task.Async.ofIO (enqueue shared (serviceWaiters shared))
          pure (.error err)
  | .fallback => do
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
  let fast? : Option ReleaseFast ←
    if keep then
      LeanIn.Task.Async.ofIO (α := Option ReleaseFast) (shared.state.atomically do
        let st0 ← get
        if st0.closed || st0.closing || !st0.commands.isEmpty || st0.actorBusy then
          pure none
        else
          match findSlot st0.slots lease.slotId with
          | none => pure none
          | some (idx, slot) =>
              let waiters ← liveWaiters st0.waiters
              match waiters.pop? with
              | some (waiter, rest) =>
                  let newStop ← reuseOrNewStop slot
                  let updated := { slot with busy := true, stop? := some newStop }
                  set { st0 with
                    slots := st0.slots.modify idx (fun _ => updated)
                    waiters := rest }
                  pure (some (ReleaseFast.assign waiter (leaseOf shared slot newStop)))
              | none =>
                  let updated := { slot with busy := false }
                  set { st0 with
                    slots := st0.slots.modify idx (fun _ => updated)
                    waiters := waiters }
                  pure (some (ReleaseFast.done)))
    else
      pure none
  match fast? with
  | some .done => pure (.ok ())
  | some (.assign waiter newLease) => do
      LeanIn.Task.Async.ofIO (Latch.resolve waiter.latch shared.push (.ok newLease))
      pure (.ok ())
  | none => do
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
